// Package processor provides the main orchestration loop for ralphex execution.
package processor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/umputun/ralphex/pkg/config"
	"github.com/umputun/ralphex/pkg/executor"
)

// DefaultIterationDelay is the pause between iterations to allow system to settle.
const DefaultIterationDelay = 2 * time.Second

// ClaudeLimitBackoffMax caps the wait time between retries after hitting Claude usage limits.
const ClaudeLimitBackoffMax = 10 * time.Minute

// Mode represents the execution mode.
type Mode string

const (
	ModeFull      Mode = "full"       // full execution: tasks + reviews + codex
	ModeReview    Mode = "review"     // skip tasks, run full review pipeline
	ModeCodexOnly Mode = "codex-only" // skip tasks and first review, run only codex loop
	ModeTasksOnly Mode = "tasks-only" // run only task phase, skip all reviews
	ModePlan      Mode = "plan"       // interactive plan creation mode
)

const (
	executorClaude = "claude"
	executorCodex  = "codex"
)

// Config holds runner configuration.
type Config struct {
	PlanFile         string         // path to plan file (required for full mode)
	PlanDescription  string         // plan description for interactive plan creation mode
	ProgressPath     string         // path to progress file
	Mode             Mode           // execution mode
	MaxIterations    int            // maximum iterations for task phase
	Debug            bool           // enable debug output
	NoColor          bool           // disable color output
	IterationDelayMs int            // delay between iterations in milliseconds
	TaskRetryCount   int            // number of times to retry failed tasks
	CodexEnabled     bool           // whether codex review is enabled
	DefaultBranch    string         // default branch name (detected from repo)
	AppConfig        *config.Config // full application config (for executors and prompts)
}

//go:generate moq -out mocks/executor.go -pkg mocks -skip-ensure -fmt goimports . Executor
//go:generate moq -out mocks/logger.go -pkg mocks -skip-ensure -fmt goimports . Logger
//go:generate moq -out mocks/input_collector.go -pkg mocks -skip-ensure -fmt goimports . InputCollector

// Executor runs CLI commands and returns results.
type Executor interface {
	Run(ctx context.Context, prompt string) executor.Result
}

// Logger provides logging functionality.
type Logger interface {
	SetPhase(phase Phase)
	Print(format string, args ...any)
	PrintRaw(format string, args ...any)
	PrintSection(section Section)
	PrintAligned(text string)
	LogQuestion(question string, options []string)
	LogAnswer(answer string)
	LogDraftReview(action string, feedback string)
	Path() string
}

// InputCollector provides interactive input collection for plan creation.
type InputCollector interface {
	AskQuestion(ctx context.Context, question string, options []string) (string, error)
	AskDraftReview(ctx context.Context, question string, planContent string) (action string, feedback string, err error)
}

// Runner orchestrates the execution loop.
type Runner struct {
	cfg            Config
	log            Logger
	claude         Executor
	codex          Executor
	taskExecutor   Executor
	planExecutor   Executor
	taskExecName   string
	planExecName   string
	initErr        error
	inputCollector InputCollector
	iterationDelay time.Duration
	taskRetryCount int
}

// New creates a new Runner with the given configuration.
// If codex is enabled but the binary is not found in PATH, it is automatically disabled with a warning.
func New(cfg Config, log Logger) *Runner {
	// build claude executor with config values
	claudeExec := &executor.ClaudeExecutor{
		OutputHandler: func(text string) {
			log.PrintAligned(text)
		},
		Debug: cfg.Debug,
	}
	if cfg.AppConfig != nil {
		claudeExec.Command = cfg.AppConfig.ClaudeCommand
		claudeExec.Args = cfg.AppConfig.ClaudeArgs
		claudeExec.ErrorPatterns = cfg.AppConfig.ClaudeErrorPatterns
	}

	// build codex executor with config values
	codexExec := &executor.CodexExecutor{
		OutputHandler: func(text string) {
			log.PrintAligned(text)
		},
		Debug: cfg.Debug,
	}
	// build codex JSON executor for task/plan execution
	codexJSONExec := &executor.CodexJSONExecutor{
		OutputHandler: func(text string) {
			log.PrintAligned(text)
		},
		Debug: cfg.Debug,
	}
	if cfg.AppConfig != nil {
		codexExec.Command = cfg.AppConfig.CodexCommand
		codexExec.Model = cfg.AppConfig.CodexModel
		codexExec.ReasoningEffort = cfg.AppConfig.CodexReasoningEffort
		codexExec.TimeoutMs = cfg.AppConfig.CodexTimeoutMs
		codexExec.Sandbox = cfg.AppConfig.CodexSandbox
		codexExec.ErrorPatterns = cfg.AppConfig.CodexErrorPatterns
		codexJSONExec.Command = cfg.AppConfig.CodexCommand
		codexJSONExec.Model = cfg.AppConfig.CodexModel
		codexJSONExec.ReasoningEffort = cfg.AppConfig.CodexReasoningEffort
		codexJSONExec.TimeoutMs = cfg.AppConfig.CodexTimeoutMs
		codexJSONExec.Sandbox = cfg.AppConfig.CodexSandbox
		codexJSONExec.FullAuto = cfg.AppConfig.CodexFullAuto
		codexJSONExec.ErrorPatterns = cfg.AppConfig.CodexErrorPatterns
	}

	// auto-disable codex if the binary is not installed
	if cfg.CodexEnabled {
		codexCmd := codexExec.Command
		if codexCmd == "" {
			codexCmd = "codex"
		}
		if _, err := exec.LookPath(codexCmd); err != nil {
			log.Print("warning: codex not found (%s: %v), disabling codex review phase", codexCmd, err)
			cfg.CodexEnabled = false
		}
	}

	r := NewWithExecutors(cfg, log, claudeExec, codexExec)
	if r.taskExecName == executorCodex {
		r.taskExecutor = codexJSONExec
	}
	if r.planExecName == executorCodex {
		r.planExecutor = codexJSONExec
	}
	return r
}

// NewWithExecutors creates a new Runner with custom executors (for testing).
func NewWithExecutors(cfg Config, log Logger, claude, codex Executor) *Runner {
	// determine iteration delay from config or default
	iterDelay := DefaultIterationDelay
	if cfg.IterationDelayMs > 0 {
		iterDelay = time.Duration(cfg.IterationDelayMs) * time.Millisecond
	}

	// determine task retry count from config
	// appConfig.TaskRetryCountSet means user explicitly set it (even to 0 for no retries)
	retryCount := 1
	if cfg.AppConfig != nil && cfg.AppConfig.TaskRetryCountSet {
		retryCount = cfg.TaskRetryCount
	} else if cfg.TaskRetryCount > 0 {
		retryCount = cfg.TaskRetryCount
	}

	// determine task/plan executor selection
	taskExecName := executorClaude
	planExecName := executorClaude
	if cfg.AppConfig != nil {
		if cfg.AppConfig.TaskExecutor != "" {
			taskExecName = cfg.AppConfig.TaskExecutor
		}
		if cfg.AppConfig.PlanExecutor != "" {
			planExecName = cfg.AppConfig.PlanExecutor
		}
	}
	taskExecName = normalizeExecutorName(taskExecName)
	planExecName = normalizeExecutorName(planExecName)

	taskExec := resolveExecutor(taskExecName, claude, codex)
	planExec := resolveExecutor(planExecName, claude, codex)

	var initErr error
	if !isValidExecutorName(taskExecName) {
		initErr = fmt.Errorf("invalid task_executor: %s", taskExecName)
	} else if !isValidExecutorName(planExecName) {
		initErr = fmt.Errorf("invalid plan_executor: %s", planExecName)
	}

	return &Runner{
		cfg:            cfg,
		log:            log,
		claude:         claude,
		codex:          codex,
		taskExecutor:   taskExec,
		planExecutor:   planExec,
		taskExecName:   taskExecName,
		planExecName:   planExecName,
		initErr:        initErr,
		iterationDelay: iterDelay,
		taskRetryCount: retryCount,
	}
}

// SetInputCollector sets the input collector for plan creation mode.
func (r *Runner) SetInputCollector(c InputCollector) {
	r.inputCollector = c
}

func normalizeExecutorName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return executorClaude
	}
	return strings.ToLower(trimmed)
}

func isValidExecutorName(name string) bool {
	switch name {
	case executorClaude, executorCodex:
		return true
	default:
		return false
	}
}

func resolveExecutor(name string, claude, codex Executor) Executor {
	if name == executorCodex {
		return codex
	}
	return claude
}

// Run executes the main loop based on configured mode.
func (r *Runner) Run(ctx context.Context) error {
	if err := r.validateExecutors(); err != nil {
		return err
	}
	switch r.cfg.Mode {
	case ModeFull:
		return r.runFull(ctx)
	case ModeReview:
		return r.runReviewOnly(ctx)
	case ModeCodexOnly:
		return r.runCodexOnly(ctx)
	case ModeTasksOnly:
		return r.runTasksOnly(ctx)
	case ModePlan:
		return r.runPlanCreation(ctx)
	default:
		return fmt.Errorf("unknown mode: %s", r.cfg.Mode)
	}
}

func (r *Runner) validateExecutors() error {
	if r.initErr != nil {
		return r.initErr
	}

	if r.usesCodexPrimary() {
		cfg := r.cfg.AppConfig
		if cfg == nil {
			return errors.New("codex executor selected but config is missing")
		}
		codexCmd := cfg.CodexCommand
		if codexCmd == "" {
			codexCmd = "codex"
		}
		if _, err := exec.LookPath(codexCmd); err != nil {
			return fmt.Errorf("%s not found in PATH", codexCmd)
		}
		if !cfg.CodexFullAuto {
			return errors.New("codex_full_auto must be true when task_executor or plan_executor is codex")
		}
		sandbox := strings.TrimSpace(cfg.CodexSandbox)
		if sandbox == "" {
			sandbox = "read-only"
		}
		if strings.EqualFold(sandbox, "read-only") {
			return errors.New("codex_sandbox must allow writes (workspace-write or danger-full-access) when using codex for tasks or plan creation")
		}
	}

	return nil
}

func (r *Runner) usesCodexPrimary() bool {
	switch r.cfg.Mode {
	case ModePlan:
		return r.planExecName == executorCodex
	case ModeTasksOnly, ModeFull:
		return r.taskExecName == executorCodex
	default:
		return false
	}
}

// runFull executes the complete pipeline: tasks → review → codex → review.
func (r *Runner) runFull(ctx context.Context) error {
	if r.cfg.PlanFile == "" {
		return errors.New("plan file required for full mode")
	}

	// phase 1: task execution
	r.log.SetPhase(PhaseTask)
	r.log.PrintRaw("starting task execution phase\n")

	if err := r.runTaskPhase(ctx); err != nil {
		return fmt.Errorf("task phase: %w", err)
	}

	// phase 2: first review pass - address ALL findings
	r.log.SetPhase(PhaseReview)
	r.log.PrintSection(NewGenericSection("claude review 0: all findings"))

	if err := r.runClaudeReview(ctx, r.replacePromptVariables(r.cfg.AppConfig.ReviewFirstPrompt)); err != nil {
		return fmt.Errorf("first review: %w", err)
	}

	// phase 2.1: claude review loop (critical/major) before codex
	if err := r.runClaudeReviewLoop(ctx); err != nil {
		return fmt.Errorf("pre-codex review loop: %w", err)
	}

	// phase 2.5: codex external review loop
	r.log.SetPhase(PhaseCodex)
	r.log.PrintSection(NewGenericSection("codex external review"))

	if err := r.runCodexLoop(ctx); err != nil {
		return fmt.Errorf("codex loop: %w", err)
	}

	// phase 3: claude review loop (critical/major) after codex
	r.log.SetPhase(PhaseReview)

	if err := r.runClaudeReviewLoop(ctx); err != nil {
		return fmt.Errorf("post-codex review loop: %w", err)
	}

	r.log.Print("all phases completed successfully")
	return nil
}

// runReviewOnly executes only the review pipeline: review → codex → review.
func (r *Runner) runReviewOnly(ctx context.Context) error {
	// phase 1: first review
	r.log.SetPhase(PhaseReview)
	r.log.PrintSection(NewGenericSection("claude review 0: all findings"))

	if err := r.runClaudeReview(ctx, r.replacePromptVariables(r.cfg.AppConfig.ReviewFirstPrompt)); err != nil {
		return fmt.Errorf("first review: %w", err)
	}

	// phase 1.1: claude review loop (critical/major) before codex
	if err := r.runClaudeReviewLoop(ctx); err != nil {
		return fmt.Errorf("pre-codex review loop: %w", err)
	}

	// phase 2: codex external review loop
	r.log.SetPhase(PhaseCodex)
	r.log.PrintSection(NewGenericSection("codex external review"))

	if err := r.runCodexLoop(ctx); err != nil {
		return fmt.Errorf("codex loop: %w", err)
	}

	// phase 3: claude review loop (critical/major) after codex
	r.log.SetPhase(PhaseReview)

	if err := r.runClaudeReviewLoop(ctx); err != nil {
		return fmt.Errorf("post-codex review loop: %w", err)
	}

	r.log.Print("review phases completed successfully")
	return nil
}

// runCodexOnly executes only the codex pipeline: codex → review.
func (r *Runner) runCodexOnly(ctx context.Context) error {
	// phase 1: codex external review loop
	r.log.SetPhase(PhaseCodex)
	r.log.PrintSection(NewGenericSection("codex external review"))

	if err := r.runCodexLoop(ctx); err != nil {
		return fmt.Errorf("codex loop: %w", err)
	}

	// phase 2: claude review loop (critical/major) after codex
	r.log.SetPhase(PhaseReview)

	if err := r.runClaudeReviewLoop(ctx); err != nil {
		return fmt.Errorf("post-codex review loop: %w", err)
	}

	r.log.Print("codex phases completed successfully")
	return nil
}

// runTasksOnly executes only task phase, skipping all reviews.
func (r *Runner) runTasksOnly(ctx context.Context) error {
	if r.cfg.PlanFile == "" {
		return errors.New("plan file required for tasks-only mode")
	}

	r.log.SetPhase(PhaseTask)
	r.log.PrintRaw("starting task execution phase\n")

	if err := r.runTaskPhase(ctx); err != nil {
		return fmt.Errorf("task phase: %w", err)
	}

	r.log.Print("task execution completed successfully")
	return nil
}

func (r *Runner) runTaskExecutor(ctx context.Context, prompt string) executor.Result {
	if r.taskExecName == executorCodex {
		return r.taskExecutor.Run(ctx, prompt)
	}
	return r.runClaudeWithLimitRetry(ctx, prompt)
}

func (r *Runner) runPlanExecutor(ctx context.Context, prompt string) executor.Result {
	if r.planExecName == executorCodex {
		return r.planExecutor.Run(ctx, prompt)
	}
	return r.runClaudeWithLimitRetry(ctx, prompt)
}

func (r *Runner) taskExecutorLabel() string {
	if r.taskExecName == "" {
		return executorClaude
	}
	return r.taskExecName
}

func (r *Runner) planExecutorLabel() string {
	if r.planExecName == "" {
		return executorClaude
	}
	return r.planExecName
}

// runTaskPhase executes tasks until completion or max iterations.
// executes ONE Task section per iteration.
func (r *Runner) runTaskPhase(ctx context.Context) error {
	prompt := r.replacePromptVariables(r.cfg.AppConfig.TaskPrompt)
	retryCount := 0

	for i := 1; i <= r.cfg.MaxIterations; i++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("task phase: %w", ctx.Err())
		default:
		}

		r.log.PrintSection(NewTaskIterationSection(i))

		result := r.runTaskExecutor(ctx, prompt)
		if result.Error != nil {
			if err := r.handlePatternMatchError(result.Error, r.taskExecutorLabel()); err != nil {
				return err
			}
			return fmt.Errorf("%s execution: %w", r.taskExecutorLabel(), result.Error)
		}

		if result.Signal == SignalCompleted {
			// verify plan actually has no uncompleted checkboxes
			if r.hasUncompletedTasks() {
				r.log.Print("warning: completion signal received but plan still has [ ] items, continuing...")
				continue
			}
			r.log.PrintRaw("\nall tasks completed, starting code review...\n")
			return nil
		}

		if result.Signal == SignalFailed {
			if retryCount < r.taskRetryCount {
				r.log.Print("task failed, retrying...")
				retryCount++
				time.Sleep(r.iterationDelay)
				continue
			}
			return errors.New("task execution failed after retry (FAILED signal received)")
		}

		retryCount = 0
		// continue with same prompt - it reads from plan file each time
		time.Sleep(r.iterationDelay)
	}

	return fmt.Errorf("max iterations (%d) reached without completion", r.cfg.MaxIterations)
}

// runClaudeReview runs Claude review with the given prompt until REVIEW_DONE.
func (r *Runner) runClaudeReview(ctx context.Context, prompt string) error {
	result := r.runClaudeWithLimitRetry(ctx, prompt)
	if result.Error != nil {
		if err := r.handlePatternMatchError(result.Error, "claude"); err != nil {
			return err
		}
		return fmt.Errorf("claude execution: %w", result.Error)
	}

	if result.Signal == SignalFailed {
		return errors.New("review failed (FAILED signal received)")
	}

	if !IsReviewDone(result.Signal) {
		r.log.Print("warning: first review pass did not complete cleanly, continuing...")
	}

	return nil
}

// runClaudeReviewLoop runs claude review iterations using second review prompt.
func (r *Runner) runClaudeReviewLoop(ctx context.Context) error {
	// review iterations = 10% of max_iterations (min 3)
	maxReviewIterations := max(3, r.cfg.MaxIterations/10)

	for i := 1; i <= maxReviewIterations; i++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("review: %w", ctx.Err())
		default:
		}

		r.log.PrintSection(NewClaudeReviewSection(i, ": critical/major"))

		result := r.runClaudeWithLimitRetry(ctx, r.replacePromptVariables(r.cfg.AppConfig.ReviewSecondPrompt))
		if result.Error != nil {
			if err := r.handlePatternMatchError(result.Error, "claude"); err != nil {
				return err
			}
			return fmt.Errorf("claude execution: %w", result.Error)
		}

		if result.Signal == SignalFailed {
			return errors.New("review failed (FAILED signal received)")
		}

		if IsReviewDone(result.Signal) {
			r.log.Print("claude review complete - no more findings")
			return nil
		}

		r.log.Print("issues fixed, running another review iteration...")
		time.Sleep(r.iterationDelay)
	}

	r.log.Print("max claude review iterations reached, continuing...")
	return nil
}

// runCodexLoop runs the codex-claude review loop until no findings.
func (r *Runner) runCodexLoop(ctx context.Context) error {
	// skip codex phase if disabled
	if !r.cfg.CodexEnabled {
		r.log.Print("codex review disabled, skipping...")
		return nil
	}

	// codex iterations = 20% of max_iterations (min 3)
	maxCodexIterations := max(3, r.cfg.MaxIterations/5)

	var claudeResponse string // first iteration has no prior response

	for i := 1; i <= maxCodexIterations; i++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("codex loop: %w", ctx.Err())
		default:
		}

		r.log.PrintSection(NewCodexIterationSection(i))

		// run codex analysis
		codexResult := r.codex.Run(ctx, r.buildCodexPrompt(i == 1, claudeResponse))
		if codexResult.Error != nil {
			if err := r.handlePatternMatchError(codexResult.Error, "codex"); err != nil {
				return err
			}
			return fmt.Errorf("codex execution: %w", codexResult.Error)
		}

		if codexResult.Output == "" {
			r.log.Print("codex review returned no output, skipping...")
			break
		}

		// show codex findings summary before Claude evaluation
		r.showCodexSummary(codexResult.Output)

		// pass codex output to claude for evaluation and fixing
		r.log.SetPhase(PhaseClaudeEval)
		r.log.PrintSection(NewClaudeEvalSection())
		claudeResult := r.runClaudeWithLimitRetry(ctx, r.buildCodexEvaluationPrompt(codexResult.Output))

		// restore codex phase for next iteration
		r.log.SetPhase(PhaseCodex)
		if claudeResult.Error != nil {
			if err := r.handlePatternMatchError(claudeResult.Error, "claude"); err != nil {
				return err
			}
			return fmt.Errorf("claude execution: %w", claudeResult.Error)
		}

		claudeResponse = claudeResult.Output

		// exit only when claude sees "no findings" from codex
		if IsCodexDone(claudeResult.Signal) {
			r.log.Print("codex review complete - no more findings")
			return nil
		}

		time.Sleep(r.iterationDelay)
	}

	r.log.Print("max codex iterations reached, continuing to next phase...")
	return nil
}

// buildCodexPrompt creates the prompt for codex review.
func (r *Runner) buildCodexPrompt(isFirst bool, claudeResponse string) string {
	// build plan context if available
	planContext := ""
	if r.cfg.PlanFile != "" {
		planContext = fmt.Sprintf(`
## Plan Context
The code implements the plan at: %s

---
`, r.resolvePlanFilePath())
	}

	// different diff command based on iteration
	var diffInstruction, diffDescription string
	if isFirst {
		defaultBranch := r.getDefaultBranch()
		diffInstruction = fmt.Sprintf("Run: git diff %s...HEAD", defaultBranch)
		diffDescription = fmt.Sprintf("code changes between %s and HEAD branch", defaultBranch)
	} else {
		diffInstruction = "Run: git diff"
		diffDescription = "uncommitted changes (Claude's fixes from previous iteration)"
	}

	basePrompt := fmt.Sprintf(`%sReview the %s.

%s

Analyze for:
- Bugs and logic errors
- Security vulnerabilities
- Race conditions
- Error handling gaps
- Code quality issues

Report findings with file:line references. If no issues found, say "NO ISSUES FOUND".`, planContext, diffDescription, diffInstruction)

	if claudeResponse != "" {
		return fmt.Sprintf(`%s

---
PREVIOUS REVIEW CONTEXT:
Claude (previous reviewer) responded to your findings:

%s

Re-evaluate considering Claude's arguments. If Claude's fixes are correct, acknowledge them.
If Claude's arguments are invalid, explain why the issues still exist.`, basePrompt, claudeResponse)
	}

	return basePrompt
}

// hasUncompletedTasks checks if plan file has any uncompleted checkboxes.
func (r *Runner) hasUncompletedTasks() bool {
	content, err := os.ReadFile(r.resolvePlanFilePath())
	if err != nil {
		return true // assume incomplete if can't read
	}

	// look for uncompleted checkbox pattern: [ ] (not [x])
	for line := range strings.SplitSeq(string(content), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "- [ ]") {
			return true
		}
	}
	return false
}

// showCodexSummary displays a condensed summary of codex output before Claude evaluation.
// extracts text until first code block or 500 chars, whichever is shorter.
func (r *Runner) showCodexSummary(output string) {
	summary := output

	// trim to first code block if present
	if idx := strings.Index(summary, "```"); idx > 0 {
		summary = summary[:idx]
	}

	// limit to 5000 chars
	if len(summary) > 5000 {
		summary = summary[:5000] + "..."
	}

	summary = strings.TrimSpace(summary)
	if summary == "" {
		return
	}

	r.log.Print("codex findings:")
	for line := range strings.SplitSeq(summary, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		r.log.PrintAligned("  " + line)
	}
}

// ErrUserRejectedPlan is returned when user rejects the plan draft.
var ErrUserRejectedPlan = errors.New("user rejected plan")

// draftReviewResult holds the result of draft review handling.
type draftReviewResult struct {
	handled   bool   // true if draft was found and handled
	feedback  string // revision feedback (non-empty only for "revise" action)
	err       error  // error if review failed or user rejected
	completed bool   // true if plan creation completed (plan file written)
}

// handlePlanDraft processes PLAN_DRAFT signal if present in output.
// returns result indicating whether draft was handled and any feedback/errors.
func (r *Runner) handlePlanDraft(ctx context.Context, output string) draftReviewResult {
	planContent, draftErr := ParsePlanDraftPayload(output)
	if draftErr != nil {
		// log malformed signals (but not "no signal" which is expected)
		if !errors.Is(draftErr, ErrNoPlanDraftSignal) {
			r.log.Print("warning: %v", draftErr)
		}
		return draftReviewResult{handled: false}
	}

	return r.handlePlanDraftContent(ctx, planContent)
}

func (r *Runner) handlePlanDraftContent(ctx context.Context, planContent string) draftReviewResult {
	r.log.Print("plan draft ready for review")

	action, feedback, askErr := r.inputCollector.AskDraftReview(ctx, "Review the plan draft", planContent)
	if askErr != nil {
		return draftReviewResult{handled: true, err: fmt.Errorf("collect draft review: %w", askErr)}
	}

	// log the draft review action and feedback to progress file
	r.log.LogDraftReview(action, feedback)

	switch action {
	case "accept":
		r.log.Print("draft accepted, continuing to write plan file...")
		if r.planExecName == executorCodex {
			path, writeErr := r.writePlanFromDraft(planContent)
			if writeErr != nil {
				return draftReviewResult{handled: true, err: writeErr}
			}
			r.log.Print("plan file written: %s", path)
			return draftReviewResult{handled: true, completed: true}
		}
		return draftReviewResult{handled: true}
	case "revise":
		r.log.Print("revision requested, re-running with feedback...")
		return draftReviewResult{handled: true, feedback: feedback}
	case "reject":
		r.log.Print("plan rejected by user")
		return draftReviewResult{handled: true, err: ErrUserRejectedPlan}
	}

	return draftReviewResult{handled: true}
}

// handlePlanQuestion processes QUESTION signal if present in output.
// returns true if question was found and handled, false otherwise.
// returns error if question handling failed.
func (r *Runner) handlePlanQuestion(ctx context.Context, output string) (bool, error) {
	question, err := ParseQuestionPayload(output)
	if err != nil {
		// log malformed signals (but not "no signal" which is expected)
		if !errors.Is(err, ErrNoQuestionSignal) {
			r.log.Print("warning: %v", err)
		}
		return false, nil
	}

	r.log.LogQuestion(question.Question, question.Options)

	answer, askErr := r.inputCollector.AskQuestion(ctx, question.Question, question.Options)
	if askErr != nil {
		return true, fmt.Errorf("collect answer: %w", askErr)
	}

	r.log.LogAnswer(answer)
	return true, nil
}

// runPlanCreation executes the interactive plan creation loop.
// the loop continues until PLAN_READY signal or max iterations reached.
// handles QUESTION signals for Q&A and PLAN_DRAFT signals for draft review.
func (r *Runner) runPlanCreation(ctx context.Context) error {
	if r.cfg.PlanDescription == "" {
		return errors.New("plan description required for plan mode")
	}
	if r.inputCollector == nil {
		return errors.New("input collector required for plan mode")
	}

	r.log.SetPhase(PhasePlan)
	r.log.PrintRaw("starting interactive plan creation\n")
	r.log.Print("plan request: %s", r.cfg.PlanDescription)

	// plan iterations use 20% of max_iterations (min 5)
	maxPlanIterations := max(5, r.cfg.MaxIterations/5)

	// track revision feedback for context in next iteration
	var lastRevisionFeedback string

	for i := 1; i <= maxPlanIterations; i++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("plan creation: %w", ctx.Err())
		default:
		}

		r.log.PrintSection(NewPlanIterationSection(i))

		prompt := r.buildPlanPrompt()
		// append revision feedback context if present
		if lastRevisionFeedback != "" {
			prompt = fmt.Sprintf("%s\n\n---\nPREVIOUS DRAFT FEEDBACK:\nUser requested revisions with this feedback:\n%s\n\nPlease revise the plan accordingly and present a new PLAN_DRAFT.", prompt, lastRevisionFeedback)
			lastRevisionFeedback = "" // clear after use
		}

		result := r.runPlanExecutor(ctx, prompt)
		if result.Error != nil {
			if err := r.handlePatternMatchError(result.Error, r.planExecutorLabel()); err != nil {
				return err
			}
			return fmt.Errorf("%s execution: %w", r.planExecutorLabel(), result.Error)
		}

		if result.Signal == SignalFailed {
			return errors.New("plan creation failed (FAILED signal received)")
		}

		// check for PLAN_READY signal
		if IsPlanReady(result.Signal) {
			r.log.Print("plan creation completed")
			return nil
		}

		// check for PLAN_DRAFT signal - present draft for user review
		draftResult := r.handlePlanDraft(ctx, result.Output)
		if draftResult.err != nil {
			return draftResult.err
		}
		if draftResult.handled {
			if draftResult.completed {
				return nil
			}
			lastRevisionFeedback = draftResult.feedback
			time.Sleep(r.iterationDelay)
			continue
		}

		// check for QUESTION signal
		handled, err := r.handlePlanQuestion(ctx, result.Output)
		if err != nil {
			return err
		}
		if handled {
			time.Sleep(r.iterationDelay)
			continue
		}

		// fallback: detect plan draft markdown without signals (for non-claude executors)
		if draftText, ok := extractPlanDraftFromOutput(result.Output); ok {
			r.log.Print("warning: plan draft detected without signal, continuing with draft review")
			draftResult := r.handlePlanDraftContent(ctx, draftText)
			if draftResult.err != nil {
				return draftResult.err
			}
			if draftResult.handled {
				if draftResult.completed {
					return nil
				}
				lastRevisionFeedback = draftResult.feedback
				time.Sleep(r.iterationDelay)
				continue
			}
		}

		// no question, no draft, and no completion - continue
		time.Sleep(r.iterationDelay)
	}

	return fmt.Errorf("max plan iterations (%d) reached without completion", maxPlanIterations)
}

// handlePatternMatchError checks if err is a PatternMatchError and logs appropriate messages.
// Returns the error if it's a pattern match (to trigger graceful exit), nil otherwise.
func (r *Runner) handlePatternMatchError(err error, tool string) error {
	var patternErr *executor.PatternMatchError
	if errors.As(err, &patternErr) {
		r.log.Print("error: detected %q in %s output", patternErr.Pattern, tool)
		r.log.Print("run '%s' for more information", patternErr.HelpCmd)
		return err
	}
	return nil
}

// runClaudeWithLimitRetry executes Claude with automatic retry on usage limit errors.
func (r *Runner) runClaudeWithLimitRetry(ctx context.Context, prompt string) executor.Result {
	delay := r.iterationDelay
	if delay <= 0 {
		delay = DefaultIterationDelay
	}

	for {
		if ctx.Err() != nil {
			return executor.Result{Error: ctx.Err()}
		}

		result := r.claude.Run(ctx, prompt)
		if result.Error == nil {
			return result
		}

		var patternErr *executor.PatternMatchError
		if errors.As(result.Error, &patternErr) && isClaudeLimitPattern(patternErr.Pattern) {
			r.log.Print("warning: detected %q in claude output", patternErr.Pattern)
			wait := delay
			resetAt, hasReset := parseClaudeLimitReset(result.Output, time.Now())
			if hasReset {
				wait = time.Until(resetAt)
				if wait < time.Second {
					wait = time.Second
				}
				wait += 10 * time.Second
				r.log.Print("waiting until %s (%s, ~%s) before retrying claude (press Ctrl+C to stop)...",
					resetAt.Format("2006-01-02 15:04"),
					resetAt.Location(),
					wait.Round(time.Second))
			} else {
				r.log.Print("waiting %s before retrying claude (press Ctrl+C to stop)...", wait)
			}
			r.log.Print("run '%s' for more information", patternErr.HelpCmd)

			if err := sleepWithContext(ctx, wait); err != nil {
				return executor.Result{Error: err}
			}

			if !hasReset {
				delay = min(delay*2, ClaudeLimitBackoffMax)
			}
			continue
		}

		return result
	}
}

// isClaudeLimitPattern checks if the error pattern indicates a Claude usage limit.
func isClaudeLimitPattern(pattern string) bool {
	return strings.Contains(strings.ToLower(pattern), "hit your limit")
}

var claudeLimitResetRegex = regexp.MustCompile(`(?i)resets\s+(?:at\s+)?([0-9]{1,2})(?::([0-9]{2}))?\s*([ap]m)\s*(?:\(([^)]+)\))?`)

// parseClaudeLimitReset extracts the reset time from Claude's limit message.
func parseClaudeLimitReset(output string, now time.Time) (time.Time, bool) {
	matches := claudeLimitResetRegex.FindStringSubmatch(output)
	if matches == nil {
		return time.Time{}, false
	}

	hour, err := strconv.Atoi(matches[1])
	if err != nil || hour < 1 || hour > 12 {
		return time.Time{}, false
	}

	minute := 0
	if matches[2] != "" {
		minute, err = strconv.Atoi(matches[2])
		if err != nil || minute < 0 || minute > 59 {
			return time.Time{}, false
		}
	}

	ampm := strings.ToLower(matches[3])
	switch ampm {
	case "am":
		if hour == 12 {
			hour = 0
		}
	case "pm":
		if hour != 12 {
			hour += 12
		}
	default:
		return time.Time{}, false
	}

	loc := time.Local
	if matches[4] != "" {
		loc, err = time.LoadLocation(matches[4])
		if err != nil {
			return time.Time{}, false
		}
	}

	nowLoc := now.In(loc)
	reset := time.Date(nowLoc.Year(), nowLoc.Month(), nowLoc.Day(), hour, minute, 0, 0, loc)
	if !reset.After(nowLoc) {
		reset = reset.Add(24 * time.Hour)
	}

	return reset, true
}

func extractPlanDraftFromOutput(output string) (string, bool) {
	text := strings.TrimSpace(output)
	if text == "" {
		return "", false
	}

	// prefer fenced markdown block
	start := strings.Index(text, "```")
	if start >= 0 {
		rest := text[start+3:]
		if strings.HasPrefix(rest, "markdown") {
			rest = rest[len("markdown"):]
		}
		// trim leading newline
		rest = strings.TrimLeft(rest, "\r\n")
		end := strings.Index(rest, "```")
		if end >= 0 {
			draft := strings.TrimSpace(rest[:end])
			if draft != "" {
				return draft, true
			}
		}
	}

	// fallback: detect inline markdown plan without fences
	planIdx := strings.Index(text, "# Plan")
	if planIdx >= 0 {
		draft := strings.TrimSpace(text[planIdx:])
		if draft != "" {
			return draft, true
		}
	}

	return "", false
}

var planSlugRe = regexp.MustCompile(`[^a-z0-9]+`)

func (r *Runner) writePlanFromDraft(planContent string) (string, error) {
	plansDir := "docs/plans"
	if r.cfg.AppConfig != nil && r.cfg.AppConfig.PlansDir != "" {
		plansDir = r.cfg.AppConfig.PlansDir
	}

	if err := os.MkdirAll(plansDir, 0o750); err != nil {
		return "", fmt.Errorf("create plans dir: %w", err)
	}

	slug := strings.ToLower(strings.TrimSpace(r.cfg.PlanDescription))
	slug = planSlugRe.ReplaceAllString(slug, "-")
	slug = strings.Trim(slug, "-")
	if slug == "" {
		slug = "plan"
	}

	date := time.Now().Format("2006-01-02")
	filename := fmt.Sprintf("%s-%s.md", date, slug)
	path := filepath.Join(plansDir, filename)

	if _, err := os.Stat(path); err == nil {
		for i := 2; ; i++ {
			alt := filepath.Join(plansDir, fmt.Sprintf("%s-%s-%d.md", date, slug, i))
			if _, err := os.Stat(alt); os.IsNotExist(err) {
				path = alt
				break
			}
		}
	}

	content := strings.TrimSpace(planContent)
	if !strings.HasSuffix(content, "\n") {
		content += "\n"
	}

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		return "", fmt.Errorf("write plan file: %w", err)
	}

	return path, nil
}

// sleepWithContext pauses for the given duration or returns early if the context is canceled.
func sleepWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

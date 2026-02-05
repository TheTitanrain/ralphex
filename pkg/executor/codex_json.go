package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// CodexJSONExecutor runs codex CLI with JSONL output parsing for task/plan execution.
// It consumes agent_message items from the JSON stream and detects ralphex signals.
type CodexJSONExecutor struct {
	Command         string            // command to execute, defaults to "codex"
	Model           string            // model to use, defaults to gpt-5.2-codex
	ReasoningEffort string            // reasoning effort level, defaults to "xhigh"
	TimeoutMs       int               // stream idle timeout in ms, defaults to 3600000
	Sandbox         string            // sandbox mode, defaults to "read-only"
	FullAuto        bool              // enable --full-auto for code edits
	ProjectDoc      string            // path to project documentation file
	OutputHandler   func(text string) // called for each text chunk, can be nil
	Debug           bool              // enable debug output
	ErrorPatterns   []string          // patterns to detect in output (e.g., rate limit messages)
	runner          CodexRunner       // for testing, nil uses default
}

type codexJSONEvent struct {
	Type string `json:"type"`
	Item *struct {
		ID     string `json:"id"`
		Type   string `json:"type"`
		Text   string `json:"text"`
		Delta  string `json:"delta"`
		Status string `json:"status"`
	} `json:"item"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// Run executes codex CLI with JSON output and returns accumulated text.
// Only agent_message items are included in output for signal detection.
func (e *CodexJSONExecutor) Run(ctx context.Context, prompt string) Result {
	cmd := e.Command
	if cmd == "" {
		cmd = "codex"
	}

	model := e.Model
	if model == "" {
		model = "gpt-5.2-codex"
	}

	reasoningEffort := e.ReasoningEffort
	if reasoningEffort == "" {
		reasoningEffort = "xhigh"
	}

	timeoutMs := e.TimeoutMs
	if timeoutMs <= 0 {
		timeoutMs = 3600000
	}

	sandbox := e.Sandbox
	if sandbox == "" {
		sandbox = "read-only"
	}
	// disable sandbox in docker (landlock doesn't work in containers)
	if os.Getenv("RALPHEX_DOCKER") == "1" {
		sandbox = "danger-full-access"
	}

	args := []string{
		"exec",
		"--json",
		"--sandbox", sandbox,
		"-c", fmt.Sprintf("model=%q", model),
		"-c", "model_reasoning_effort=" + reasoningEffort,
		"-c", fmt.Sprintf("stream_idle_timeout_ms=%d", timeoutMs),
	}
	if e.FullAuto {
		args = append(args, "--full-auto")
	}
	if e.ProjectDoc != "" {
		args = append(args, "-c", fmt.Sprintf("project_doc=%q", e.ProjectDoc))
	}
	args = append(args, prompt)

	runner := e.runner
	if runner == nil {
		runner = &execCodexRunner{}
	}

	streams, wait, err := runner.Run(ctx, cmd, args...)
	if err != nil {
		return Result{Error: fmt.Errorf("start codex: %w", err)}
	}

	// drain stderr to avoid blocking; optionally show if debug enabled
	stderrDone := make(chan struct {
		text string
		err  error
	}, 1)
	go func() {
		text, err := e.processStderr(ctx, streams.Stderr)
		stderrDone <- struct {
			text string
			err  error
		}{text: text, err: err}
	}()

	output, signal, streamErr, parseErr := e.parseJSONStream(ctx, streams.Stdout)

	stderrResult := <-stderrDone
	stderrText := stderrResult.text
	stderrErr := stderrResult.err
	waitErr := wait()

	// determine final error (prefer stream/parse errors over wait error)
	var finalErr error
	switch {
	case streamErr != nil && !errors.Is(streamErr, context.Canceled):
		finalErr = streamErr
	case parseErr != nil:
		finalErr = parseErr
	case stderrErr != nil && !errors.Is(stderrErr, context.Canceled):
		finalErr = stderrErr
	case waitErr != nil:
		if ctx.Err() != nil {
			finalErr = fmt.Errorf("context error: %w", ctx.Err())
		} else {
			finalErr = fmt.Errorf("codex exited with error: %w", waitErr)
		}
	}

	// check for error patterns in output or stderr
	pattern := checkErrorPatterns(output, e.ErrorPatterns)
	if pattern == "" {
		pattern = checkErrorPatterns(stderrText, e.ErrorPatterns)
	}
	if pattern != "" {
		return Result{
			Output: output,
			Signal: signal,
			Error:  &PatternMatchError{Pattern: pattern, HelpCmd: "codex /status"},
		}
	}

	return Result{Output: output, Signal: signal, Error: finalErr}
}

func (e *CodexJSONExecutor) parseJSONStream(ctx context.Context, r io.Reader) (output string, signal string, streamErr error, parseErr error) {
	var out strings.Builder
	var sig string

	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, maxScannerBuffer)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return out.String(), sig, ctx.Err(), nil
		default:
		}

		line := scanner.Text()
		if line == "" {
			continue
		}

		var event codexJSONEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			if e.Debug && e.OutputHandler != nil {
				e.OutputHandler("[debug] non-JSON line: " + line + "\n")
			}
			out.WriteString(line)
			out.WriteString("\n")
			if e.OutputHandler != nil {
				e.OutputHandler(line + "\n")
			}
			if s := detectSignal(line); s != "" {
				sig = s
			}
			continue
		}

		if evErr := e.extractError(&event); evErr != nil {
			streamErr = evErr
		}

		text := e.extractText(&event)
		if text == "" {
			if e.Debug && e.OutputHandler != nil {
				e.OutputHandler(fmt.Sprintf("[debug] codex event: %s item=%s\n", event.Type, event.ItemType()))
			}
			continue
		}

		out.WriteString(text)
		if e.OutputHandler != nil {
			e.OutputHandler(text)
		}
		if s := detectSignal(text); s != "" {
			sig = s
		}
	}

	if err := scanner.Err(); err != nil {
		return out.String(), sig, streamErr, fmt.Errorf("stream read: %w", err)
	}
	return out.String(), sig, streamErr, nil
}

func (e *CodexJSONExecutor) extractText(event *codexJSONEvent) string {
	if event == nil || event.Item == nil {
		return ""
	}
	switch event.Item.Type {
	case "agent_message", "output_text", "message":
		// expected text carriers
	default:
		return ""
	}
	if event.Item.Text != "" {
		return event.Item.Text
	}
	if event.Item.Delta != "" {
		return event.Item.Delta
	}
	return ""
}

func (e *CodexJSONExecutor) extractError(event *codexJSONEvent) error {
	if event == nil {
		return nil
	}
	switch event.Type {
	case "error":
		if event.Error != nil && event.Error.Message != "" {
			return fmt.Errorf("codex error: %s", event.Error.Message)
		}
		return errors.New("codex error")
	case "turn.failed":
		return errors.New("codex turn failed")
	case "item.failed":
		return errors.New("codex item failed")
	}
	return nil
}

func (e *codexJSONEvent) ItemType() string {
	if e == nil || e.Item == nil {
		return ""
	}
	return e.Item.Type
}

func (e *CodexJSONExecutor) processStderr(ctx context.Context, r io.Reader) (string, error) {
	if r == nil {
		return "", nil
	}
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, maxScannerBuffer)
	var stderr strings.Builder

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return stderr.String(), fmt.Errorf("context done: %w", ctx.Err())
		default:
		}

		line := scanner.Text()
		if line == "" {
			continue
		}
		stderr.WriteString(line)
		stderr.WriteString("\n")
		if e.Debug && e.OutputHandler != nil {
			e.OutputHandler(line + "\n")
		}
	}
	if err := scanner.Err(); err != nil {
		return stderr.String(), fmt.Errorf("read stderr: %w", err)
	}
	return stderr.String(), nil
}

# ralphex

Autonomous plan execution with Claude Code - Go rewrite of ralph.py.

## Quick Guidance

- Follow the current plan file and complete one task section per iteration.
- Prefer small, reviewable changes; avoid unrelated refactors.
- Use existing patterns and project conventions.
- Read `llms.txt` for LLM usage instructions and Claude Code integration commands.

## Build Commands

```bash
make build      # build binary to .bin/ralphex
make test       # run tests with coverage
make lint       # run golangci-lint
make fmt        # format code
```

## Project Structure

```
cmd/ralphex/        # main entry point, CLI parsing
pkg/config/         # configuration loading, defaults, prompts, agents
pkg/executor/       # claude and codex CLI execution
pkg/git/            # git operations using go-git library
pkg/plan/           # plan file selection and manipulation
pkg/processor/      # orchestration loop, prompts, signals
pkg/progress/       # timestamped logging with color
pkg/web/            # web dashboard, SSE streaming, session management
e2e/                # playwright e2e tests for web dashboard
docs/plans/         # plan files location
```

## Code Style

- Use jessevdk/go-flags for CLI parsing.
- All comments lowercase except godoc.
- Table-driven tests with testify.
- 80%+ test coverage target.

## Key Patterns

- Signal-based completion detection (COMPLETED, FAILED, REVIEW_DONE).
- Plan creation signals: QUESTION (JSON payload), PLAN_DRAFT, PLAN_READY.
- Streaming output with timestamps.
- Progress logging to files with file locking for active session detection.
- Multiple execution modes: full, tasks-only, review-only, codex-only, plan creation.
- Configuration via `~/.config/ralphex/` with embedded defaults.
- File watching for multi-session dashboard using fsnotify.

## Git Package API

- Use `git.NewService(path, logger) (*Service, error)` as the single entry point.
- All git operations are methods on `Service`.
- Internal `repo` type is unexported; use `Service` only.

## Plan Creation Mode

- Uses `--plan "description"` with interactive Q&A.
- Question signal format:
  <<<RALPHEX:QUESTION>>>
  {"question": "...", "options": [...]}
  <<<RALPHEX:END>>>
- Draft review uses PLAN_DRAFT; user can Accept/Revise/Reject.
- PLAN_READY indicates plan file written; prompt user to continue.

## Platform Support

- Linux/macOS: full support.
- Windows limitations:
  - process group signals not available.
  - file locking not available (active session detection disabled).

## Cross-Platform Development

- Use build tags and split files: `*_unix.go` / `*_windows.go`.
- Keep platform-specific code isolated; use no-op stubs on Windows where needed.
- Cross-compile to verify Windows builds:
  `GOOS=windows GOARCH=amd64 go build ./...`

## Configuration

- Global: `~/.config/ralphex/`
- Local: `.ralphex/`
- Precedence: CLI flags > local > global > embedded defaults.
- Prompts: `~/.config/ralphex/prompts/*.txt` or `.ralphex/prompts/*.txt`
- Agents: `~/.config/ralphex/agents/*.txt` or `.ralphex/agents/*.txt`

## Config Defaults Behavior

- Config/prompts/agents are installed as commented templates.
- Files with only comments are safe to overwrite on updates.
- Uncommenting any line marks a file as customized and prevents overwrite.
- Fallback uses embedded defaults when a file is all-commented.
- `*Set` flags distinguish explicit `false`/`0` from "not set".

## Error Pattern Detection

- `claude_error_patterns` and `codex_error_patterns` are comma-separated.
- Matching is case-insensitive substring search.
- On match, ralphex exits gracefully with pattern info and help command.

## Agent System

- Default agents: implementation, quality, documentation, simplification, testing.
- Prompt variables: `{{PLAN_FILE}}`, `{{PROGRESS_FILE}}`, `{{GOAL}}`, `{{DEFAULT_BRANCH}}`, `{{agent:name}}`.
- Local agents replace global if any `.txt` exists in `.ralphex/agents/`.

## Testing

- `go test ./...` and `go test -cover ./...`.
- E2E tests under `e2e/` (Playwright).
- After code changes: run e2e test with toy project to validate streaming output.

## Workflow Rules

- Never modify CHANGELOG during development.
- Don’t add entries to existing version sections.
- Use `.golangci.yml` exclusions instead of `_, _ =` for fmt.Fprintf/Fprintln.
- When exporting functions, update all callers including tests.

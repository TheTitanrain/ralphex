package executor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCodexJSONExecutor_Run_Success(t *testing.T) {
	stdout := strings.Join([]string{
		`{"type":"thread.started","thread_id":"t1"}`,
		`{"type":"item.completed","item":{"id":"item_1","type":"agent_message","text":"Task done\n<<<RALPHEX:ALL_TASKS_DONE>>>"}}`,
		`{"type":"turn.completed"}`,
	}, "\n")

	mock := &mockCodexRunner{
		runFunc: func(_ context.Context, _ string, _ ...string) (CodexStreams, func() error, error) {
			return mockStreams("", stdout), mockWait(), nil
		},
	}

	e := &CodexJSONExecutor{runner: mock}
	result := e.Run(context.Background(), "do stuff")

	require.NoError(t, result.Error)
	assert.Contains(t, result.Output, "Task done")
	assert.Equal(t, "<<<RALPHEX:ALL_TASKS_DONE>>>", result.Signal)
}

func TestCodexJSONExecutor_Run_OutputText(t *testing.T) {
	stdout := strings.Join([]string{
		`{"type":"thread.started","thread_id":"t1"}`,
		`{"type":"item.completed","item":{"id":"item_1","type":"output_text","text":"Hello there\n<<<RALPHEX:PLAN_READY>>>"}}`,
		`{"type":"turn.completed"}`,
	}, "\n")

	mock := &mockCodexRunner{
		runFunc: func(_ context.Context, _ string, _ ...string) (CodexStreams, func() error, error) {
			return mockStreams("", stdout), mockWait(), nil
		},
	}

	e := &CodexJSONExecutor{runner: mock}
	result := e.Run(context.Background(), "plan")

	require.NoError(t, result.Error)
	assert.Contains(t, result.Output, "Hello there")
	assert.Equal(t, "<<<RALPHEX:PLAN_READY>>>", result.Signal)
}

func TestCodexJSONExecutor_Run_Args(t *testing.T) {
	var capturedArgs []string
	mock := &mockCodexRunner{
		runFunc: func(_ context.Context, _ string, args ...string) (CodexStreams, func() error, error) {
			capturedArgs = args
			return mockStreams("", `{"type":"turn.completed"}`), mockWait(), nil
		},
	}

	e := &CodexJSONExecutor{
		runner:    mock,
		Sandbox:   "workspace-write",
		FullAuto:  true,
		TimeoutMs: 1234,
	}
	result := e.Run(context.Background(), "prompt")

	require.NoError(t, result.Error)

	argsStr := strings.Join(capturedArgs, " ")
	assert.Contains(t, argsStr, "exec")
	assert.Contains(t, argsStr, "--json")
	assert.Contains(t, argsStr, "--full-auto")
	assert.Contains(t, argsStr, "--sandbox workspace-write")
	assert.Contains(t, argsStr, "stream_idle_timeout_ms=1234")
}

func TestCodexJSONExecutor_Run_ErrorPatternInStderr(t *testing.T) {
	stderr := `error=http 429 Too Many Requests: {"error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`
	stdout := `{"type":"turn.failed"}`

	mock := &mockCodexRunner{
		runFunc: func(_ context.Context, _ string, _ ...string) (CodexStreams, func() error, error) {
			return mockStreams(stderr, stdout), mockWait(), nil
		},
	}

	e := &CodexJSONExecutor{
		runner:        mock,
		ErrorPatterns: []string{"usage_limit_reached", "Too Many Requests"},
	}
	result := e.Run(context.Background(), "prompt")

	require.Error(t, result.Error)
	var patternErr *PatternMatchError
	require.True(t, errors.As(result.Error, &patternErr))
	assert.Equal(t, "usage_limit_reached", patternErr.Pattern)
}

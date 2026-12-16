package runner_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/stretchr/testify/require"
)

// startCloseStdinProcess starts a "close-stdin" fake worker that, on
// startup, closes the read end of the protocol pipe and announces this by
// writing to stderr. It waits for that announcement before returning so the
// caller may then dispatch a request that provably reaches nothing: the
// worker is still alive (so Done() is open, matching the death→reaped
// window), but every write to its stdin fails with zero bytes (EPIPE). This
// deterministically exercises the ErrWorkerExitedBeforeRequest path.
func startCloseStdinProcess(t *testing.T) (context.Context, *runner.PersistentWorkerProcess) {
	t.Helper()
	ctx, command := newPersistentWorkerProcessCommand(t, "close-stdin")
	stderrFile, err := os.CreateTemp(t.TempDir(), "stderr")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stderrFile.Close()) })
	command.Stderr = stderrFile
	process := startPersistentWorkerProcess(t, command)
	// The worker writes the marker exactly once it has closed its stdin.
	require.Eventually(t, func() bool {
		contents, err := os.ReadFile(stderrFile.Name())
		return err == nil && len(contents) > 0
	}, 5*time.Second, time.Millisecond)
	return ctx, process
}

// TestPersistentWorkerProcessExitedBeforeSend verifies that Execute returns
// ErrWorkerExitedBeforeRequest when none of the request reached the worker.
// The "close-stdin" worker deterministically makes the first write fail with
// zero bytes while Done() is still open, which is the exact shape of the
// death→reaped race window the sentinel exists for.
func TestPersistentWorkerProcessExitedBeforeSend(t *testing.T) {
	ctx, process := startCloseStdinProcess(t)
	response, err := process.Execute(ctx, []byte{0xff, 0x00, 0x80})
	require.Error(t, err)
	require.Nil(t, response)
	require.ErrorIs(t, err, runner.ErrWorkerExitedBeforeRequest)

	// The sentinel path closes the process; a subsequent call observes
	// the reaped state through the pre-write Done() check and still
	// surfaces the sentinel (so the runner keeps reporting NotFound
	// instead of a transient mid-exchange failure).
	response, err = process.Execute(ctx, []byte{0xff, 0x00, 0x80})
	require.Error(t, err)
	require.Nil(t, response)
	require.ErrorIs(t, err, runner.ErrWorkerExitedBeforeRequest)
}

// TestPersistentWorkerProcessRequestSentIsNotSentinel verifies the
// conservative boundary: once any byte of the request reached the worker,
// the resulting failure is ambiguous and must NOT be the sentinel, because
// the request may have been partially or fully consumed. The "exit" worker
// reads the request and only then exits, so the write provably succeeded;
// the subsequent read failure (EOF) is therefore legitimately a
// non-NotFound condition.
func TestPersistentWorkerProcessRequestSentIsNotSentinel(t *testing.T) {
	ctx, command := newPersistentWorkerProcessCommand(t, "exit")
	process := startPersistentWorkerProcess(t, command)
	// The worker reads the request, then exits 23 without responding.
	// The request reached it, so the failure must not be the sentinel.
	response, err := process.Execute(ctx, []byte("anything"))
	require.Error(t, err)
	require.Nil(t, response)
	require.False(t, errors.Is(err, runner.ErrWorkerExitedBeforeRequest))
}

// TestPersistentWorkerProcessPreCancelledRequestIsNotSentinel ensures that a
// request which never started executing (context already canceled) reports
// the context error, not the sentinel, so NotFound is never returned for a
// request that was simply never dispatched.
func TestPersistentWorkerProcessPreCancelledRequestIsNotSentinel(t *testing.T) {
	ctx, command := newPersistentWorkerProcessCommand(t, "echo")
	process := startPersistentWorkerProcess(t, command)
	actionContext, cancelAction := context.WithCancel(ctx)
	cancelAction()
	response, err := process.Execute(actionContext, []byte("cancelled"))
	require.Error(t, err)
	require.Nil(t, response)
	require.False(t, errors.Is(err, runner.ErrWorkerExitedBeforeRequest))
}

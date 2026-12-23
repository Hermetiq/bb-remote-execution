//go:build !windows
// +build !windows

package runner_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"golang.org/x/sys/unix"
)

// isProcessRunning returns whether a process exists and is not a zombie. The
// children of a worker remain zombies if the test is not running under an
// init process that reaps them.
func isProcessRunning(processID int) bool {
	if unix.Kill(processID, 0) != nil {
		return false
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", processID))
	return err != nil || !bytes.Contains(stat, []byte(") Z "))
}

// TestPersistentWorkerProcessChildren checks that processes started by a
// worker are gone once the worker is reported to have stopped, regardless
// of whether it was killed or exited by itself.
func TestPersistentWorkerProcessChildren(t *testing.T) {
	for _, mode := range []string{"stuck", "wrapper-exit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, command := newPersistentWorkerProcessCommand(t, mode)
			command.Args = append(command.Args, "--wrap")
			sysProcAttr := command.SysProcAttr
			stderrPath := filepath.Join(t.TempDir(), "stderr")
			stderr, err := os.Create(stderrPath)
			require.NoError(t, err)
			defer stderr.Close()
			command.Stderr = stderr
			process := startPersistentWorkerProcess(t, command)

			var childProcessID int
			require.Eventually(t, func() bool {
				contents, err := os.ReadFile(stderrPath)
				require.NoError(t, err)
				line, _, found := bytes.Cut(contents, []byte("\n"))
				if !found {
					return false
				}
				_, err = fmt.Sscanf(string(line), "child %d", &childProcessID)
				require.NoError(t, err)
				return true
			}, 5*time.Second, time.Millisecond)
			if mode == "stuck" {
				require.True(t, isProcessRunning(childProcessID))
				require.NoError(t, process.Close())
			}
			select {
			case <-process.Done():
			case <-ctx.Done():
				t.Fatal("Worker did not stop")
			}
			require.False(t, isProcessRunning(childProcessID))

			// The attributes are shared with ordinary actions, which
			// should not be affected.
			require.False(t, sysProcAttr.Setpgid)
		})
	}
}

// TestPersistentWorkerProcessEscapedChildren checks that processes started by
// a worker that leave its process group (e.g., by calling setsid()) are also
// killed when the worker is killed. Without walking the parent process ID
// lineage, such processes would survive the process group kill.
func TestPersistentWorkerProcessEscapedChildren(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Killing escaped descendants is only implemented on Linux")
	}
	ctx, command := newPersistentWorkerProcessCommand(t, "stuck")
	command.Args = append(command.Args, "--wrap", "--escape")
	stderrPath := filepath.Join(t.TempDir(), "stderr")
	stderr, err := os.Create(stderrPath)
	require.NoError(t, err)
	defer stderr.Close()
	command.Stderr = stderr
	process := startPersistentWorkerProcess(t, command)

	var childProcessID int
	require.Eventually(t, func() bool {
		contents, err := os.ReadFile(stderrPath)
		require.NoError(t, err)
		line, _, found := bytes.Cut(contents, []byte("\n"))
		if !found {
			return false
		}
		_, err = fmt.Sscanf(string(line), "child %d", &childProcessID)
		require.NoError(t, err)
		return true
	}, 5*time.Second, time.Millisecond)

	// The child should be running and in its own process group, having
	// escaped the worker's process group via setsid().
	require.True(t, isProcessRunning(childProcessID))
	childPGID, err := syscall.Getpgid(childProcessID)
	require.NoError(t, err)
	require.NotEqual(t, command.Process.Pid, childPGID)

	require.NoError(t, process.Close())
	select {
	case <-process.Done():
	case <-ctx.Done():
		t.Fatal("Worker did not stop")
	}
	require.False(t, isProcessRunning(childProcessID))
}

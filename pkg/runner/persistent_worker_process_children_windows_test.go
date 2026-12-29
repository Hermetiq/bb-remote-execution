//go:build windows
// +build windows

package runner_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"golang.org/x/sys/windows"
)

// TestPersistentWorkerProcessChildren checks that processes started by a
// worker are gone once the worker is reported to have stopped, regardless
// of whether it was killed or exited by itself.
func TestPersistentWorkerProcessChildren(t *testing.T) {
	for _, mode := range []string{"stuck", "wrapper-exit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, command := newPersistentWorkerProcessCommand(t, mode)
			command.Args = append(command.Args, "--wrap")
			sysProcAttr := command.SysProcAttr
			originalSysProcAttr := *sysProcAttr
			stderrPath := filepath.Join(t.TempDir(), "stderr")
			stderr, err := os.Create(stderrPath)
			require.NoError(t, err)
			defer stderr.Close()
			command.Stderr = stderr
			process := startPersistentWorkerProcess(t, command)

			var childProcessID uint32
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

			// If the child can't be opened, it's already gone.
			child, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_TERMINATE, false, childProcessID)
			if mode == "stuck" {
				require.NoError(t, err)
				event, err := windows.WaitForSingleObject(child, 0)
				require.NoError(t, err)
				require.Equal(t, uint32(windows.WAIT_TIMEOUT), event)
				require.NoError(t, process.Close())
			}
			select {
			case <-process.Done():
			case <-ctx.Done():
				t.Fatal("Worker did not stop")
			}
			if err == nil {
				defer windows.CloseHandle(child)
				defer windows.TerminateProcess(child, 1)
				event, err := windows.WaitForSingleObject(child, 0)
				require.NoError(t, err)
				require.Equal(t, uint32(windows.WAIT_OBJECT_0), event, "Child process is still running")
			}

			// The attributes are shared with ordinary actions, which
			// should not be affected.
			require.Equal(t, originalSysProcAttr, *sysProcAttr)
		})
	}
}

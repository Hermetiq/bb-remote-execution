//go:build !windows
// +build !windows

package runner

import (
	"os"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// maximumProcessGroupExitDelay is the amount of time to wait for the
// children of a worker to disappear after they have been killed. This is
// only reached if they are not reaped, because bb_runner is not running
// under an init process.
const maximumProcessGroupExitDelay = time.Second

// persistentWorkerProcessGroup keeps track of the processes started by a
// worker.
type persistentWorkerProcessGroup struct {
	// Processes started by the worker that left its process group, and
	// were killed by kill(). As these are reparented once the worker
	// exits, they can no longer be found by the time they are waited for.
	escapedProcessIDs []int
}

// startPersistentWorkerCommand starts the worker in a process group of its
// own. Workers are often started through a wrapper script (e.g., the
// launcher of java_binary() when the class path is long), which means that
// the process we start is merely the parent of the actual compiler.
func startPersistentWorkerCommand(command *exec.Cmd) (*persistentWorkerProcessGroup, error) {
	// The attributes may be shared with other commands.
	var sysProcAttr syscall.SysProcAttr
	if command.SysProcAttr != nil {
		sysProcAttr = *command.SysProcAttr
	}
	sysProcAttr.Setpgid = true
	sysProcAttr.Pgid = 0
	command.SysProcAttr = &sysProcAttr
	if err := command.Start(); err != nil {
		return nil, err
	}
	return &persistentWorkerProcessGroup{}, nil
}

// kill the worker, including any children that it has started. It may be
// called after the worker has been reaped, as its children may still be
// running. Process IDs are not reused while a process group with the same
// ID exists.
func (processGroup *persistentWorkerProcessGroup) kill(process *os.Process) error {
	// Kill descendants that left the worker's process group (e.g., by
	// calling setsid()) before the group kill, while the worker's
	// process tree is still intact and they can be found by their parent
	// process IDs.
	processGroup.escapedProcessIDs = killPersistentWorkerDescendants(process.Pid)
	// Ignore errors. ESRCH indicates that nothing is running anymore. On
	// macOS, EPERM is returned if all processes in the group are already
	// exiting. If the worker itself can't be killed, this is reported below.
	unix.Kill(-process.Pid, unix.SIGKILL)
	return process.Kill()
}

// wait for children of a worker that has been killed and reaped, so that
// they no longer access its files. Any error other than ESRCH indicates that
// the process group still exists. Notably, on macOS EPERM is returned while
// the last processes in the group are exiting. Children that left the
// process group are waited for individually.
func (processGroup *persistentWorkerProcessGroup) wait(process *os.Process) {
	deadline := time.Now().Add(maximumProcessGroupExitDelay)
	for _, processID := range append([]int{-process.Pid}, processGroup.escapedProcessIDs...) {
		for delay := time.Millisecond; unix.Kill(processID, 0) != unix.ESRCH && time.Now().Before(deadline); delay = min(2*delay, 50*time.Millisecond) {
			time.Sleep(delay)
		}
	}
}

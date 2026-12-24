package runner

import (
	"errors"
	"os"
	"os/exec"

	"golang.org/x/sys/windows"
)

// configurePersistentWorkerCommand does nothing on Windows. Children of a
// worker are not killed along with it. Killing them requires the worker to
// be placed in a job object.
func configurePersistentWorkerCommand(command *exec.Cmd) {}

func waitForPersistentWorkerChildren(process *os.Process, escapedProcessIDs []int) {}

func killPersistentWorkerProcess(process *os.Process) ([]int, error) {
	const stillActiveExitCode = 259
	var killError error
	if err := process.WithHandle(func(handle uintptr) {
		processHandle := windows.Handle(handle)
		err := windows.TerminateProcess(processHandle, 1)
		if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			var exitCode uint32
			if queryError := windows.GetExitCodeProcess(processHandle, &exitCode); queryError == nil && exitCode != stillActiveExitCode {
				err = nil
			} else if state, waitError := windows.WaitForSingleObject(processHandle, 1000); waitError == nil && state == windows.WAIT_OBJECT_0 {
				err = nil
			}
		}
		killError = os.NewSyscallError("TerminateProcess", err)
	}); err != nil {
		return nil, os.ErrProcessDone
	}
	return nil, killError
}

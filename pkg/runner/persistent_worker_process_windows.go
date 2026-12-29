package runner

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// maximumJobExitDelay is the amount of time to wait for the children of a
// worker to disappear after they have been killed.
const maximumJobExitDelay = time.Second

// persistentWorkerProcessGroup is a job object that contains a worker and
// all of the processes it started. Workers are often started through a
// launcher (e.g., the one of java_binary()), which means that the process we
// start is merely the parent of the actual compiler.
type persistentWorkerProcessGroup struct {
	job windows.Handle
	// Processes that were killed by kill(), including the worker.
	killedProcesses []windows.Handle
}

func setJobLimits(job windows.Handle, flags, activeProcessLimit uint32) error {
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
			LimitFlags:         flags,
			ActiveProcessLimit: activeProcessLimit,
		},
	}
	_, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	return os.NewSyscallError("SetInformationJobObject", err)
}

// startPersistentWorkerCommand starts the worker in a job object of its own.
// The worker is created in a suspended state, so that it can't start any
// children before it's part of the job.
func startPersistentWorkerCommand(command *exec.Cmd) (*persistentWorkerProcessGroup, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, os.NewSyscallError("CreateJobObject", err)
	}
	// Also kill the processes if we exit without stopping the worker, as
	// that causes the last handle of the job to be closed.
	if err := setJobLimits(job, windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, 0); err != nil {
		windows.CloseHandle(job)
		return nil, err
	}

	// The attributes may be shared with other commands.
	var sysProcAttr syscall.SysProcAttr
	if command.SysProcAttr != nil {
		sysProcAttr = *command.SysProcAttr
	}
	sysProcAttr.CreationFlags |= windows.CREATE_SUSPENDED
	command.SysProcAttr = &sysProcAttr
	if err := command.Start(); err != nil {
		windows.CloseHandle(job)
		return nil, err
	}
	if err := assignToJobAndResume(job, command.Process); err != nil {
		command.Process.Kill()
		command.Wait()
		windows.CloseHandle(job)
		return nil, err
	}
	return &persistentWorkerProcessGroup{job: job}, nil
}

func assignToJobAndResume(job windows.Handle, process *os.Process) error {
	var assignError error
	if err := process.WithHandle(func(handle uintptr) {
		assignError = os.NewSyscallError("AssignProcessToJobObject", windows.AssignProcessToJobObject(job, windows.Handle(handle)))
	}); err != nil {
		return err
	}
	if assignError != nil {
		return assignError
	}

	// The os package does not provide access to the main thread of the
	// process. As the process is suspended, it is its only thread.
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return os.NewSyscallError("CreateToolhelp32Snapshot", err)
	}
	defer windows.CloseHandle(snapshot)
	entry := windows.ThreadEntry32{Size: uint32(unsafe.Sizeof(windows.ThreadEntry32{}))}
	for err = windows.Thread32First(snapshot, &entry); err == nil; err = windows.Thread32Next(snapshot, &entry) {
		if entry.OwnerProcessID == uint32(process.Pid) {
			thread, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
			if err != nil {
				return os.NewSyscallError("OpenThread", err)
			}
			defer windows.CloseHandle(thread)
			_, err = windows.ResumeThread(thread)
			return os.NewSyscallError("ResumeThread", err)
		}
	}
	return os.NewSyscallError("Thread32Next", err)
}

// kill the worker, including any children that it has started. It may be
// called after the worker has been reaped, as its children may still be
// running.
func (processGroup *persistentWorkerProcessGroup) kill(process *os.Process) error {
	// Prevent the job from gaining more processes, and obtain handles of
	// the ones it has, so that wait() is able to wait for all of them.
	// Ignore errors. If the worker itself can't be killed, this is
	// reported below.
	setJobLimits(processGroup.job, windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE|windows.JOB_OBJECT_LIMIT_ACTIVE_PROCESS, 1)
	for _, processID := range getJobProcessIDs(processGroup.job) {
		if handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, processID); err == nil {
			processGroup.killedProcesses = append(processGroup.killedProcesses, handle)
		}
	}
	windows.TerminateJobObject(processGroup.job, 1)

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
		return os.ErrProcessDone
	}
	return killError
}

// getJobProcessIDs returns the IDs of all processes in a job object.
func getJobProcessIDs(job windows.Handle) []uint32 {
	for maximumCount := 64; ; maximumCount *= 2 {
		// This corresponds to JOBOBJECT_BASIC_PROCESS_ID_LIST, which
		// starts with two 32-bit counts, followed by the process IDs.
		const headerSizeBytes = 8
		idSizeBytes := int(unsafe.Sizeof(uintptr(0)))
		buffer := make([]uintptr, headerSizeBytes/idSizeBytes+maximumCount)
		err := windows.QueryInformationJobObject(job, windows.JobObjectBasicProcessIdList, uintptr(unsafe.Pointer(&buffer[0])), uint32(len(buffer)*idSizeBytes), nil)
		if errors.Is(err, windows.ERROR_MORE_DATA) {
			continue
		}
		if err != nil {
			return nil
		}
		counts := (*[2]uint32)(unsafe.Pointer(&buffer[0]))
		var processIDs []uint32
		for _, processID := range buffer[headerSizeBytes/idSizeBytes:][:counts[1]] {
			processIDs = append(processIDs, uint32(processID))
		}
		return processIDs
	}
}

// wait for children of a worker that has been killed and reaped, so that they
// no longer access its files. This releases the job object, meaning it may
// only be called once.
//
// The number of active processes that is reported by the job object can't be
// used for this, as it drops to zero before the processes have fully exited.
func (processGroup *persistentWorkerProcessGroup) wait(process *os.Process) {
	deadline := time.Now().Add(maximumJobExitDelay)
	for _, handle := range processGroup.killedProcesses {
		windows.WaitForSingleObject(handle, uint32(max(time.Until(deadline), 0).Milliseconds()))
		windows.CloseHandle(handle)
	}
	windows.CloseHandle(processGroup.job)
}

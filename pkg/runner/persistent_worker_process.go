package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
)

// PersistentWorkerProcess spawns and manages a worker process.
type PersistentWorkerProcess struct {
	command       *exec.Cmd
	adapter       PersistentWorkerAdapter
	stdin         *os.File
	stdout        *os.File
	executionLock sync.Mutex
	stopOnce      sync.Once
	stopError     error
	// Processes started by the worker that left its process group, and
	// were killed by stop().
	escapedProcessIDs []int
	waitError         error
	done              chan struct{}
}

// ErrWorkerExitedBeforeRequest is returned by Execute when no part of the
// request was sent to the worker, because it had already exited or closed
// its standard input. It is only returned once the worker has been reaped,
// so that the caller can send the same request to a new worker.
var ErrWorkerExitedBeforeRequest = errors.New("persistent worker exited before the request was sent")

// PersistentWorkerAdapterFactory creates a PersistentWorkerAdapter for a
// worker, given its standard input and output and the maximum size of
// responses.
type PersistentWorkerAdapterFactory func(stdin io.Writer, stdout io.Reader, maximumResponseSizeBytes uint64) PersistentWorkerAdapter

// StartPersistentWorkerProcess starts a long-lived worker using a
// preconfigured command. It takes ownership of the command and its
// stdin/stdout pipes, including waiting for process termination. The
// caller retains ownership of any configured stderr log file.
func StartPersistentWorkerProcess(command *exec.Cmd, adapterFactory PersistentWorkerAdapterFactory, maximumResponseSizeBytes uint64) (*PersistentWorkerProcess, error) {
	if command == nil || command.Process != nil || command.Stdin != nil || command.Stdout != nil {
		return nil, errors.New("persistent worker requires an unstarted command without stdin or stdout")
	}
	stdinReader, stdinWriter, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer stdinReader.Close()
	stdoutReader, stdoutWriter, err := os.Pipe()
	if err != nil {
		stdinWriter.Close()
		return nil, err
	}
	defer stdoutWriter.Close()
	command.Stdin = stdinReader
	command.Stdout = stdoutWriter
	configurePersistentWorkerCommand(command)
	if err := command.Start(); err != nil {
		stdinWriter.Close()
		stdoutReader.Close()
		return nil, err
	}

	process := &PersistentWorkerProcess{
		command: command,
		adapter: adapterFactory(stdinWriter, stdoutReader, maximumResponseSizeBytes),
		stdin:   stdinWriter,
		stdout:  stdoutReader,
		done:    make(chan struct{}),
	}
	go func() {
		process.waitError = command.Wait()
		process.stop()
		waitForPersistentWorkerChildren(command.Process, process.escapedProcessIDs)
		close(process.done)
	}()
	return process, nil
}

// Execute writes an opaque request to the worker and reads its response.
// Concurrent executions are rejected. Cancelling an in-flight exchange
// or encountering a framing or I/O error closes the process; successful
// exchanges leave it available for reuse.
func (process *PersistentWorkerProcess) Execute(ctx context.Context, request []byte) ([]byte, error) {
	if !process.executionLock.TryLock() {
		return nil, errors.New("persistent worker is already executing a request")
	}
	defer process.executionLock.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-process.done:
		if process.waitError != nil {
			return nil, fmt.Errorf("%w: %w", ErrWorkerExitedBeforeRequest, process.waitError)
		}
		return nil, ErrWorkerExitedBeforeRequest
	default:
	}

	cancellationDone := make(chan struct{})
	stopCancellation := context.AfterFunc(ctx, func() {
		process.stop()
		close(cancellationDone)
	})
	var response []byte
	written, err := process.adapter.WriteRequest(request)
	if err == nil {
		response, err = process.adapter.ReadResponse()
	}
	if !stopCancellation() {
		<-cancellationDone
		return nil, errors.Join(ctx.Err(), process.Close())
	}
	if err != nil {
		if closeError := process.Close(); closeError != nil {
			return nil, errors.Join(err, closeError)
		}
		if written == 0 {
			// Now that the worker is known to have stopped, the
			// caller may send the same request to a new one.
			err = errors.Join(ErrWorkerExitedBeforeRequest, err)
		}
		return nil, errors.Join(err, process.Wait())
	}
	return response, nil
}

func (process *PersistentWorkerProcess) stop() {
	process.stopOnce.Do(func() {
		process.stdin.Close()
		process.stdout.Close()
		var err error
		process.escapedProcessIDs, err = killPersistentWorkerProcess(process.command.Process)
		if err != nil && !errors.Is(err, os.ErrProcessDone) {
			process.stopError = err
		}
	})
}

// Close closes the protocol pipes, kills the worker and its children, and
// waits for it to be reaped. It may be called multiple times, including
// concurrently, and does not report the worker's exit status as an error.
func (process *PersistentWorkerProcess) Close() error {
	process.stop()
	if process.stopError != nil {
		return process.stopError
	}
	<-process.done
	return nil
}

// Done returns a channel that is closed after the worker has been
// reaped and its protocol pipes have been closed.
func (process *PersistentWorkerProcess) Done() <-chan struct{} {
	return process.done
}

// Wait waits for the worker to be reaped and returns the command's
// process exit error. It does not initiate process termination.
func (process *PersistentWorkerProcess) Wait() error {
	<-process.done
	return process.waitError
}

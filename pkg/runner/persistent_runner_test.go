package runner_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func newPersistentRunner(t *testing.T, ctx context.Context, commandCreator runner.CommandCreator) (*runner.PersistentRunner, string) {
	t.Helper()
	return newPersistentRunnerWithCleaner(t, ctx, commandCreator, nil)
}

func newPersistentRunnerWithCleaner(t *testing.T, ctx context.Context, commandCreator runner.CommandCreator, idleInvoker *cleaner.IdleInvoker) (*runner.PersistentRunner, string) {
	t.Helper()
	return newPersistentRunnerWithLease(t, ctx, commandCreator, 0, idleInvoker)
}

func newPersistentRunnerWithLease(t *testing.T, ctx context.Context, commandCreator runner.CommandCreator, sessionLeaseDuration time.Duration, idleInvoker *cleaner.IdleInvoker) (*runner.PersistentRunner, string) {
	t.Helper()
	directoryPath := t.TempDir()
	directory, err := filesystem.NewLocalDirectory(path.LocalFormat.NewParser(directoryPath))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, directory.Close()) })
	directoryBuilder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
	require.NoError(t, path.Resolve(path.LocalFormat.NewParser(directoryPath), scopeWalker))
	server := runner.NewPersistentRunner(ctx, directory, directoryBuilder, commandCreator, false, 1024, sessionLeaseDuration, idleInvoker)
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	return server, directoryPath
}

func createPersistentRunnerSession(t *testing.T, server *runner.PersistentRunner, ctx context.Context, mode string, additionalArguments ...string) string {
	t.Helper()
	response, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
		Arguments:         append([]string{fakeWorkerExecutable(t), "--mode=" + mode}, additionalArguments...),
		ProcessStderrPath: uuid.NewString() + ".stderr",
	})
	require.NoError(t, err)
	_, err = uuid.Parse(response.SessionId)
	require.NoError(t, err)
	return response.SessionId
}

func TestPersistentRunnerReadinessAndInvalidRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
	_, err := server.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{Path: "."})
	require.NoError(t, err)
	_, err = server.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{Path: "missing"})
	require.Error(t, err)
	for _, request := range []*runner_pb.CreateSessionRequest{
		{},
		{Arguments: []string{fakeWorkerExecutable(t)}, ProcessStderrPath: "missing/stderr"},
		{Arguments: []string{"./missing"}, ProcessStderrPath: "stderr"},
	} {
		response, err := server.CreateSession(ctx, request)
		require.Error(t, err)
		require.Len(t, status.Convert(err).Details(), 1)
		require.IsType(t, &runner_pb.CreateSessionFailure{}, status.Convert(err).Details()[0])
		require.Nil(t, response)
	}
	for _, sessionID := range []string{"", "unknown"} {
		response, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
		require.Error(t, err)
		require.Nil(t, response)
	}
	_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{})
	require.Error(t, err)
	_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: "unknown"})
	require.NoError(t, err)
}

func TestPersistentRunnerReuse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
	createContext, cancelCreate := context.WithCancel(ctx)
	sessionID := createPersistentRunnerSession(t, server, createContext, "echo")
	cancelCreate()
	var workerID uuid.UUID
	for requestIndex := range 3 {
		actionContext, cancelAction := context.WithCancel(ctx)
		response, err := server.ExecuteInPersistentWorker(actionContext, &runner_pb.ExecuteInPersistentWorkerRequest{
			SessionId: sessionID, SerializedWorkRequest: []byte{0xff, 0x00, 0x80},
		})
		cancelAction()
		require.NoError(t, err)
		parts := strings.SplitN(string(response.SerializedWorkResponse), ":", 3)
		require.Len(t, parts, 3)
		currentWorkerID, err := uuid.Parse(parts[0])
		require.NoError(t, err)
		if requestIndex == 0 {
			workerID = currentWorkerID
		}
		require.Equal(t, workerID, currentWorkerID)
		require.Equal(t, []byte{0xff, 0x00, 0x80}, []byte(parts[2]))
	}
	for range 2 {
		_, err := server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: sessionID})
		require.NoError(t, err)
	}
	_, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
	require.Error(t, err)
}

func TestPersistentRunnerFailedSession(t *testing.T) {
	for _, mode := range []string{"exit", "truncated", "invalid-length", "oversized"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
			sessionID := createPersistentRunnerSession(t, server, ctx, mode)
			for range 2 {
				response, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
				require.Error(t, err)
				require.Nil(t, response)
			}
			_, err := server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: sessionID})
			require.NoError(t, err)
		})
	}
}

func TestPersistentRunnerExitDiagnostics(t *testing.T) {
	logFile, err := os.CreateTemp(t.TempDir(), "runner-log")
	require.NoError(t, err)
	previousOutput := log.Writer()
	log.SetOutput(logFile)
	t.Cleanup(func() {
		log.SetOutput(previousOutput)
		require.NoError(t, logFile.Close())
	})
	for _, mode := range []string{"exit", "exit-startup"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
			created, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
				Arguments: []string{fakeWorkerExecutable(t), "--mode=" + mode}, ProcessStderrPath: "stderr",
			})
			if err != nil {
				require.Len(t, status.Convert(err).Details(), 1)
				require.IsType(t, &runner_pb.CreateSessionFailure{}, status.Convert(err).Details()[0])
			} else {
				_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: created.SessionId})
				require.Error(t, err)
				if mode == "exit" {
					require.ErrorContains(t, err, strings.Repeat("x", 8192-len(mode)-1)+mode+"\n")
					require.NotContains(t, err.Error(), "discarded prefix")
				}
			}
			require.Eventually(t, func() bool {
				contents, err := os.ReadFile(logFile.Name())
				require.NoError(t, err)
				return strings.Contains(string(contents), fmt.Sprintf("stderr_tail=%q", strings.Repeat("x", 8192-len(mode)-1)+mode+"\n"))
			}, 5*time.Second, time.Millisecond)
			require.NoError(t, server.Close())
			contents, err := os.ReadFile(logFile.Name())
			require.NoError(t, err)
			require.Contains(t, string(contents), `exit_status="exit status 23"`)
			require.NotContains(t, string(contents), "discarded prefix")
		})
	}
}

func TestPersistentRunnerStderrOfRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
	sessionID := createPersistentRunnerSession(t, server, ctx, "stderr")
	_, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
	require.NoError(t, err)

	// Errors should only contain output of the request that failed. The
	// output should be converted to valid UTF-8, as gRPC requires it.
	_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{
		SessionId: sessionID, SerializedWorkRequest: []byte("exit"),
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "\nStandard error of persistent worker:\nOutput of request 2 \uFFFD\n")
	require.NotContains(t, err.Error(), "Output of request 1")
}

func TestPersistentRunnerConcurrentSessions(t *testing.T) {
	for _, finish := range []string{"CloseSession", "CancelAction", "Shutdown"} {
		t.Run(finish, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			server, directoryPath := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
			waiting, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
				Arguments: []string{fakeWorkerExecutable(t), "--mode=wait"}, ProcessStderrPath: "waiting.stderr",
			})
			require.NoError(t, err)
			otherSessionID := createPersistentRunnerSession(t, server, ctx, "echo")
			actionContext, cancelAction := context.WithCancel(ctx)
			defer cancelAction()
			executionDone := make(chan error, 1)
			go func() {
				_, err := server.ExecuteInPersistentWorker(actionContext, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: waiting.SessionId})
				executionDone <- err
			}()
			require.Eventually(t, func() bool {
				info, err := os.Stat(filepath.Join(directoryPath, "waiting.stderr"))
				return err == nil && info.Size() > 0
			}, 5*time.Second, time.Millisecond)
			_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: waiting.SessionId})
			require.Error(t, err)
			_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: otherSessionID})
			require.NoError(t, err)
			switch finish {
			case "CloseSession":
				closeResults := make(chan error, 2)
				for range 2 {
					go func() {
						_, err := server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: waiting.SessionId})
						closeResults <- err
					}()
				}
				for range 2 {
					require.NoError(t, <-closeResults)
				}
			case "CancelAction":
				cancelAction()
			case "Shutdown":
				require.NoError(t, server.Close())
			}
			select {
			case err := <-executionDone:
				require.Error(t, err)
			case <-ctx.Done():
				t.Fatal("Execution did not finish")
			}
			_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: waiting.SessionId})
			require.Error(t, err)
		})
	}
}

func TestPersistentRunnerShutdownDuringCreation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := make(chan struct{})
	server, _ := newPersistentRunner(t, ctx, func(ctx context.Context, arguments []string, inputRoot *path.Builder, workingDirectory path.Parser, pathVariable string) (*exec.Cmd, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	creationDone := make(chan error, 1)
	go func() {
		_, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}})
		creationDone <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Creation did not start")
	}
	var shutdowns sync.WaitGroup
	for range 2 {
		shutdowns.Go(func() { server.Close() })
	}
	shutdowns.Wait()
	require.Error(t, <-creationDone)
	_, err := server.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{})
	require.Error(t, err)
	_, err = server.CreateSession(ctx, &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}})
	require.Error(t, err)
}

func TestPersistentRunnerCallerProvidedSessionID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
	create := func() (*runner_pb.CreateSessionResponse, error) {
		return server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
			Arguments:         []string{fakeWorkerExecutable(t), "--mode=echo"},
			ProcessStderrPath: uuid.NewString() + ".stderr",
			SessionId:         "session",
		})
	}
	created, err := create()
	require.NoError(t, err)
	require.Equal(t, "session", created.SessionId)

	// Reusing the ID must not be reported as a confirmed failure, as that
	// would cause the caller to forget about the existing session.
	_, err = create()
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	require.Empty(t, status.Convert(err).Details())

	response, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: "session"})
	require.NoError(t, err)
	require.NotNil(t, response)
	_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: "session"})
	require.NoError(t, err)
}

func TestPersistentRunnerCloseSessionDuringCreation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started, cancelled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server, _ := newPersistentRunner(t, ctx, func(ctx context.Context, arguments []string, inputRoot *path.Builder, workingDirectory path.Parser, pathVariable string) (*exec.Cmd, error) {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-finish
		return nil, ctx.Err()
	})
	creationDone := make(chan error, 1)
	go func() {
		_, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}, SessionId: "session"})
		creationDone <- err
	}()
	<-started

	// Closing the session must cancel creation, but not return until
	// creation has finished.
	closeContext, cancelClose := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelClose()
	_, err := server.CloseSession(closeContext, &runner_pb.SessionRequest{SessionId: "session"})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	<-cancelled
	close(finish)
	_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: "session"})
	require.NoError(t, err)
	require.Error(t, <-creationDone)
}

func TestPersistentRunnerCloseSessionBeforeCreation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, _ := newPersistentRunner(t, ctx, func(ctx context.Context, arguments []string, inputRoot *path.Builder, workingDirectory path.Parser, pathVariable string) (*exec.Cmd, error) {
		t.Error("No compiler should be started")
		return nil, ctx.Err()
	})
	_, err := server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: "session"})
	require.NoError(t, err)
	_, err = server.CreateSession(ctx, &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}, SessionId: "session"})
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Len(t, status.Convert(err).Details(), 1)
}

func TestPersistentRunnerCleanerLifetime(test *testing.T) {
	for _, finish := range []string{"CloseSession", "Exit", "Shutdown"} {
		test.Run(finish, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var cleanings atomic.Int32
			idleInvoker := cleaner.NewIdleInvoker(func(ctx context.Context) error {
				require.NoError(test, ctx.Err())
				cleanings.Add(1)
				return nil
			})
			server, _ := newPersistentRunnerWithCleaner(test, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}), idleInvoker)
			first := createPersistentRunnerSession(test, server, ctx, "echo")
			mode := "echo"
			if finish == "Exit" {
				mode = "exit"
			}
			second := createPersistentRunnerSession(test, server, ctx, mode)
			base := mock.NewMockRunnerServer(gomock.NewController(test))
			ordinary := runner.NewCleanRunner(base, idleInvoker)
			base.EXPECT().Run(ctx, gomock.Any()).Return(&runner_pb.RunResponse{}, nil)
			_, err := ordinary.Run(ctx, &runner_pb.RunRequest{})
			require.NoError(test, err)
			base.EXPECT().CheckReadiness(ctx, gomock.Any()).Return(&emptypb.Empty{}, nil)
			_, err = ordinary.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{})
			require.NoError(test, err)
			_, err = server.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{Path: "."})
			require.NoError(test, err)
			require.Equal(test, int32(1), cleanings.Load())
			_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: first})
			require.NoError(test, err)
			require.Equal(test, int32(1), cleanings.Load())
			switch finish {
			case "CloseSession":
				_, err = server.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: second})
				require.NoError(test, err)
			case "Exit":
				_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: second})
				require.Error(test, err)
				require.Eventually(test, func() bool { return cleanings.Load() == 2 }, time.Second, time.Millisecond)
			case "Shutdown":
				require.NoError(test, server.Close())
			}
			require.Equal(test, int32(2), cleanings.Load())
		})
	}
}

func TestPersistentRunnerCleanerCanceledCreation(test *testing.T) {
	var cleanings atomic.Int32
	idleInvoker := cleaner.NewIdleInvoker(func(ctx context.Context) error {
		require.NoError(test, ctx.Err())
		cleanings.Add(1)
		return nil
	})
	started := make(chan struct{})
	server, _ := newPersistentRunnerWithCleaner(test, context.Background(), func(ctx context.Context, arguments []string, inputRoot *path.Builder, workingDirectory path.Parser, pathVariable string) (*exec.Cmd, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}, idleInvoker)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}})
		finished <- err
	}()
	<-started
	cancel()
	require.Error(test, <-finished)
	require.Equal(test, int32(2), cleanings.Load())
}

func TestPersistentRunnerCleanerAcquireFailure(test *testing.T) {
	idleInvoker := cleaner.NewIdleInvoker(func(ctx context.Context) error {
		return status.Error(codes.Unavailable, "Cleaning failed")
	})
	server, _ := newPersistentRunnerWithCleaner(test, context.Background(), runner.NewPlainCommandCreator(&syscall.SysProcAttr{}), idleInvoker)
	_, err := server.CreateSession(context.Background(), &runner_pb.CreateSessionRequest{Arguments: []string{"compiler"}})
	require.Error(test, err)
	_, err = server.CheckReadiness(context.Background(), &runner_pb.CheckReadinessRequest{})
	require.Error(test, err)
}

func TestPersistentRunnerExitedWhileIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var command *exec.Cmd
	plainCommandCreator := runner.NewPlainCommandCreator(&syscall.SysProcAttr{})
	server, _ := newPersistentRunner(t, ctx, func(ctx context.Context, arguments []string, inputRoot *path.Builder, workingDirectory path.Parser, pathVariable string) (*exec.Cmd, error) {
		var err error
		command, err = plainCommandCreator(ctx, arguments, inputRoot, workingDirectory, pathVariable)
		return command, err
	})
	sessionID := createPersistentRunnerSession(t, server, ctx, "echo")
	_, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
	require.NoError(t, err)
	_, err = server.RenewSession(ctx, &runner_pb.SessionRequest{SessionId: sessionID})
	require.NoError(t, err)

	// Once the runner notices that the process is gone, callers must be
	// able to tell that requests were not sent to it.
	require.NoError(t, command.Process.Kill())
	require.Eventually(t, func() bool {
		_, err := server.RenewSession(ctx, &runner_pb.SessionRequest{SessionId: sessionID})
		return status.Code(err) == codes.NotFound
	}, 5*time.Second, time.Millisecond)
	_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
	require.Equal(t, codes.NotFound, status.Code(err))
}

// TestPersistentRunnerExitedBeforeSend exercises the NOT_FOUND contract for
// the race window that TestPersistentRunnerExitedWhileIdle deliberately
// skips: the worker has already exited (or closed its stdin) at the OS
// level, but has not yet been reaped, so Done()-based pre-checks still pass.
// A "close-stdin" worker keeps the process alive (Done() stays open) while
// making every write to its stdin fail with zero bytes (EPIPE). Per the
// persistent_runner.proto contract, the must-not-have-been-sent case is
// reported as NOT_FOUND so bb_worker recreates the session and resends.
func TestPersistentRunnerExitedBeforeSend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server, directoryPath := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
	stderrPath := "close-stdin.stderr"
	created, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
		Arguments:         []string{fakeWorkerExecutable(t), "--mode=close-stdin"},
		ProcessStderrPath: stderrPath,
	})
	require.NoError(t, err)
	sessionID := created.SessionId

	// Wait for the worker to have closed its stdin before dispatching,
	// so the request provably reaches nothing: the process is still alive
	// (Done() open), but the first write fails with zero bytes.
	require.Eventually(t, func() bool {
		info, err := os.Stat(filepath.Join(directoryPath, stderrPath))
		return err == nil && info.Size() > 0
	}, 5*time.Second, time.Millisecond)

	// The bug mapped this to UNAVAILABLE ("Persistent worker exchange
	// failed"); the contract requires NOT_FOUND.
	_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{
		SessionId: sessionID, SerializedWorkRequest: []byte{0xff, 0x00, 0x80},
	})
	require.Equal(t, codes.NotFound, status.Code(err))

	// The session is torn down; subsequent dispatches keep reporting
	// NOT_FOUND rather than a transient status.
	require.Eventually(t, func() bool {
		_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID})
		return status.Code(err) == codes.NotFound
	}, 5*time.Second, time.Millisecond)
}

func TestPersistentRunnerLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Long enough that a busy machine doesn't let the lease expire between
	// two renewals.
	const leaseDuration = 2 * time.Second
	server, _ := newPersistentRunnerWithLease(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}), leaseDuration, nil)
	create := func(name, mode string) string {
		created, err := server.CreateSession(ctx, &runner_pb.CreateSessionRequest{
			Arguments: []string{fakeWorkerExecutable(t), "--mode=" + mode}, ProcessStderrPath: name + ".stderr",
		})
		require.NoError(t, err)
		require.Equal(t, leaseDuration, created.LeaseDuration.AsDuration())
		return created.SessionId
	}
	abandoned := create("abandoned", "echo")
	renewed := create("renewed", "echo")
	busy := create("busy", "wait")
	busyContext, cancelBusy := context.WithCancel(ctx)
	busyDone := make(chan error, 1)
	go func() {
		_, err := server.ExecuteInPersistentWorker(busyContext, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: busy})
		busyDone <- err
	}()

	// Only the session that is neither used nor renewed should disappear.
	for start := time.Now(); time.Since(start) < 2*leaseDuration; time.Sleep(leaseDuration / 10) {
		_, err := server.RenewSession(ctx, &runner_pb.SessionRequest{SessionId: renewed})
		require.NoError(t, err)
	}
	_, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: abandoned})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: renewed})
	require.NoError(t, err)
	select {
	case err := <-busyDone:
		t.Fatalf("Busy session was closed: %v", err)
	default:
	}
	cancelBusy()
	require.Error(t, <-busyDone)

	// Once no longer renewed, the other one should disappear as well.
	require.Eventually(t, func() bool {
		_, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: abandoned})
		return status.Code(err) == codes.NotFound
	}, 5*time.Second, 100*time.Millisecond)
	time.Sleep(2 * leaseDuration)
	_, err = server.RenewSession(ctx, &runner_pb.SessionRequest{SessionId: renewed})
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = server.RenewSession(ctx, &runner_pb.SessionRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPersistentRunnerResourceUsage(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Resource usage of persistent workers is only measured on Linux")
	}
	for name, arguments := range map[string][]string{
		"Direct": nil,
		// Launchers of tools may keep running while the actual tool
		// runs as a child. Its resource usage should be reported.
		"Wrapped": {"--wrap"},
		// Children that leave the process group (e.g., by calling
		// setsid()) should still have their resource usage reported.
		"WrappedEscaped": {"--wrap", "--escape"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
			sessionID := createPersistentRunnerSession(t, server, ctx, "burn-cpu", arguments...)
			getUsage := func(milliseconds string) *resourceusage.POSIXResourceUsage {
				response, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{
					SessionId: sessionID, SerializedWorkRequest: []byte(milliseconds),
				})
				require.NoError(t, err)
				require.Len(t, response.ResourceUsage, 1)
				var usage resourceusage.POSIXResourceUsage
				require.NoError(t, response.ResourceUsage[0].UnmarshalTo(&usage))
				return &usage
			}

			// Usage must only cover the request itself, not earlier ones.
			getUsage("0")
			expensive := getUsage("500")
			require.GreaterOrEqual(t, expensive.UserTime.AsDuration()+expensive.SystemTime.AsDuration(), 400*time.Millisecond)
			require.Positive(t, expensive.MaximumResidentSetSize)
			cheap := getUsage("0")
			require.Less(t, cheap.UserTime.AsDuration()+cheap.SystemTime.AsDuration(), 200*time.Millisecond)
		})
	}
}

func TestPersistentRunnerMemorySize(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Memory usage of persistent workers is only measured on Linux")
	}
	for name, arguments := range map[string][]string{
		"Direct":  nil,
		"Wrapped": {"--wrap"},
		// Children that leave the process group (e.g., by calling
		// setsid()) should still have their memory usage reported.
		"WrappedEscaped": {"--wrap", "--escape"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			server, _ := newPersistentRunner(t, ctx, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}))
			sessionID := createPersistentRunnerSession(t, server, ctx, "allocate", arguments...)

			// Memory that is in use after the request should be
			// reported, not the peak of the current or earlier ones.
			for _, mebibytes := range []uint64{128, 0, 64} {
				response, err := server.ExecuteInPersistentWorker(ctx, &runner_pb.ExecuteInPersistentWorkerRequest{
					SessionId: sessionID, SerializedWorkRequest: []byte(strconv.FormatUint(mebibytes, 10)),
				})
				require.NoError(t, err)
				require.GreaterOrEqual(t, response.UnreclaimableMemorySizeBytes, mebibytes<<20)
				require.Less(t, response.UnreclaimableMemorySizeBytes, (mebibytes+32)<<20)
			}
		})
	}
}

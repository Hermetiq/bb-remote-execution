package builder_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	worker_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/worker"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (fixture *persistentExecutorTestFixture) expectCreateSession(sessionID string) *gomock.Call {
	return fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).
		Return(&runner_pb.CreateSessionResponse{SessionId: sessionID}, nil)
}

func (fixture *persistentExecutorTestFixture) expectExecute(sessionID string) *gomock.Call {
	return fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, request *runner_pb.ExecuteInPersistentWorkerRequest, options ...grpc.CallOption) (*runner_pb.ExecuteInPersistentWorkerResponse, error) {
			require.Equal(fixture.test, sessionID, request.SessionId)
			return persistentExecutorTestResponse(fixture.test, &worker_pb.WorkResponse{}), nil
		})
}

func (fixture *persistentExecutorTestFixture) expectCloseSession(sessionID string) *gomock.Call {
	return fixture.runner.EXPECT().CloseSession(gomock.Any(), testutil.EqProto(fixture.test, &runner_pb.SessionRequest{SessionId: sessionID})).
		Return(&emptypb.Empty{}, nil)
}

func TestPersistentWorkerSessionPoolSharedBetweenSlots(test *testing.T) {
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 2)
	slots := []*builder.PersistentBuildExecutor{fixture.executor, fixture.newExecutor()}

	// Alternating between tools on every slot must not restart processes.
	fixture.expectCreateSession("javac")
	fixture.expectCreateSession("kotlinc")
	for actionIndex := range 8 {
		tool := []string{"javac", "kotlinc"}[actionIndex%2]
		fixture.expectExecute(tool)
		response, _ := fixture.executeOn(context.Background(), slots[actionIndex/2%2], fixture.request(tool, "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
	}

	// Processes must remain available until the last slot is closed.
	require.NoError(test, slots[0].Close(context.Background()))
	fixture.expectExecute("javac")
	response, _ := fixture.executeOn(context.Background(), slots[1], fixture.request("javac", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))
	fixture.expectCloseSession("javac")
	fixture.expectCloseSession("kotlinc")
	require.NoError(test, slots[1].Close(context.Background()))
	children, err := os.ReadDir(fixture.nativePath)
	require.NoError(test, err)
	require.Empty(test, children)
}

func TestPersistentWorkerSessionPoolEviction(test *testing.T) {
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 2)
	execute := func(tool string) {
		fixture.expectExecute(tool)
		response, _ := fixture.execute(context.Background(), fixture.request(tool, "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
	}
	fixture.expectCreateSession("first")
	execute("first")
	fixture.expectCreateSession("second")
	execute("second")
	execute("first")

	// The pool is full. The least recently used process should be stopped
	// before starting another one.
	gomock.InOrder(fixture.expectCloseSession("second"), fixture.expectCreateSession("third"))
	execute("third")
	execute("first")
	fixture.expectCloseSession("first")
	fixture.expectCloseSession("third")
	require.NoError(test, fixture.executor.Close(context.Background()))
}

func TestPersistentWorkerSessionPoolUnusableSession(test *testing.T) {
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 2)

	// If it's unknown whether a process was started, its workspace needs
	// to be kept until it can be stopped. This should not prevent the
	// other session from being used.
	fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Connection lost"))
	fixture.runner.EXPECT().CloseSession(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Connection lost")).Times(2)
	response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.Error(test, status.ErrorProto(response.Status))
	require.DirExists(test, filepath.Join(fixture.nativePath, "1"))

	fixture.ordinary.EXPECT().CheckReadiness(gomock.Any()).Return(nil)
	fixture.runner.EXPECT().CheckReadiness(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil)
	require.NoError(test, fixture.executor.CheckReadiness(context.Background()))
	fixture.expectCreateSession("second")
	fixture.expectExecute("second")
	response, _ = fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))

	// Without any usable session, the slot must not be ready.
	fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Connection lost"))
	fixture.runner.EXPECT().CloseSession(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Connection lost")).Times(3)
	response, _ = fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.Error(test, status.ErrorProto(response.Status))
	require.Error(test, fixture.executor.CheckReadiness(context.Background()))
}

func TestPersistentWorkerSessionPoolExitedWhileIdle(test *testing.T) {
	fixture := newPersistentExecutorTestFixture(test)
	create := func(sessionID string) {
		fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *runner_pb.CreateSessionRequest, options ...grpc.CallOption) (*runner_pb.CreateSessionResponse, error) {
			// The runner creates the log file exclusively. Temporary
			// files of the previous process should be gone.
			log, err := os.OpenFile(filepath.Join(fixture.nativePath, request.ProcessStderrPath), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
			require.NoError(test, err)
			require.NoError(test, log.Close())
			temporaryFile, err := os.OpenFile(filepath.Join(fixture.nativePath, request.TemporaryDirectory, "file"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
			require.NoError(test, err)
			require.NoError(test, temporaryFile.Close())
			return &runner_pb.CreateSessionResponse{SessionId: sessionID}, nil
		})
	}
	create("first")
	fixture.expectExecute("first")
	response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))

	// If the process exited while idle, the action should succeed on a new
	// process without the client noticing.
	gone := fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.NotFound, "Session exited"))
	create("second")
	fixture.expectExecute("second").After(gone)
	response, _ = fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))

	// The request should only be sent again once.
	gone = fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.NotFound, "Session exited")).Times(2)
	create("third")
	fixture.expectCloseSession("third").After(gone)
	response, _ = fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.Equal(test, codes.NotFound, status.Code(status.ErrorProto(response.Status)))
	require.NoError(test, fixture.executor.Close(context.Background()))
}

func TestPersistentWorkerSessionPoolFlush(test *testing.T) {
	fixture := newPersistentExecutorTestFixture(test)
	fixture.expectCreateSession("session")
	flushes := 0
	fixture.flush = func(ctx context.Context) error {
		flushes++
		return nil
	}
	fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).
		Return(persistentExecutorTestResponse(test, &worker_pb.WorkResponse{Output: "warning"}), nil).Times(2)
	response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))
	require.NotNil(test, response.Result.StderrDigest)
	require.Equal(test, 1, flushes)

	// Responses must not refer to outputs that could not be stored. This
	// is not a reason to stop the compiler.
	fixture.flush = func(ctx context.Context) error { return status.Error(codes.Unavailable, "Storage offline") }
	response, _ = fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.Equal(test, codes.Unavailable, status.Code(status.ErrorProto(response.Status)))
	require.Nil(test, response.Result.StderrDigest)
	fixture.expectCloseSession("session")
	require.NoError(test, fixture.executor.Close(context.Background()))
}

func TestPersistentWorkerSessionPoolRenewLeases(test *testing.T) {
	ctx := context.Background()
	fixture := newPersistentExecutorTestFixture(test)
	mockClock := mock.NewMockClock(gomock.NewController(test))
	now := time.Unix(1000, 0)
	mockClock.EXPECT().Now().DoAndReturn(func() time.Time { return now }).AnyTimes()
	require.NoError(test, fixture.executor.Close(ctx))
	fixture.sessionPool = builder.NewPersistentWorkerSessionPool(ctx, fixture.runner, mockClock, time.Second, 0, []builder.PersistentWorkerSessionResources{{
		BuildDirectoryCreator: fixture.creator,
		ReadInfo:              fixture.storage.readInfo,
		BlobUploader:          fixture.storage.uploader,
		Flush:                 fixture.flush,
		FilePool:              pool.EmptyFilePool,
		Clock:                 clock.SystemClock,
	}})
	fixture.executor = fixture.newExecutor()
	fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).
		Return(&runner_pb.CreateSessionResponse{SessionId: "session", LeaseDuration: durationpb.New(time.Minute)}, nil)
	fixture.expectExecute("session")
	response, _ := fixture.execute(ctx, fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))

	// Leases should be renewed after a third of their duration.
	require.NoError(test, fixture.sessionPool.RenewLeases(ctx))
	expectRenew := func(err error) {
		fixture.runner.EXPECT().RenewSession(gomock.Any(), testutil.EqProto(test, &runner_pb.SessionRequest{SessionId: "session"})).Return(&emptypb.Empty{}, err)
	}
	now = now.Add(20 * time.Second)
	expectRenew(nil)
	require.NoError(test, fixture.sessionPool.RenewLeases(ctx))
	require.NoError(test, fixture.sessionPool.RenewLeases(ctx))

	// Failures should be retried, unless the session is gone.
	now = now.Add(20 * time.Second)
	expectRenew(status.Error(codes.Unavailable, "Connection lost"))
	require.Error(test, fixture.sessionPool.RenewLeases(ctx))
	expectRenew(status.Error(codes.NotFound, "Session exited"))
	require.NoError(test, fixture.sessionPool.RenewLeases(ctx))
	now = now.Add(time.Hour)
	require.NoError(test, fixture.sessionPool.RenewLeases(ctx))
	fixture.expectCloseSession("session")
	require.NoError(test, fixture.executor.Close(ctx))
}

func TestPersistentWorkerSessionPoolRemovalFailure(test *testing.T) {
	// If the files of a compiler that has stopped can't be removed, this
	// must be reported, but not prevent the session from being used again.
	// Session directories have unique names, meaning that any files that
	// are left behind don't affect subsequent sessions.
	for _, failure := range []string{"Removal", "Cleaner"} {
		test.Run(failure, func(test *testing.T) {
			ctrl := gomock.NewController(test)
			fixture := newPersistentExecutorTestFixture(test)
			rootDirectory, _ := fixture.storage.newNativeRoot()
			removalError := status.Error(codes.Internal, "Disk on fire")
			cleaning := false
			idleInvoker := cleaner.NewIdleInvoker(func(context.Context) error {
				cleaning = !cleaning
				if failure == "Cleaner" && !cleaning {
					return removalError
				}
				return nil
			})
			var nextID atomic.Uint64
			var baseDirectory builder.BuildDirectory = rootDirectory
			if failure == "Removal" {
				baseDirectory = &unremovableBuildDirectory{BuildDirectory: rootDirectory, err: removalError}
			}
			creator := builder.NewSharedBuildDirectoryCreator(
				builder.NewCleanBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(baseDirectory), idleInvoker),
				&nextID, false,
			)

			runner := mock.NewMockPersistentRunnerClient(ctrl)
			sessionPool := builder.NewPersistentWorkerSessionPool(context.Background(), runner, clock.SystemClock, time.Second, 0, []builder.PersistentWorkerSessionResources{{
				BuildDirectoryCreator: creator,
				ReadInfo:              fixture.storage.readInfo,
				BlobUploader:          fixture.storage.uploader,
				Flush:                 func(ctx context.Context) error { return nil },
				FilePool:              pool.EmptyFilePool,
				Clock:                 clock.SystemClock,
			}})
			executor := builder.NewPersistentBuildExecutor(
				fixture.ordinary, fixture.commandReader, fixture.storage.fetcher,
				creator, sessionPool, time.Second, nil, nil, false, 1000,
			)

			// Compiler crashes cause the session to be retired.
			runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&runner_pb.CreateSessionResponse{SessionId: "first"}, nil)
			runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Compiler crashed"))
			runner.EXPECT().CloseSession(gomock.Any(), &runner_pb.SessionRequest{SessionId: "first"}).Return(&emptypb.Empty{}, nil)
			response, _ := fixture.executeOn(context.Background(), executor, fixture.request("tool", "source", nil))
			require.ErrorContains(test, status.ErrorProto(response.Status), "Compiler crashed")

			runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&runner_pb.CreateSessionResponse{SessionId: "second"}, nil)
			runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(persistentExecutorTestResponse(test, &worker_pb.WorkResponse{}), nil)
			response, _ = fixture.executeOn(context.Background(), executor, fixture.request("tool", "source", nil))
			require.NoError(test, status.ErrorProto(response.Status))

			runner.EXPECT().CloseSession(gomock.Any(), &runner_pb.SessionRequest{SessionId: "second"}).Return(&emptypb.Empty{}, nil)
			require.ErrorContains(test, executor.Close(context.Background()), "Disk on fire")
			require.NoError(test, executor.Close(context.Background()))
		})
	}
}

type unremovableBuildDirectory struct {
	builder.BuildDirectory
	err error
}

func (d *unremovableBuildDirectory) RemoveAll(name path.Component) error {
	return d.err
}

func (fixture *persistentExecutorTestFixture) expectExecuteWithMemorySize(sessionID string, memorySizeBytes uint64) *gomock.Call {
	return fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, request *runner_pb.ExecuteInPersistentWorkerRequest, options ...grpc.CallOption) (*runner_pb.ExecuteInPersistentWorkerResponse, error) {
			require.Equal(fixture.test, sessionID, request.SessionId)
			response := persistentExecutorTestResponse(fixture.test, &worker_pb.WorkResponse{})
			response.UnreclaimableMemorySizeBytes = memorySizeBytes
			return response, nil
		})
}

// The sizes in this test are relative to
// persistentExecutorTestMaximumMemorySizeBytes, which is 1000.
func TestPersistentWorkerSessionPoolMemoryLimit(test *testing.T) {
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 4)
	before := gatherPersistentWorkerMetrics(test)
	execute := func(tool string, memorySizeBytes uint64) {
		fixture.expectExecuteWithMemorySize(tool, memorySizeBytes)
		response, _ := fixture.execute(context.Background(), fixture.request(tool, "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
	}
	for _, tool := range []string{"first", "second", "third"} {
		fixture.expectCreateSession(tool)
		execute(tool, 300)
	}

	// As the limit is reached by the second process, the first one should be
	// stopped, even though there are fewer processes than permitted.
	fixture.expectCloseSession("first")
	execute("second", 500)
	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"actions_total:Started": 3, "actions_total:Reused": 1,
		"processes:Idle": 2, "memory_size_bytes": 800,
		"processes_stopped_total:MemoryLimit": 1,
	})

	// Multiple processes may need to be stopped. If one can't be stopped,
	// this should not affect the action, nor prevent others from being
	// stopped.
	fixture.runner.EXPECT().CloseSession(gomock.Any(), testutil.EqProto(test, &runner_pb.SessionRequest{SessionId: "third"})).
		Return(nil, status.Error(codes.Unavailable, "Connection lost"))
	fixture.expectCloseSession("second")
	fixture.expectCreateSession("fourth")
	execute("fourth", 600)
	execute("fourth", 600)

	// A process that exceeds the limit by itself can't be retained.
	fixture.expectCloseSession("third")
	fixture.expectCloseSession("fourth")
	execute("fourth", 1001)
	require.NoError(test, fixture.executor.Close(context.Background()))
	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"actions_total:Started": 4, "actions_total:Reused": 3,
		"processes_stopped_total:MemoryLimit": 4,
	})
}

func TestPersistentWorkerSessionPoolMemoryLimitConcurrent(test *testing.T) {
	// If another slot completes an action while a process is being stopped,
	// it must not stop a second one if stopping the first one suffices.
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 4)
	otherSlot := fixture.newExecutor()
	executeOn := func(executor *builder.PersistentBuildExecutor, tool string, memorySizeBytes uint64) {
		fixture.expectExecuteWithMemorySize(tool, memorySizeBytes)
		response, _ := fixture.executeOn(context.Background(), executor, fixture.request(tool, "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
	}
	for _, tool := range []string{"first", "second", "third"} {
		fixture.expectCreateSession(tool)
		executeOn(fixture.executor, tool, 300)
	}

	fixture.runner.EXPECT().CloseSession(gomock.Any(), testutil.EqProto(test, &runner_pb.SessionRequest{SessionId: "first"})).
		DoAndReturn(func(ctx context.Context, request *runner_pb.SessionRequest, options ...grpc.CallOption) (*emptypb.Empty, error) {
			executeOn(otherSlot, "second", 300)
			return &emptypb.Empty{}, nil
		})
	executeOn(fixture.executor, "third", 500)

	fixture.expectCloseSession("second")
	fixture.expectCloseSession("third")
	require.NoError(test, fixture.executor.Close(context.Background()))
	require.NoError(test, otherSlot.Close(context.Background()))
}

func TestPersistentWorkerSessionPoolFileQuota(test *testing.T) {
	fixture := newPersistentExecutorTestFixture(test)
	before := gatherPersistentWorkerMetrics(test)
	execute := func() {
		response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
	}

	// Files that are left behind by the process should be tolerated, unless
	// they occupy more than half of the quota.
	fixture.expectCreateSession("first")
	fixture.filePoolUtilization = 0.5
	fixture.expectExecute("first")
	execute()
	fixture.filePoolUtilization = 0.6
	fixture.expectExecute("first")
	fixture.expectCloseSession("first")
	execute()

	// If the process can't be stopped, this should not affect the results of
	// the action. Another attempt should be made before using the session.
	fixture.expectCreateSession("second")
	fixture.expectExecute("second")
	failure := fixture.runner.EXPECT().CloseSession(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Connection lost"))
	execute()
	fixture.filePoolUtilization = 0
	fixture.expectCloseSession("second").After(failure)
	fixture.expectCreateSession("third")
	fixture.expectExecute("third")
	execute()
	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"actions_total:Started": 3, "actions_total:Reused": 1,
		"processes:Idle":                    1,
		"processes_stopped_total:FileQuota": 1,
		"processes_stopped_total:Failed":    1,
	})
	fixture.expectCloseSession("third")
	require.NoError(test, fixture.executor.Close(context.Background()))
}

func TestPersistentWorkerSessionPoolCleaning(test *testing.T) {
	fixture := newPersistentExecutorTestFixture(test)
	var inputRootPath, temporaryPath string
	fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *runner_pb.CreateSessionRequest, options ...grpc.CallOption) (*runner_pb.CreateSessionResponse, error) {
		inputRootPath = filepath.Join(fixture.nativePath, request.InputRootDirectory)
		temporaryPath = filepath.Join(fixture.nativePath, request.TemporaryDirectory)
		return &runner_pb.CreateSessionResponse{SessionId: "session"}, nil
	})
	execute := func(action func()) {
		fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *runner_pb.ExecuteInPersistentWorkerRequest, options ...grpc.CallOption) (*runner_pb.ExecuteInPersistentWorkerResponse, error) {
			require.Equal(test, "session", request.SessionId)
			action()
			return persistentExecutorTestResponse(test, &worker_pb.WorkResponse{}), nil
		})
		response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
		require.NoError(test, status.ErrorProto(response.Status))
		require.Len(test, response.Result.OutputFiles, 1)
	}
	writeFile := func(pathname string) {
		require.NoError(test, os.WriteFile(pathname, []byte("data"), 0o666))
	}

	// After completing an action, only files that the process needs should
	// remain. Outputs of the action should not occupy space.
	execute(func() {
		writeFile(filepath.Join(inputRootPath, "pkg/out/result"))
		writeFile(filepath.Join(inputRootPath, "pkg/undeclared"))
		writeFile(filepath.Join(temporaryPath, "cache"))
	})
	var remaining []string
	require.NoError(test, filepath.WalkDir(inputRootPath, func(pathname string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			remaining = append(remaining, filepath.Base(pathname))
		}
		return err
	}))
	require.Equal(test, []string{"compiler"}, remaining)
	require.FileExists(test, filepath.Join(temporaryPath, "cache"))

	// If an action removes the tool, the process can't be used again. This
	// should not cause the action itself to fail, nor the next one.
	fixture.expectCloseSession("session")
	execute(func() {
		writeFile(filepath.Join(inputRootPath, "pkg/out/result"))
		require.NoError(test, os.Remove(filepath.Join(inputRootPath, "pkg/compiler")))
	})
	fixture.expectCreateSession("replacement")
	fixture.expectExecute("replacement")
	response, _ := fixture.execute(context.Background(), fixture.request("tool", "source", nil))
	require.NoError(test, status.ErrorProto(response.Status))
	fixture.expectCloseSession("replacement")
	require.NoError(test, fixture.executor.Close(context.Background()))
}

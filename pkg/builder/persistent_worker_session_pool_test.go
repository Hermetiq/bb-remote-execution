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
	fixture.sessionPool = builder.NewPersistentWorkerSessionPool(ctx, fixture.runner, mockClock, time.Second, []builder.PersistentWorkerSessionResources{{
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
			sessionPool := builder.NewPersistentWorkerSessionPool(context.Background(), runner, clock.SystemClock, time.Second, []builder.PersistentWorkerSessionResources{{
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

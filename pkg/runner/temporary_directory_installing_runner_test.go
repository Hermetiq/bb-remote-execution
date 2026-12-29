package runner_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/tmp_installer"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/auth"
	auth_pb "github.com/buildbarn/bb-storage/pkg/proto/auth"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	"go.uber.org/mock/gomock"
)

// newAuthenticationContext returns a context that carries the given
// public authentication metadata, mirroring how bb_runner's gRPC server
// attaches identity to incoming Run calls.
func newAuthenticationContext(ctx context.Context, public string) context.Context {
	return auth.NewContextWithAuthenticationMetadata(
		ctx,
		util.Must(auth.NewAuthenticationMetadataFromProto(&auth_pb.AuthenticationMetadata{
			Public: structpb.NewStringValue(public),
		})),
	)
}

func TestTemporaryDirectoryInstallingRunnerRun(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	request := &runner_pb.RunRequest{
		Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
		WorkingDirectory:   "a/root/subdir",
		StdoutPath:         "a/stdout",
		StderrPath:         "a/stderr",
		InputRootDirectory: "a/root",
		TemporaryDirectory: "a/tmp",
	}
	response := &runner_pb.RunResponse{
		ExitCode: 123,
	}

	t.Run("InstallFailure", func(t *testing.T) {
		// Failures returned by the temporary directory installer
		// should be propagated. The underlying Runner must not be
		// called.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "a/tmp",
		})).Return(nil, status.Error(codes.Internal, "Disk full"))

		_, err := r.Run(ctx, request)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to install temporary directory: Disk full"), err)
	})

	t.Run("RunFailure", func(t *testing.T) {
		// Failures returned by the underlying Runner should be
		// propagated. The identity must be released so that
		// subsequent runs with the same identity can proceed.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, request)).
			Return(nil, status.Error(codes.InvalidArgument, "\"cc\" not found"))

		_, err := r.Run(ctx, request)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "\"cc\" not found"), err)
	})

	t.Run("Success", func(t *testing.T) {
		// A successful install and run should forward the
		// request to the underlying Runner and return its
		// response unchanged.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "a/tmp",
		})).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, request)).Return(response, nil)

		observedResponse, err := r.Run(ctx, request)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("ConcurrentSameIdentityRejected", func(t *testing.T) {
		// Two Run calls sharing the same authentication identity
		// cannot be served concurrently, as the temporary
		// directory installer can only hold a single /tmp target
		// per identity. The second Run must be rejected with
		// ResourceExhausted, without calling into the installer
		// or the underlying Runner.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		ctxA := newAuthenticationContext(ctx, "tenant-a")
		request1 := &runner_pb.RunRequest{
			Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "one.o", "one.c"}),
			WorkingDirectory:   "a/root",
			StdoutPath:         "a/stdout",
			StderrPath:         "a/stderr",
			InputRootDirectory: "a/root",
			TemporaryDirectory: "a/tmp",
		}
		request2 := &runner_pb.RunRequest{
			Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "two.o", "two.c"}),
			WorkingDirectory:   "a/root",
			StdoutPath:         "a/stdout",
			StderrPath:         "a/stderr",
			InputRootDirectory: "a/root",
			TemporaryDirectory: "b/tmp",
		}

		firstRunInBase := make(chan struct{})
		firstRunProceed := make(chan struct{})
		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().Run(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
			close(firstRunInBase)
			select {
			case <-firstRunProceed:
				return &runner_pb.RunResponse{ExitCode: 0}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})

		var firstResponse *runner_pb.RunResponse
		var firstErr error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			firstResponse, firstErr = r.Run(ctxA, request1)
		}()

		<-firstRunInBase

		// While the first run is in flight, a second run with the
		// same identity must be rejected immediately. The
		// installer and base Runner have only a single
		// expectation each (default Times(1)), so any call from
		// the rejected run would fail the test.
		secondResponse, secondErr := r.Run(ctxA, request2)
		require.Nil(t, secondResponse)
		testutil.RequireEqualStatus(t, status.Error(codes.ResourceExhausted, "Temporary directory installer does not support concurrent actions for the same identity"), secondErr)

		close(firstRunProceed)
		wg.Wait()
		require.NoError(t, firstErr)
		require.Equal(t, int64(0), firstResponse.ExitCode)
	})

	t.Run("ConcurrentDifferentIdentitiesAllowed", func(t *testing.T) {
		// Two Run calls with distinct authentication identities
		// may execute concurrently, as the temporary directory
		// installer associates a separate /tmp target with each
		// identity.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		ctxA := newAuthenticationContext(ctx, "tenant-a")
		ctxB := newAuthenticationContext(ctx, "tenant-b")
		requestA := &runner_pb.RunRequest{
			Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "a.o", "a.c"}),
			WorkingDirectory:   "a/root",
			StdoutPath:         "a/stdout",
			StderrPath:         "a/stderr",
			InputRootDirectory: "a/root",
			TemporaryDirectory: "a/tmp",
		}
		requestB := &runner_pb.RunRequest{
			Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "b.o", "b.c"}),
			WorkingDirectory:   "a/root",
			StdoutPath:         "a/stdout",
			StderrPath:         "a/stderr",
			InputRootDirectory: "a/root",
			TemporaryDirectory: "b/tmp",
		}

		firstRunInBase := make(chan struct{})
		firstRunProceed := make(chan struct{})

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "a/tmp",
		})).Return(&emptypb.Empty{}, nil)
		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "b/tmp",
		})).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, requestA)).DoAndReturn(func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
			close(firstRunInBase)
			select {
			case <-firstRunProceed:
				return &runner_pb.RunResponse{ExitCode: 1}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, requestB)).Return(&runner_pb.RunResponse{ExitCode: 2}, nil)

		var firstResponse *runner_pb.RunResponse
		var firstErr error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			firstResponse, firstErr = r.Run(ctxA, requestA)
		}()

		<-firstRunInBase

		// A concurrent run with a different identity must be
		// permitted to install its own directory and run.
		secondResponse, secondErr := r.Run(ctxB, requestB)
		require.NoError(t, secondErr)
		require.Equal(t, int64(2), secondResponse.ExitCode)

		close(firstRunProceed)
		wg.Wait()
		require.NoError(t, firstErr)
		require.Equal(t, int64(1), firstResponse.ExitCode)
	})

	t.Run("WaitsForCanceledRun", func(t *testing.T) {
		// If a worker cancels an action (e.g., because it timed
		// out), it may send the next one before the process of the
		// former has terminated. The next action should wait for
		// that to happen, as opposed to being rejected.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		ctxA := newAuthenticationContext(ctx, "tenant-a")
		ctxCanceled, cancel := context.WithCancel(ctxA)
		firstRunInBase := make(chan struct{})
		firstRunProceed := make(chan struct{})
		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil).Times(2)
		firstRun := baseRunner.EXPECT().Run(ctxCanceled, gomock.Any()).DoAndReturn(func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
			close(firstRunInBase)
			<-firstRunProceed
			return nil, status.Error(codes.Canceled, "Canceled")
		})
		baseRunner.EXPECT().Run(ctxA, gomock.Any()).Return(response, nil).After(firstRun)

		firstErr := make(chan error, 1)
		go func() {
			_, err := r.Run(ctxCanceled, request)
			firstErr <- err
		}()
		<-firstRunInBase
		cancel()

		// Waiting should be interruptible.
		ctxExpired, cancelExpired := context.WithTimeout(ctxA, 10*time.Millisecond)
		defer cancelExpired()
		_, err := r.Run(ctxExpired, request)
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))

		secondErr := make(chan error, 1)
		go func() {
			_, err := r.Run(ctxA, request)
			secondErr <- err
		}()
		select {
		case err := <-secondErr:
			t.Fatalf("Second run did not wait for the first one: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		close(firstRunProceed)
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "Canceled"), <-firstErr)
		require.NoError(t, <-secondErr)
	})

	t.Run("SequentialSameIdentityAllowed", func(t *testing.T) {
		// Once a Run for a given identity has completed, the
		// identity is released and a subsequent Run with the same
		// identity may proceed normally.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		ctxA := newAuthenticationContext(ctx, "tenant-a")

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "a/tmp",
		})).Return(&emptypb.Empty{}, nil)
		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: "b/tmp",
		})).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, request)).Return(response, nil)

		observedResponse, err := r.Run(ctxA, request)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)

		secondRequest := &runner_pb.RunRequest{
			Arguments:          runner.NewPlainStringTemplates([]string{"cc", "-o", "two.o", "two.c"}),
			WorkingDirectory:   "a/root",
			StdoutPath:         "a/stdout",
			StderrPath:         "a/stderr",
			InputRootDirectory: "a/root",
			TemporaryDirectory: "b/tmp",
		}
		baseRunner.EXPECT().Run(gomock.Any(), testutil.EqProto(t, secondRequest)).Return(&runner_pb.RunResponse{ExitCode: 7}, nil)

		secondResponse, secondErr := r.Run(ctxA, secondRequest)
		require.NoError(t, secondErr)
		require.Equal(t, int64(7), secondResponse.ExitCode)
	})
}

func TestTemporaryDirectoryInstallingRunnerCheckReadiness(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	t.Run("InstallerFailure", func(t *testing.T) {
		// A failing readiness check of the temporary directory
		// installer should be propagated. The underlying Runner
		// must not be called.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().CheckReadiness(gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Unavailable, "Helper not ready"))

		_, err := r.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{})
		testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Readiness check of temporary directory installer failed: Helper not ready"), err)
	})

	t.Run("Success", func(t *testing.T) {
		// A successful readiness check should be forwarded to the
		// underlying Runner.
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		r := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().CheckReadiness(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil)
		baseRunner.EXPECT().CheckReadiness(gomock.Any(), gomock.Any()).Return(&emptypb.Empty{}, nil)

		_, err := r.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{})
		require.NoError(t, err)
	})
}

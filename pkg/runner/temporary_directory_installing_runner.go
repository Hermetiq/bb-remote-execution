package runner

import (
	"context"
	"sync"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/tmp_installer"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
)

// temporaryDirectoryRun is a call to Run() that is in progress.
type temporaryDirectoryRun struct {
	ctx  context.Context
	done chan struct{}
}

type temporaryDirectoryInstallingRunner struct {
	base         runner_pb.RunnerServer
	tmpInstaller tmp_installer.TemporaryDirectoryInstallerClient

	lock sync.Mutex
	runs map[string]*temporaryDirectoryRun
}

// NewTemporaryDirectoryInstallingRunner creates a Runner that calls
// into a separate gRPC service to announce the availability of a new
// temporary directory that may be used by build actions as a scratch
// space.
//
// This gRPC may, for example, remove the /tmp directory on the system
// and replace it by a symbolic link that points to the directory
// created by the worker.
//
// The temporary directory installer associates a single /tmp target
// with the authentication identity of the caller. Because a single
// identity can only hold a single /tmp target at a time, this decorator
// rejects concurrent Run calls that share the same identity. Runners
// that execute actions concurrently must ensure that every in-flight
// action presents a distinct identity (e.g., by running one bb_runner
// process per concurrent action, each under a distinct UNIX user), or
// keep concurrency set to one.
func NewTemporaryDirectoryInstallingRunner(base runner_pb.RunnerServer, tmpInstaller tmp_installer.TemporaryDirectoryInstallerClient) runner_pb.RunnerServer {
	return &temporaryDirectoryInstallingRunner{
		base:         base,
		tmpInstaller: tmpInstaller,
		runs:         map[string]*temporaryDirectoryRun{},
	}
}

// temporaryDirectoryInstallerIdentityKey derives the key that the
// temporary directory installer uses to associate a /tmp target with a
// caller. It mirrors the implementation of
// UserSettableSymlink.InstallTemporaryDirectory, so that this
// decorator's notion of identity matches the installer's and overlapping
// runs are detected for the exact identities that would collide.
func temporaryDirectoryInstallerIdentityKey(ctx context.Context) string {
	publicAuthenticationMetadata, _ := auth.AuthenticationMetadataFromContext(ctx).GetPublicProto()
	return protojson.Format(publicAuthenticationMetadata)
}

func (r *temporaryDirectoryInstallingRunner) Run(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
	// The temporary directory installer can only hold a single /tmp
	// target per authentication identity at a time. Allowing two Run
	// calls with the same identity to execute concurrently would cause
	// the second InstallTemporaryDirectory call to overwrite the first
	// action's /tmp target mid-run, leaking temporary files across
	// actions. Reject the overlapping Run instead of corrupting
	// silently.
	//
	// A worker may send the next request before the process of one that
	// it canceled has terminated. Wait for those, as they are not caused
	// by running actions concurrently.
	identityKey := temporaryDirectoryInstallerIdentityKey(ctx)
	run := &temporaryDirectoryRun{ctx: ctx, done: make(chan struct{})}
	for {
		r.lock.Lock()
		previousRun, ok := r.runs[identityKey]
		if !ok {
			r.runs[identityKey] = run
			r.lock.Unlock()
			break
		}
		r.lock.Unlock()
		if previousRun.ctx.Err() == nil {
			return nil, status.Error(codes.ResourceExhausted, "Temporary directory installer does not support concurrent actions for the same identity")
		}
		select {
		case <-previousRun.done:
		case <-ctx.Done():
			return nil, util.StatusFromContext(ctx)
		}
	}
	defer func() {
		r.lock.Lock()
		delete(r.runs, identityKey)
		r.lock.Unlock()
		close(run.done)
	}()

	if _, err := r.tmpInstaller.InstallTemporaryDirectory(ctx, &tmp_installer.InstallTemporaryDirectoryRequest{
		TemporaryDirectory: request.TemporaryDirectory,
	}); err != nil {
		return nil, util.StatusWrap(err, "Failed to install temporary directory")
	}
	return r.base.Run(ctx, request)
}

func (r *temporaryDirectoryInstallingRunner) CheckReadiness(ctx context.Context, request *runner_pb.CheckReadinessRequest) (*emptypb.Empty, error) {
	if _, err := r.tmpInstaller.CheckReadiness(ctx, &emptypb.Empty{}); err != nil {
		return nil, util.StatusWrap(err, "Readiness check of temporary directory installer failed")
	}
	return r.base.CheckReadiness(ctx, request)
}

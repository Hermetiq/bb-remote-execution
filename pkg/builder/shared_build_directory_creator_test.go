package builder_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestSharedBuildDirectoryCreatorGetBuildDirectoryFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Failure to create environment should simply be forwarded.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(nil, nil, status.Error(codes.Internal, "No space left on device"))

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "No space left on device"), err)
}

func TestSharedBuildDirectoryCreatorMkdirFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Failure to create a build subdirectory is always an internal error.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, (*path.Trace)(nil).Append(path.MustNewComponent("base-directory")), nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(
		status.Error(codes.AlreadyExists, "Directory already exists"),
	)
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to create build directory \"base-directory/e3b0c44298fc1c14\": Directory already exists"), err)
}

func TestSharedBuildDirectoryCreatorEnterBuildDirectoryFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Failure to enter a build subdirectory is always an internal error.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, (*path.Trace)(nil).Append(path.MustNewComponent("base-directory")), nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777))
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(nil, status.Error(codes.ResourceExhausted, "Out of file descriptors"))
	baseBuildDirectory.EXPECT().Remove(path.MustNewComponent("e3b0c44298fc1c14"))
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to enter build directory \"base-directory/e3b0c44298fc1c14\": Out of file descriptors"), err)
}

func TestSharedBuildDirectoryCreatorCloseChildFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Directory closure errors should be propagated.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777))
	subDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(subDirectory, nil)
	subDirectory.EXPECT().Close().Return(status.Error(codes.Internal, "Bad file descriptor"))
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14"))
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	buildDirectory, buildDirectoryPath, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("e3b0c44298fc1c14")), buildDirectoryPath)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to close build directory \"base-directory/e3b0c44298fc1c14\": Bad file descriptor"), buildDirectory.Close())
}

func TestSharedBuildDirectoryCreatorRemoveAllFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Directory removal errors should be propagated. Permission
	// errors should be converted to internal errors, as they
	// indicate problems with the infrastructure.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777))
	subDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(subDirectory, nil)
	subDirectory.EXPECT().Close()
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14")).Return(status.Error(codes.PermissionDenied, "Directory is owned by another user"))
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	buildDirectory, buildDirectoryPath, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("e3b0c44298fc1c14")), buildDirectoryPath)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to remove build directory \"base-directory/e3b0c44298fc1c14\": Directory is owned by another user"), buildDirectory.Close())
}

func TestSharedBuildDirectoryCreatorCloseParentFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Directory closure errors on the parent should also be
	// propagated, but there is no need to prefix any additional
	// info. The base BuildDirectoryCreator will already be
	// responsible for injecting more detailed errors.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777))
	subDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(subDirectory, nil)
	subDirectory.EXPECT().Close()
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14"))
	baseBuildDirectory.EXPECT().Close().Return(status.Error(codes.Internal, "Bad file descriptor"))

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	buildDirectory, buildDirectoryPath, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("e3b0c44298fc1c14")), buildDirectoryPath)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Bad file descriptor"), buildDirectory.Close())
}

func TestSharedBuildDirectoryCreatorSuccessNotParallel(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Successful build in a subdirectory for an action that does
	// not run in parallel. The subdirectory name is based on the
	// action digest.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777))
	subDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(subDirectory, nil)
	subDirectory.EXPECT().Close()
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14"))
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	buildDirectory, buildDirectoryPath, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("e3b0c44298fc1c14")), buildDirectoryPath)
	require.NoError(t, buildDirectory.Close())
}

func TestSharedBuildDirectoryCreatorMkdirSuccessParallel(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)

	// Build directories for actions that run in parallel are simply
	// named incrementally to prevent collisions.
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, nil).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("1"), os.FileMode(0o777)).Return(
		status.Error(codes.Internal, "Foo"),
	)
	baseBuildDirectory.EXPECT().Close()
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, nil)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to create build directory \"base-directory/1\": Foo"), err)

	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, nil).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("2"), os.FileMode(0o777)).Return(
		status.Error(codes.Internal, "Foo"),
	)
	baseBuildDirectory.EXPECT().Close()
	_, _, err = buildDirectoryCreator.GetBuildDirectory(ctx, nil)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to create build directory \"base-directory/2\": Foo"), err)
}

func TestSharedBuildDirectoryCreatorSuccessForceUnstableNames(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, true)

	// When configured to use sequential names only, actions that
	// do not run in parallel are also executed in a subdirectory
	// that is named incrementally. Two instances of the same
	// action thus use different subdirectories.
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("1"), os.FileMode(0o777))
	subDirectory1 := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("1")).Return(subDirectory1, nil)
	buildDirectory1, buildDirectoryPath1, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("1")), buildDirectoryPath1)

	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("2"), os.FileMode(0o777))
	subDirectory2 := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("2")).Return(subDirectory2, nil)
	buildDirectory2, buildDirectoryPath2, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("2")), buildDirectoryPath2)

	subDirectory2.EXPECT().Close()
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("2"))
	baseBuildDirectory.EXPECT().Close()
	require.NoError(t, buildDirectory2.Close())

	subDirectory1.EXPECT().Close()
	baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("1"))
	baseBuildDirectory.EXPECT().Close()
	require.NoError(t, buildDirectory1.Close())
}

func TestSharedBuildDirectoryCreatorLeftoverDirectoryForceUnstable(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// With forceUnstableNames, a leftover numbered subdirectory from
	// a failed Close does not wedge subsequent executions: the next
	// execution simply uses the next sequential number.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, true)

	// First execution: succeeds in subdirectory "1".
	baseParent1 := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseParent1, baseBuildDirectoryPath, nil)
	baseParent1.EXPECT().Mkdir(path.MustNewComponent("1"), os.FileMode(0o777))
	subDirectory1 := mock.NewMockBuildDirectory(ctrl)
	baseParent1.EXPECT().EnterBuildDirectory(path.MustNewComponent("1")).Return(subDirectory1, nil)
	buildDirectory1, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)

	// Close fails: RemoveAll("1") returns an error, leaving the
	// subdirectory behind. The error is propagated as Internal.
	subDirectory1.EXPECT().Close()
	baseParent1.EXPECT().RemoveAll(path.MustNewComponent("1")).Return(
		status.Error(codes.PermissionDenied, "Directory is owned by another user"),
	)
	baseParent1.EXPECT().Close()
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to remove build directory \"base-directory/1\": Directory is owned by another user"), buildDirectory1.Close())

	// Second execution: despite the leftover "1" directory, the
	// next execution is assigned "2" and succeeds — no wedge.
	baseParent2 := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseParent2, baseBuildDirectoryPath, nil)
	baseParent2.EXPECT().Mkdir(path.MustNewComponent("2"), os.FileMode(0o777))
	subDirectory2 := mock.NewMockBuildDirectory(ctrl)
	baseParent2.EXPECT().EnterBuildDirectory(path.MustNewComponent("2")).Return(subDirectory2, nil)
	_, _, err = buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
}

func TestSharedBuildDirectoryCreatorStaleLeftoverRetried(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// A stale leftover from a previous execution whose Close() failed to
	// RemoveAll it surfaces as an "already exists" error from Mkdir. The
	// leftover must be removed and creation retried, instead of wedging the
	// action with codes.Internal.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	gomock.InOrder(
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(os.ErrExist),
		baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14")).Return(nil),
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(nil),
	)
	subDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("e3b0c44298fc1c14")).Return(subDirectory, nil)

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	buildDirectory, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	require.NoError(t, err)
	require.NotNil(t, buildDirectory)
}

func TestSharedBuildDirectoryCreatorStaleLeftoverRemoveAllFails(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// If the stale leftover cannot be removed, a clear Internal error is
	// returned instead of the opaque "Failed to create build directory".
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	gomock.InOrder(
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(os.ErrExist),
		baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14")).Return(status.Error(codes.PermissionDenied, "Directory is owned by another user")),
	)
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to remove stale build directory \"base-directory/e3b0c44298fc1c14\": Directory is owned by another user"), err)
}

func TestSharedBuildDirectoryCreatorStaleLeftoverRetryMkdirFails(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// If the retried Mkdir still fails, the original failure path is taken.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	gomock.InOrder(
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(os.ErrExist),
		baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("e3b0c44298fc1c14")).Return(nil),
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(status.Error(codes.Internal, "No space left on device")),
	)
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to create build directory \"base-directory/e3b0c44298fc1c14\": No space left on device"), err)
}

func TestSharedBuildDirectoryCreatorNonExistentMkdirFailureNotRetried(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// A Mkdir failure that is not an "already exists" error must not
	// trigger a stale-leftover removal: RemoveAll is never called.
	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("base-directory"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).
		Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
	baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("e3b0c44298fc1c14"), os.FileMode(0o777)).Return(
		status.Error(codes.Internal, "No space left on device"),
	)
	baseBuildDirectory.EXPECT().Close()

	var nextParallelActionID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(baseBuildDirectoryCreator, &nextParallelActionID, false)
	_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to create build directory \"base-directory/e3b0c44298fc1c14\": No space left on device"), err)
}

// failRemoveAllOnceDirectory wraps a BuildDirectory and makes the first
// RemoveAll of a given component fail, simulating a transient removal
// failure (e.g. EIO) that leaves the digest-named subdirectory behind.
type failRemoveAllOnceDirectory struct {
	builder.BuildDirectory
	target path.Component
	calls  atomic.Int32
}

func (d *failRemoveAllOnceDirectory) RemoveAll(name path.Component) error {
	if name == d.target && d.calls.Add(1) == 1 {
		return status.Error(codes.Internal, "Simulated RemoveAll failure")
	}
	return d.BuildDirectory.RemoveAll(name)
}

func TestSharedBuildDirectoryCreatorStaleLeftoverRecoveredWhileIdleInvokerPinned(t *testing.T) {
	storage := newPersistentWorkspaceTestStorage(t)
	rootDirectory, nativePath := storage.newNativeRoot()
	digestName := "e3b0c44298fc1c14"

	failingDir := &failRemoveAllOnceDirectory{
		BuildDirectory: rootDirectory,
		target:         path.MustNewComponent(digestName),
	}
	var cleans atomic.Int32
	idleInvoker := cleaner.NewIdleInvoker(func(context.Context) error {
		cleans.Add(1)
		return nil
	})
	creator := builder.NewSharedBuildDirectoryCreator(
		builder.NewCleanBuildDirectoryCreator(
			builder.NewRootBuildDirectoryCreator(failingDir),
			idleInvoker,
		),
		&atomic.Uint64{}, false,
	)

	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	leftoverPath := filepath.Join(nativePath, digestName)

	// Pin the IdleInvoker by holding a build directory open, mirroring a
	// parked persistent worker session that starves the cleaner.
	sessionDir, _, err := creator.GetBuildDirectory(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), cleans.Load())

	// First execution: Close() fails to RemoveAll, leaving a stale
	// digest-named subdirectory behind.
	dirA, _, err := creator.GetBuildDirectory(context.Background(), &actionDigest)
	require.NoError(t, err)
	require.Error(t, dirA.Close())
	_, statErr := os.Stat(leftoverPath)
	require.NoError(t, statErr)
	require.Equal(t, int32(1), cleans.Load())

	// Second execution of the same action must recover, even though the
	// cleaner is still starved: the stale leftover is removed and the
	// directory is recreated, instead of wedging on EEXIST.
	dirB, _, err := creator.GetBuildDirectory(context.Background(), &actionDigest)
	require.NoError(t, err)
	require.Equal(t, int32(1), cleans.Load())
	require.NoError(t, dirB.Close())

	// Releasing the pin lets the cleaner run again.
	require.NoError(t, sessionDir.Close())
	require.Equal(t, int32(2), cleans.Load())
}

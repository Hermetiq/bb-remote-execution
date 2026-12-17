package virtual_test

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice"
	bazeloutputservicerev2 "github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice/rev2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/outputpathpersistency"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"go.uber.org/mock/gomock"
)

func TestPoolBackedFileAllocatorGetBazelOutputServiceStat(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Create a file and initialize it with some contents.
	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskRead|virtual.ShareMaskWrite)
	require.NoError(t, err)

	underlyingFile.EXPECT().WriteAt([]byte("Hello"), int64(0)).Return(5, nil)
	n, s := f.VirtualWrite(ctx, []byte("Hello"), 0)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, 5, n)

	// When the file is opened for writing, we should not report the
	// file's digest, even if it is requested. There is no way we
	// can compute its value properly, as unwritten data may still
	// be present in the page cache.
	digestFunction1 := digest.MustNewFunction("Hello", remoteexecution.DigestFunction_MD5)
	p := virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: &digestFunction1,
	}
	require.True(t, f.VirtualApply(&p))
	require.NoError(t, p.Err)
	testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
			File: &bazeloutputservice.BatchStatResponse_Stat_File{},
		},
	}, p.Stat)

	f.VirtualClose(virtual.ShareMaskWrite)

	// The digest of the file should be computed on demand. This is
	// more efficient than letting the build client read the file
	// through the FUSE file system.
	underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(
		func(p []byte, off int64) (int, error) {
			return copy(p, "Hello"), io.EOF
		},
	)
	p = virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: &digestFunction1,
	}
	require.True(t, f.VirtualApply(&p))
	require.NoError(t, p.Err)
	locator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
		Digest: &remoteexecution.Digest{
			Hash:      "8b1a9953c4611296a827abf8c47804d7",
			SizeBytes: 5,
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
			File: &bazeloutputservice.BatchStatResponse_Stat_File{
				Locator: locator,
			},
		},
	}, p.Stat)

	// Calling the function a second time should not generate any
	// reads against the file, as the contents of the file have not
	// changed. A cached value should be returned.
	p = virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: &digestFunction1,
	}
	require.True(t, f.VirtualApply(&p))
	require.NoError(t, p.Err)
	testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
			File: &bazeloutputservice.BatchStatResponse_Stat_File{
				Locator: locator,
			},
		},
	}, p.Stat)

	// Change the file's contents to invalidate the cached digest. A
	// successive call to ApplyGetBazelOutputServiceStat
	// should recompute the digest.
	require.Equal(t, virtual.StatusOK, f.VirtualOpenSelf(ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}))
	underlyingFile.EXPECT().WriteAt([]byte(" world"), int64(5)).Return(6, nil)
	n, s = f.VirtualWrite(ctx, []byte(" world"), 5)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, 6, n)
	f.VirtualClose(virtual.ShareMaskWrite)

	underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(
		func(p []byte, off int64) (int, error) {
			return copy(p, "Hello world"), io.EOF
		},
	)
	p = virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: &digestFunction1,
	}
	require.True(t, f.VirtualApply(&p))
	require.NoError(t, p.Err)
	locator, err = anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
		Digest: &remoteexecution.Digest{
			Hash:      "3e25960a79dbc69b674cd4ec67a72c62",
			SizeBytes: 11,
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
			File: &bazeloutputservice.BatchStatResponse_Stat_File{
				Locator: locator,
			},
		},
	}, p.Stat)

	// The cached digest should be ignored in case the instance name
	// or hashing function is changed.
	underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(
		func(p []byte, off int64) (int, error) {
			return copy(p, "Hello world"), io.EOF
		},
	)
	digestFunction2 := digest.MustNewFunction("Hello", remoteexecution.DigestFunction_SHA256)
	p = virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: &digestFunction2,
	}
	require.True(t, f.VirtualApply(&p))
	require.NoError(t, p.Err)
	locator, err = anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
		Digest: &remoteexecution.Digest{
			Hash:      "64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c",
			SizeBytes: 11,
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
			File: &bazeloutputservice.BatchStatResponse_Stat_File{
				Locator: locator,
			},
		},
	}, p.Stat)

	// Once a cached digest is present, it should also become part
	// of output path persistent state file.
	var directory outputpathpersistency.Directory
	pAppend := virtual.ApplyAppendOutputPathPersistencyDirectoryNode{
		Directory: &directory,
		Name:      path.MustNewComponent("hello.txt"),
	}
	require.True(t, f.VirtualApply(&pAppend))
	testutil.RequireEqualProto(t, &outputpathpersistency.Directory{
		Files: []*remoteexecution.FileNode{
			{
				Name: "hello.txt",
				Digest: &remoteexecution.Digest{
					Hash:      "64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c",
					SizeBytes: 11,
				},
			},
		},
	}, &directory)

	underlyingFile.EXPECT().Close()
	f.Unlink()
	f.VirtualClose(virtual.ShareMaskRead)
}

// For plain lseek() operations such as SEEK_SET, SEEK_CUR and SEEK_END,
// the kernel never calls into userspace, as the kernel is capable of
// handling those requests directly. However, For SEEK_HOLE and
// SEEK_DATA, the kernel does create calls, as the kernel is unaware of
// which parts of the file contain holes.
func TestPoolBackedFileAllocatorVirtualSeek(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskRead|virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Grow the file.
	underlyingFile.EXPECT().Truncate(int64(1000))

	require.Equal(t, virtual.StatusOK, f.VirtualSetAttributes(
		ctx,
		(&virtual.Attributes{}).SetSizeBytes(1000),
		0,
		&virtual.Attributes{},
	))

	t.Run("Failure", func(t *testing.T) {
		// I/O errors on the file should be captured.
		underlyingFile.EXPECT().GetNextRegionOffset(int64(123), filesystem.Data).
			Return(int64(0), status.Error(codes.Internal, "Disk on fire"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to get next region offset at offset 123: Disk on fire")))

		_, s := f.VirtualSeek(ctx, 123, filesystem.Data)
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("AtEndOfFile", func(t *testing.T) {
		// End-of-file errors should be converted to ENXIO, as
		// described in the lseek() manual page.
		_, s := f.VirtualSeek(ctx, 1000, filesystem.Hole)
		require.Equal(t, virtual.StatusErrNXIO, s)
	})

	t.Run("PastEndOfFile", func(t *testing.T) {
		_, s := f.VirtualSeek(ctx, 1001, filesystem.Hole)
		require.Equal(t, virtual.StatusErrNXIO, s)
	})

	t.Run("SuccessData", func(t *testing.T) {
		underlyingFile.EXPECT().GetNextRegionOffset(int64(789), filesystem.Data).
			Return(int64(790), nil)

		offset, s := f.VirtualSeek(ctx, 789, filesystem.Data)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, uint64(790), *offset)
	})

	t.Run("SuccessFinalHole", func(t *testing.T) {
		underlyingFile.EXPECT().GetNextRegionOffset(int64(912), filesystem.Data).
			Return(int64(0), io.EOF)

		offset, s := f.VirtualSeek(ctx, 912, filesystem.Data)
		require.Equal(t, virtual.StatusOK, s)
		require.Nil(t, offset)
	})
}

// Removal of files through the filesystem.Directory interface will not
// update the name cache of go-virtual. References to inodes may continue
// to exist after inodes are removed from the directory hierarchy. This
// could cause go-fuse to call Open() on a file that is already closed.
// Nothing bad should happen when this occurs.
func TestPoolBackedFileAllocatorVirtualOpenSelfStaleAfterUnlink(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	underlyingFile.EXPECT().Close()
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	f.VirtualClose(virtual.ShareMaskWrite)
	f.Unlink()

	require.Equal(
		t,
		virtual.StatusErrStale,
		f.VirtualOpenSelf(ctx, virtual.ShareMaskRead, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}),
	)
}

// This test is the same as the above, except that the file reference
// count drops from one to zero due to Release() (i.e., file descriptor
// closure), as opposed to Unlink().
func TestPoolBackedFileAllocatorVirtualOpenSelfStaleAfterClose(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	underlyingFile.EXPECT().Close()
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	f.Unlink()
	f.VirtualClose(virtual.ShareMaskWrite)

	require.Equal(
		t,
		virtual.StatusErrStale,
		f.VirtualOpenSelf(ctx, virtual.ShareMaskRead, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}),
	)
}

// TestPoolBackedFileAllocatorVirtualSetAttributesStaleAfterUnlink
// verifies that VirtualSetAttributes on a dead leaf (referenceCount ==
// 0, f.file == nil) returns StatusErrStale. Before the fix, a SETATTR
// containing a size dereferenced the nil backing file through
// virtualTruncate and panicked, while a SETATTR containing only
// permissions silently mutated isExecutable and changeID on a dead
// file.
func TestPoolBackedFileAllocatorVirtualSetAttributesStaleAfterUnlink(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	underlyingFile.EXPECT().Close()
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	// The reference count drops from one to zero due to file
	// descriptor closure, leaving a dead leaf that is still
	// reachable through the FUSE node table or NFSv4 handle pool.
	f.VirtualClose(virtual.ShareMaskWrite)
	f.Unlink()

	// A SETATTR with a size must not panic through virtualTruncate.
	require.Equal(t, virtual.StatusErrStale, f.VirtualSetAttributes(
		ctx,
		(&virtual.Attributes{}).SetSizeBytes(100),
		0,
		&virtual.Attributes{},
	))

	// A SETATTR with only permissions must not silently mutate a
	// dead file's isExecutable and changeID.
	require.Equal(t, virtual.StatusErrStale, f.VirtualSetAttributes(
		ctx,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute),
		0,
		&virtual.Attributes{},
	))

	// A SETATTR with neither size nor permissions must also be
	// rejected as stale, instead of returning StatusOK.
	require.Equal(t, virtual.StatusErrStale, f.VirtualSetAttributes(
		ctx,
		&virtual.Attributes{},
		0,
		&virtual.Attributes{},
	))
}

// TestPoolBackedFileAllocatorOperationsStaleAfterUnlink verifies that
// the remaining operations that dereference f.file (VirtualAllocate,
// VirtualRead, VirtualSeek and VirtualWrite) also return StatusErrStale
// on a dead leaf, instead of panicking with a nil-pointer
// dereference. The file is grown to a non-zero size first, so that the
// VirtualSeek request would reach the f.file dereference in the absence
// of the staleness guard.
func TestPoolBackedFileAllocatorOperationsStaleAfterUnlink(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	underlyingFile.EXPECT().Truncate(int64(1000))
	underlyingFile.EXPECT().Close()
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskRead|virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Grow the file to a non-zero size so that VirtualSeek with an
	// offset below the size would dereference f.file if the guard
	// were absent.
	require.Equal(t, virtual.StatusOK, f.VirtualSetAttributes(
		ctx,
		(&virtual.Attributes{}).SetSizeBytes(1000),
		0,
		&virtual.Attributes{},
	))

	f.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
	f.Unlink()

	t.Run("VirtualAllocate", func(t *testing.T) {
		require.Equal(t, virtual.StatusErrStale, f.VirtualAllocate(ctx, 0, 10))
	})

	t.Run("VirtualRead", func(t *testing.T) {
		var p [10]byte
		n, eof, s := f.VirtualRead(ctx, p[:], 0)
		require.Equal(t, virtual.StatusErrStale, s)
		require.Equal(t, 0, n)
		require.False(t, eof)
	})

	t.Run("VirtualSeek", func(t *testing.T) {
		offset, s := f.VirtualSeek(ctx, 100, filesystem.Data)
		require.Equal(t, virtual.StatusErrStale, s)
		require.Nil(t, offset)
	})

	t.Run("VirtualWrite", func(t *testing.T) {
		n, s := f.VirtualWrite(ctx, []byte("x"), 0)
		require.Equal(t, virtual.StatusErrStale, s)
		require.Equal(t, 0, n)
	})
}

func TestPoolBackedFileAllocatorVirtualRead(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskRead|virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Let initial tests assume an empty file.
	t.Run("EmptyFileAtStart", func(t *testing.T) {
		var p [10]byte
		n, eof, s := f.VirtualRead(ctx, p[:], 0)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, 0, n)
		require.True(t, eof)
	})

	t.Run("EmptyFilePastEnd", func(t *testing.T) {
		var p [10]byte
		n, eof, s := f.VirtualRead(ctx, p[:], 10)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, 0, n)
		require.True(t, eof)
	})

	// Let the remainder of the tests assume a non-empty file.
	underlyingFile.EXPECT().WriteAt([]byte("Hello"), int64(0)).Return(5, nil)
	n, s := f.VirtualWrite(ctx, []byte("Hello"), 0)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, 5, n)

	t.Run("IOFailure", func(t *testing.T) {
		// Read errors should be converted to EIO errors. In
		// order to capture error details, the underlying error
		// is forwarded to an error logger.
		underlyingFile.EXPECT().ReadAt(gomock.Len(3), int64(2)).
			Return(0, status.Error(codes.Unavailable, "Storage backends offline"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Unavailable, "Failed to read from file at offset 2: Storage backends offline")))

		var p [10]byte
		_, _, s := f.VirtualRead(ctx, p[:], 2)
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("EOF", func(t *testing.T) {
		// Read EOF errors should not be converted to EIO
		// errors. They should simply be translated to
		// go_fuse.OK, as POSIX read() returns zero to indicate
		// end-of-file.
		underlyingFile.EXPECT().ReadAt(gomock.Len(3), int64(2)).DoAndReturn(
			func(p []byte, off int64) (int, error) {
				return copy(p, "llo"), io.EOF
			},
		)

		var p [10]byte
		n, eof, s := f.VirtualRead(ctx, p[:], 2)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, 3, n)
		require.True(t, eof)
		require.Equal(t, []byte("llo"), p[:3])
	})

	underlyingFile.EXPECT().Close()

	f.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
	f.Unlink()
}

// Truncation errors should be converted to EIO errors. In order to
// capture error details, the underlying error is forwarded to an error
// logger.
func TestPoolBackedFileAllocatorFUSETruncateFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	underlyingFile.EXPECT().Truncate(int64(42)).Return(status.Error(codes.Unavailable, "Storage backends offline"))
	underlyingFile.EXPECT().Close()

	errorLogger := mock.NewMockErrorLogger(ctrl)
	errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Unavailable, "Failed to truncate file to length 42: Storage backends offline")))

	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	require.Equal(t, virtual.StatusErrIO, f.VirtualSetAttributes(
		ctx,
		(&virtual.Attributes{}).SetSizeBytes(42),
		0,
		&virtual.Attributes{},
	))
	f.VirtualClose(virtual.ShareMaskWrite)
	f.Unlink()
}

// Write errors should be converted to EIO errors. In order to capture
// error details, the underlying error is forwarded to an error logger.
func TestPoolBackedFileAllocatorVirtualWriteFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	var p [10]byte
	underlyingFile.EXPECT().WriteAt(p[:], int64(42)).Return(0, status.Error(codes.Unavailable, "Storage backends offline"))
	underlyingFile.EXPECT().Close()

	errorLogger := mock.NewMockErrorLogger(ctrl)
	errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Unavailable, "Failed to write to file at offset 42: Storage backends offline")))

	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)
	_, s := f.VirtualWrite(ctx, p[:], 42)
	require.Equal(t, virtual.StatusErrIO, s)
	f.VirtualClose(virtual.ShareMaskWrite)
	f.Unlink()
}

func TestPoolBackedFileAllocatorUploadFile(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Create a file backed by a FilePool.
	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Initialize the file with the contents "Hello".
	underlyingFile.EXPECT().WriteAt([]byte("Hello"), int64(0)).Return(5, nil)
	n, s := f.VirtualWrite(ctx, []byte("Hello"), 0)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, 5, n)

	fileDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	digestFunction := fileDigest.GetDigestFunction()
	writableFileUploadDelay := make(chan struct{})
	close(writableFileUploadDelay)

	t.Run("DigestComputationIOFailure", func(t *testing.T) {
		underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).Return(0, syscall.EIO)
		blobUploader := mock.NewMockBlobUploader(ctrl)

		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		require.True(t, f.VirtualApply(&p))
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to compute file digest: input/output error"), p.Err)
	})

	t.Run("UploadFailure", func(t *testing.T) {
		underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(func(p []byte, off int64) (int, error) {
			copy(p, "Hello")
			return 5, io.EOF
		})
		blobUploader := mock.NewMockBlobUploader(ctrl)
		blobUploader.EXPECT().UploadBlob(ctx, digestFunction, gomock.Any()).
			DoAndReturn(func(ctx context.Context, digestFunction digest.Function, b filesystem.FileReader) (digest.Digest, error) {
				b.Close()
				return digest.BadDigest, status.Error(codes.Internal, "Server on fire")
			})

		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		require.True(t, f.VirtualApply(&p))
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to upload file: Server on fire"), p.Err)
	})

	t.Run("Success", func(t *testing.T) {
		underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(func(p []byte, off int64) (int, error) {
			copy(p, "Hello")
			return 5, io.EOF
		})
		blobUploader := mock.NewMockBlobUploader(ctrl)
		blobUploader.EXPECT().UploadBlob(ctx, digestFunction, gomock.Any()).
			DoAndReturn(func(ctx context.Context, digestFunction digest.Function, blob filesystem.FileReader) (digest.Digest, error) {
				// As long as we haven't completely read
				// the file, any operation that modifies
				// the file's contents should block.
				// Tests for affected operations below.
				a1 := make(chan struct{})
				go func() {
					require.Equal(t, virtual.StatusOK, f.VirtualAllocate(ctx, 100, 23))
					close(a1)
				}()

				a2 := make(chan struct{})
				go func() {
					require.Equal(t, virtual.StatusOK, f.VirtualSetAttributes(
						ctx,
						(&virtual.Attributes{}).SetSizeBytes(123),
						0,
						&virtual.Attributes{},
					))
					close(a2)
				}()

				a3 := make(chan struct{})
				go func() {
					require.Equal(t, virtual.StatusOK, f.VirtualOpenSelf(
						ctx,
						virtual.ShareMaskWrite,
						&virtual.OpenExistingOptions{
							Truncate: true,
						},
						0,
						&virtual.Attributes{},
					))
					f.VirtualClose(virtual.ShareMaskWrite)
					close(a3)
				}()

				a4 := make(chan struct{})
				go func() {
					n, s := f.VirtualWrite(ctx, []byte("Foo"), 120)
					require.Equal(t, virtual.StatusOK, s)
					require.Equal(t, 3, n)
					close(a4)
				}()

				// Even though VirtualSetAttributes()
				// with a size (truncate()) should
				// block, it is perfectly fine to change
				// the file's permissions.
				require.Equal(t, virtual.StatusOK, f.VirtualSetAttributes(
					ctx,
					(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute),
					0,
					&virtual.Attributes{},
				))

				underlyingFile.EXPECT().Truncate(int64(123)).MinTimes(1).MaxTimes(2)
				underlyingFile.EXPECT().Truncate(int64(0))
				underlyingFile.EXPECT().WriteAt([]byte("Foo"), int64(120)).Return(3, nil)

				// Complete reading the file.
				data := make([]byte, 5)
				blob.ReadAt(data, 0)
				require.Equal(t, []byte("Hello"), data)
				require.NoError(t, blob.Close())

				// All mutable operations should now be
				// able to complete.
				<-a1
				<-a2
				<-a3
				<-a4
				return fileDigest, nil
			})

		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		require.True(t, f.VirtualApply(&p))
		require.NoError(t, p.Err)
		require.Equal(t, fileDigest, p.Digest)
	})

	underlyingFile.EXPECT().Close()
	f.VirtualClose(virtual.ShareMaskWrite)
	f.Unlink()

	t.Run("Stale", func(t *testing.T) {
		blobUploader := mock.NewMockBlobUploader(ctrl)

		// Uploading a file that has already been released
		// should fail. It should not cause accidental access to
		// the closed file handle.
		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		require.True(t, f.VirtualApply(&p))
		testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "File was unlinked before uploading could start"), p.Err)
	})
}

func TestPoolBackedFileAllocatorVirtualClose(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Create a new file.
	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Initially it should be opened exactly once. Open it a couple
	// more times.
	for i := 0; i < 10; i++ {
		require.Equal(
			t,
			virtual.StatusOK,
			f.VirtualOpenSelf(
				ctx,
				virtual.ShareMaskRead,
				&virtual.OpenExistingOptions{},
				0,
				&virtual.Attributes{},
			),
		)
	}
	for i := 0; i < 10; i++ {
		require.Equal(
			t,
			virtual.StatusOK,
			f.VirtualOpenSelf(
				ctx,
				virtual.ShareMaskRead|virtual.ShareMaskWrite,
				&virtual.OpenExistingOptions{},
				0,
				&virtual.Attributes{},
			),
		)
	}

	// Unlinking the file should not cause the underlying file to be
	// released, as it's opened.
	f.Unlink()

	// The underlying file should be released only when the close
	// count matches the number of times the file was opened.
	for i := 0; i < 10; i++ {
		f.VirtualClose(virtual.ShareMaskRead)
	}
	for i := 0; i < 10; i++ {
		f.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
	}
	for i := 0; i < 100; i++ {
		f.VirtualClose(0)
	}
	underlyingFile.EXPECT().Close()
	f.VirtualClose(virtual.ShareMaskWrite)
}

// TestPoolBackedFileAllocatorAppendOutputPathPersistencyDirectoryNodeConcurrentMutation
// exercises the ApplyAppendOutputPathPersistencyDirectoryNode code path
// while the file is being mutated concurrently. The persistency code
// path must read the file's cached digest and executable bit atomically
// under the file's read lock; an unlocked re-read may observe
// digest.BadDigest (whose GetProto() panics) or race with writers.
//
// Run with the race detector enabled to confirm there is no data race:
//
//	bazel test --test_output=errors --@rules_go//go/config:race //pkg/filesystem/virtual:virtual_test
func TestPoolBackedFileAllocatorAppendOutputPathPersistencyDirectoryNodeConcurrentMutation(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)

	// WriteAt is used both for the initial write and for the
	// concurrent invalidations of the cached digest. ReadAt is used
	// by ApplyGetBazelOutputServiceStat to recompute the cached
	// digest, toggling it back to a valid value between invalidations.
	underlyingFile.EXPECT().WriteAt([]byte("Hello"), int64(0)).Return(5, nil).AnyTimes()
	underlyingFile.EXPECT().ReadAt(gomock.Any(), int64(0)).DoAndReturn(
		func(p []byte, off int64) (int, error) {
			return copy(p, "Hello"), io.EOF
		},
	).AnyTimes()
	underlyingFile.EXPECT().Close()

	errorLogger := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	defaultAttributesSetter.EXPECT().Call(gomock.Any(), gomock.Any()).AnyTimes()

	f, err := virtual.NewPoolBackedFileAllocator(filePool, errorLogger, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory).
		NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskRead|virtual.ShareMaskWrite)
	require.NoError(t, err)

	// Seed the file with contents "Hello" and release the writable
	// descriptor so that the cached digest can be computed.
	n, s := f.VirtualWrite(ctx, []byte("Hello"), 0)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, 5, n)
	f.VirtualClose(virtual.ShareMaskWrite)

	// Compute and cache the file's digest. After this call the file
	// retains a single read reference and holds a valid cached digest.
	digestFunction := digest.MustNewFunction("example", remoteexecution.DigestFunction_SHA256)
	pStat := virtual.ApplyGetBazelOutputServiceStat{DigestFunction: &digestFunction}
	require.True(t, f.VirtualApply(&pStat))
	require.NoError(t, pStat.Err)

	defer func() {
		f.VirtualClose(virtual.ShareMaskRead)
		f.Unlink()
	}()

	const iterations = 200
	var mutators, reader sync.WaitGroup
	var fileNodesAppended atomic.Int64
	var mutatorsDone atomic.Bool

	// Reader: repeatedly dispatch the persistency append operation.
	// This is the operation executed by bb_clientd's FinalizeBuild
	// walk while FUSE/NFS handlers may mutate the file concurrently.
	// Keep doing this for as long as the file is being mutated. If this
	// were to use a fixed number of iterations, it could complete
	// before the digest is computed for the first time.
	reader.Add(1)
	go func() {
		defer reader.Done()
		for !mutatorsDone.Load() || fileNodesAppended.Load() == 0 {
			var directory outputpathpersistency.Directory
			pAppend := virtual.ApplyAppendOutputPathPersistencyDirectoryNode{
				Directory: &directory,
				Name:      path.MustNewComponent("hello.txt"),
			}
			f.VirtualApply(&pAppend)
			if l := len(directory.Files); l > 0 {
				fileNodesAppended.Add(int64(l))
			}
		}
	}()

	// Writer: alternate between invalidating the cached digest
	// (VirtualWrite) and toggling the executable bit
	// (VirtualSetAttributes with permissions). Both mutate fields the
	// persistency path reads.
	mutators.Add(1)
	go func() {
		defer mutators.Done()
		for i := 0; i < iterations; i++ {
			if i%2 == 0 {
				if _, status := f.VirtualWrite(ctx, []byte("Hello"), 0); status != virtual.StatusOK {
					t.Errorf("VirtualWrite returned status %v", status)
					return
				}
			} else {
				if status := f.VirtualSetAttributes(
					ctx,
					(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute),
					0,
					&virtual.Attributes{},
				); status != virtual.StatusOK {
					t.Errorf("VirtualSetAttributes returned status %v", status)
					return
				}
			}
		}
	}()

	// Digest computer: periodically recompute and cache the digest so
	// that the reader continues to observe a non-BadDigest value and
	// exercises the FileNode append path.
	mutators.Add(1)
	go func() {
		defer mutators.Done()
		for i := 0; i < iterations; i++ {
			p := virtual.ApplyGetBazelOutputServiceStat{DigestFunction: &digestFunction}
			f.VirtualApply(&p)
			if p.Err != nil {
				t.Errorf("ApplyGetBazelOutputServiceStat returned err %v", p.Err)
				return
			}
		}
	}()

	mutators.Wait()

	// The reader must enter the FileNode append path at least once;
	// otherwise the test would not actually exercise the racy code. The
	// last mutation may have invalidated the digest. Compute it once
	// more, so that the reader is guaranteed to get there.
	p := virtual.ApplyGetBazelOutputServiceStat{DigestFunction: &digestFunction}
	f.VirtualApply(&p)
	require.NoError(t, p.Err)
	mutatorsDone.Store(true)
	reader.Wait()
}

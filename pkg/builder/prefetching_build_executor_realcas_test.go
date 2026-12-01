package builder_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	bb_cas "github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/proto/fsac"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"golang.org/x/sync/semaphore"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"go.uber.org/mock/gomock"
)

// TestPrefetchingBuildExecutorRealCAS exercises the prefetching build
// executor against the real CDC-aware CAS composition used in
// cmd/bb_worker/main.go: a real bb_cas.NewChunkBytesReader over Chunk
// Storage and a real blobstore.NewBlobAccessMappingFetcher over Chunk
// Mapping Storage, backed by an in-memory MockBlobAccess returning real
// chunk.Chunk / chunk.Mapping values.
//
// This is an end-to-end check of the fixed error conversion path
// through the real bb-storage cas.ReadBlobAt, FetchChunkMapping,
// ChunkBytesReader.Read and re_cas.FailedPreconditionOnMissingBlob.
// Only the leaf storages and the base build executor are mocked (the
// base executor blocks on ctx.Done() so the prefetch error wins the
// errgroup, mirroring the bug-report reproduction).
func TestPrefetchingBuildExecutorRealCAS(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)

	// Build the real CDC-aware CAS ReadInfo exactly as
	// cmd/bb_worker/main.go does after the fix: ChunkBytesReader is
	// the raw reader (NOT wrapped in NewExistencePreconditionReader),
	// ChunkMappingFetcher is the real BlobAccessMappingFetcher.
	readInfo := bb_cas.ReadInfo{
		ChunkBytesReader:     bb_cas.NewChunkBytesReader(chunkStorage),
		ChunkMappingFetcher:  blobstore.NewBlobAccessMappingFetcher(chunkMappingStorage),
		CDCParametersFetcher: cdcParametersFetcher,
	}
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	fileReadSemaphore := semaphore.NewWeighted(1)
	fileSystemAccessCache := mock.NewMockBlobAccess[*fsac.FileSystemAccessProfile](ctrl)
	baseBuildExecutor := mock.NewMockBuildExecutor(ctrl)
	buildExecutor := builder.NewPrefetchingBuildExecutor(
		baseBuildExecutor,
		readInfo,
		directoryFetcher,
		fileReadSemaphore,
		fileSystemAccessCache,
		/* bloomFilterBitsPerElement = */ 10,
		/* bloomFilterMaximumSizeBytes = */ 1000,
		/* logFileSystemAccessProfile = */ false,
		mock.NewMockProtoPutter(ctrl),
	)

	filePool := mock.NewMockFilePool(ctrl)
	baseMonitor := mock.NewMockUnreadDirectoryMonitor(ctrl)
	digestFunction := digest.MustNewFunction("hello", remoteexecution.DigestFunction_MD5)
	executionStateUpdates := make(chan<- *remoteworker.CurrentState_Executing)

	defaultInputRootResourceUsage, err := anypb.New(&resourceusage.InputRootResourceUsage{
		DirectoriesResolved: 1,
		DirectoriesRead:     0,
		FilesRead:           0,
	})
	require.NoError(t, err)

	// CDC parameters that make a 1 MiB blob multi-chunk
	// (1 MiB >= 2 * 256 KiB), matching the bug report.
	cdcParametersFetcher.EXPECT().
		FetchCDCParameters(gomock.Any(), gomock.Any()).
		Return(&remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 256 << 10, HorizonSizeBytes: 8 * 256 << 10}, nil).
		AnyTimes()

	// Any FSAC profile whose Bloom filter matches every path, so
	// the input root file is prefetched.
	anyMatchProfile := &fsac.FileSystemAccessProfile{
		BloomFilter:              []byte{0xff},
		BloomFilterHashFunctions: 1,
	}

	exampleRequest := &remoteworker.DesiredState_Executing{
		Action: &remoteexecution.Action{
			CommandDigest: &remoteexecution.Digest{
				Hash:      "e72499b7c6de12b7ad046541f6de8beb",
				SizeBytes: 123,
			},
			InputRootDigest: &remoteexecution.Digest{
				Hash:      "095afbd64b6358665546558583c64d38",
				SizeBytes: 456,
			},
			Platform: &remoteexecution.Platform{
				Properties: []*remoteexecution.Platform_Property{
					{Name: "os", Value: "linux"},
				},
			},
		},
	}
	exampleReducedActionDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "8f4c066b7911c44acae9e11f42889828", 53)

	// Build a real multi-chunk file blob: 1 MiB split into two 512 KiB
	// chunks with real digests computed under digestFunction.
	chunk0Data := make([]byte, 524288)
	for i := range chunk0Data {
		chunk0Data[i] = byte(i)
	}
	chunk1Data := make([]byte, 524288)
	for i := range chunk1Data {
		chunk1Data[i] = byte(0xff - i)
	}
	chunk0Gen := digestFunction.NewGenerator(int64(len(chunk0Data)))
	_, err = chunk0Gen.Write(chunk0Data)
	require.NoError(t, err)
	chunk0Digest := chunk0Gen.Sum()
	chunk1Gen := digestFunction.NewGenerator(int64(len(chunk1Data)))
	_, err = chunk1Gen.Write(chunk1Data)
	require.NoError(t, err)
	chunk1Digest := chunk1Gen.Sum()
	mapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk0Digest, chunk1Digest}, 1048576, true)
	require.NoError(t, err)

	// File digest (the blob being prefetched). The prefetcher reads a
	// single byte at offset 0; ReadBlobAt only needs chunk0 to be
	// readable in the chunk-present cases.
	fileData := append(append([]byte{}, chunk0Data...), chunk1Data...)
	fileGen := digestFunction.NewGenerator(int64(len(fileData)))
	_, err = fileGen.Write(fileData)
	require.NoError(t, err)
	fileDigest := fileGen.Sum()

	fileByteStreamSubject := digest.NewInstanceNamePatcher(fileDigest.GetInstanceName(), digest.EmptyInstanceName).
		PatchDigest(fileDigest).
		GetByteStreamReadPath(remoteexecution.Compressor_IDENTITY)

	// expectBaseExecutorBlocks has the base build executor block on
	// the errgroup-shared context (so the prefetch error
	// deterministically wins) and return a transient Canceled
	// response, which the prefetch error overrides.
	expectBaseExecutorBlocks := func() {
		baseBuildExecutor.EXPECT().Execute(
			gomock.Any(),
			filePool,
			gomock.Any(),
			digestFunction,
			testutil.EqProto(t, exampleRequest),
			executionStateUpdates,
		).DoAndReturn(func(ctx context.Context, filePool pool.FilePool, monitor access.UnreadDirectoryMonitor, digestFunction digest.Function, request *remoteworker.DesiredState_Executing, executionStateUpdates chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
			<-ctx.Done()
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			return &remoteexecution.ExecuteResponse{
				Result: &remoteexecution.ActionResult{
					ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{},
				},
				Status: status.New(codes.Canceled, "Execution cancelled").Proto(),
			}
		})
	}

	expectInputRootDirectory := func() {
		fileSystemAccessCache.EXPECT().Get(gomock.Any(), exampleReducedActionDigest).Return(anyMatchProfile, nil)
		directoryFetcher.EXPECT().GetDirectory(gomock.Any(), digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "095afbd64b6358665546558583c64d38", 456)).
			Return(&remoteexecution.Directory{
				Files: []*remoteexecution.FileNode{
					{
						Name:   "hello.txt",
						Digest: fileDigest.GetProto(),
					},
				},
			}, nil)
	}

	t.Run("MultiChunkMappingMissing_ConvertsToFailedPreconditionWithFileDigest", func(t *testing.T) {
		// Case A from the bug report: the chunk mapping is missing,
		// so cas.ReadBlobAt's FetchChunkMapping returns NOT_FOUND
		// before any chunk is read. Before the fix this escaped as a
		// bare NOT_FOUND with no details; after the fix it MUST become
		// FAILED_PRECONDITION naming the file digest.
		expectBaseExecutorBlocks()
		expectInputRootDirectory()
		chunkMappingStorage.EXPECT().Get(gomock.Any(), fileDigest).
			Return(chunk.Mapping{}, status.Error(codes.NotFound, "Blob not found"))

		expectedStatus, err := status.New(codes.FailedPrecondition, "Failed to prefetch file \"hello.txt\": Could not fetch chunk mapping: Blob not found").WithDetails(&errdetails.PreconditionFailure{
			Violations: []*errdetails.PreconditionFailure_Violation{
				{
					Type:    "MISSING",
					Subject: fileByteStreamSubject,
				},
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(
			t,
			&remoteexecution.ExecuteResponse{
				Result: &remoteexecution.ActionResult{
					ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{
						AuxiliaryMetadata: []*anypb.Any{defaultInputRootResourceUsage},
					},
				},
				Status: expectedStatus.Proto(),
			},
			buildExecutor.Execute(
				ctx,
				filePool,
				baseMonitor,
				digestFunction,
				exampleRequest,
				executionStateUpdates,
			),
		)
	})

	t.Run("MultiChunkChunkMissing_ConvertsToFailedPreconditionWithFileDigestNotChunkDigest", func(t *testing.T) {
		// Case B from the bug report: the chunk mapping is present
		// but chunk0 is missing. Before the fix the chunk-level
		// wrapper produced a FAILED_PRECONDITION whose Subject was
		// the chunk digest; after the fix it MUST be the file digest.
		expectBaseExecutorBlocks()
		expectInputRootDirectory()
		chunkMappingStorage.EXPECT().Get(gomock.Any(), fileDigest).Return(mapping, nil)
		// ReadBlobAt reads chunk0 first (offset 0). It is missing.
		chunkStorage.EXPECT().Get(gomock.Any(), chunk0Digest).
			Return(nil, status.Error(codes.NotFound, "Blob not found"))

		expectedStatus, err := status.New(codes.FailedPrecondition, "Failed to prefetch file \"hello.txt\": Could not fetch chunk: Blob not found").WithDetails(&errdetails.PreconditionFailure{
			Violations: []*errdetails.PreconditionFailure_Violation{
				{
					Type:    "MISSING",
					Subject: fileByteStreamSubject,
				},
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(
			t,
			&remoteexecution.ExecuteResponse{
				Result: &remoteexecution.ActionResult{
					ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{
						AuxiliaryMetadata: []*anypb.Any{defaultInputRootResourceUsage},
					},
				},
				Status: expectedStatus.Proto(),
			},
			buildExecutor.Execute(
				ctx,
				filePool,
				baseMonitor,
				digestFunction,
				exampleRequest,
				executionStateUpdates,
			),
		)
	})

	t.Run("HappyPath_PrefetchSucceeds_NoFailedPrecondition", func(t *testing.T) {
		// Procedure D: no eviction. The prefetch reads the first byte
		// of chunk0 successfully. The base executor completes
		// normally; the response is preserved (no
		// FAILED_PRECONDITION), confirming G5/G8 did not break
		// normal execution.
		//
		// To make the read deterministically complete before the
		// build returns success, the base executor blocks on
		// prefetchDone, which chunkStorage.Get closes.
		prefetchDone := make(chan struct{})
		baseBuildExecutor.EXPECT().Execute(
			gomock.Any(),
			filePool,
			gomock.Any(),
			digestFunction,
			testutil.EqProto(t, exampleRequest),
			executionStateUpdates,
		).DoAndReturn(func(ctx context.Context, filePool pool.FilePool, monitor access.UnreadDirectoryMonitor, digestFunction digest.Function, request *remoteworker.DesiredState_Executing, executionStateUpdates chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
			<-prefetchDone
			return &remoteexecution.ExecuteResponse{
				Result: &remoteexecution.ActionResult{
					ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{},
					ExitCode:          0,
				},
			}
		})
		expectInputRootDirectory()
		chunkMappingStorage.EXPECT().Get(gomock.Any(), fileDigest).Return(mapping, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), chunk0Digest).DoAndReturn(func(_ context.Context, _ digest.Digest) (*chunk.Chunk, error) {
			close(prefetchDone)
			return chunk.NewChunk(chunk0Data), nil
		})
		// The FSAC profile differs from the observed (empty) one, so
		// a Put is attempted; let it succeed.
		fileSystemAccessCache.EXPECT().Put(gomock.Any(), exampleReducedActionDigest, gomock.Any()).Return(nil)

		response := buildExecutor.Execute(
			ctx,
			filePool,
			baseMonitor,
			digestFunction,
			exampleRequest,
			executionStateUpdates,
		)
		require.Nil(t, response.Status, "expected no status on happy path")
		require.Equal(t, int32(0), response.Result.ExitCode)
	})
}

package builder_test

import (
	"context"
	"io"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newPersistentWorkerTestReadInfo provides read access to blobs that are
// kept in memory. All of them are small enough to consist of one chunk.
func newPersistentWorkerTestReadInfo(ctrl *gomock.Controller, get func(digest.Digest) ([]byte, bool)) cas.ReadInfo {
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	chunkBytesReader.EXPECT().Read(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, blobDigest digest.Digest) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if contents, ok := get(blobDigest); ok {
			return contents, nil
		}
		return nil, status.Error(codes.NotFound, "Missing blob")
	}).AnyTimes()
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), gomock.Any()).Return(&remoteexecution.RepMaxCdcParams{
		MinChunkSizeBytes: 1 << 30,
	}, nil).AnyTimes()
	chunkMappingFetcher := mock.NewMockMappingFetcher(ctrl)
	chunkMappingFetcher.EXPECT().FetchChunkMapping(gomock.Any(), gomock.Any()).
		Return(chunk.Mapping{}, status.Error(codes.NotFound, "Missing chunk mapping")).AnyTimes()
	return cas.ReadInfo{
		ChunkBytesReader:     chunkBytesReader,
		ChunkMappingFetcher:  chunkMappingFetcher,
		CDCParametersFetcher: cdcParametersFetcher,
	}
}

// readPersistentWorkerTestBlob consumes a file provided to a BlobUploader.
func readPersistentWorkerTestBlob(digestFunction digest.Function, blob filesystem.FileReader) (digest.Digest, []byte, error) {
	defer blob.Close()
	sizeBytes, err := blob.Len()
	if err != nil {
		return digest.BadDigest, nil, err
	}
	contents, err := io.ReadAll(io.NewSectionReader(blob, 0, sizeBytes))
	if err != nil {
		return digest.BadDigest, nil, err
	}
	generator := digestFunction.NewGenerator(sizeBytes)
	if _, err := generator.Write(contents); err != nil {
		return digest.BadDigest, nil, err
	}
	return generator.Sum(), contents, nil
}

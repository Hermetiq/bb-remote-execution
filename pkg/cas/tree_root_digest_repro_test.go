package cas_test

import (
	"context"
	"fmt"
	"io"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	bb_cas "github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// This file is a regression test for the "Tree root directory returned
// without blob digest verification" bug in
// casDirectoryFetcher.GetTreeRootDirectory.
//
// A Tree stored as a single chunk is self-authenticating: its digest is
// the key under which it is stored in the Chunk Storage, so the bytes
// cannot silently mismatch. A Tree stored as multiple chunks is not:
// its chunks are described by a Chunk Mapping that is stored under the
// blob digest in the separate Chunk Mapping Storage, and that mapping
// is not self-authenticating.
//
// bb-storage's validatingMappingReader only verifies the recomposed
// blob against its digest once the final chunk of the mapping has been
// fetched, i.e. once the stream has been consumed to EOF. The original
// CDC-aware implementation of GetTreeRootDirectory aborted the stream as
// soon as the root Directory field was parsed (via errTargetFound) and
// never drained the remainder, so the final-chunk digest check never
// ran and an arbitrary, digest-unverified Directory was returned (and
// then cached by cachingDirectoryFetcher under IsTreeRoot=true).
//
// These tests build real multi-chunk Trees through bb_cas.NewReaderPutter
// and read them back through bb_cas.NewStorageBackedStreamReader, then
// swap the chunk mapping stored under a good Tree's digest to point at
// an "evil" Tree's chunks. The fix ensures GetTreeRootDirectory surfaces
// the digest mismatch instead of returning the evil root silently.

// makeMultiChunkTree returns a Tree whose serialized form spans multiple
// chunks under smallParams (MinChunkSizeBytes = 64), while keeping the
// root Directory small enough to be fully contained in the first chunk.
// This is exactly the layout that exposes the bug: the root can be
// parsed from the first chunk without ever fetching the final chunk that
// triggers validatingMappingReader's digest check.
func makeMultiChunkTree(rootFileName string) *remoteexecution.Tree {
	root := &remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{{
			Name: rootFileName,
			Digest: &remoteexecution.Digest{
				Hash:      "0000000000000000000000000000000000000000000000000000000000000000",
				SizeBytes: 1,
			},
		}},
	}
	tree := &remoteexecution.Tree{Root: root}
	// Inflate the Tree with children so that it is stored as multiple
	// chunks, while the root itself stays small.
	for i := 0; i < 30; i++ {
		tree.Children = append(tree.Children, &remoteexecution.Directory{
			Files: []*remoteexecution.FileNode{{
				Name: fmt.Sprintf("%s-padding-padding-padding-%02d", rootFileName, i),
				Digest: &remoteexecution.Digest{
					Hash:      "1111111111111111111111111111111111111111111111111111111111111111",
					SizeBytes: 1,
				},
			}},
		})
	}
	return tree
}

// swapChunkMapping overwrites the chunk mapping stored under `target`
// with the chunk mapping stored under `source`, simulating a corrupt or
// hostile Chunk Mapping Storage. The mapping is keyed by the blob digest
// and is not self-authenticating, so such a substitution is not caught
// until the recomposed bytes are verified against the digest.
func swapChunkMapping(t *testing.T, store *inMemoryBlobAccess[chunk.Mapping], target, source digest.Digest) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	replacement, ok := store.blobs[source.GetKey(digest.KeyWithInstance)]
	require.True(t, ok, "source chunk mapping must exist")
	store.blobs[target.GetKey(digest.KeyWithInstance)] = replacement
}

func TestGetTreeRootDirectoryVerifiesBlobDigest(t *testing.T) {
	ctx := context.Background()
	params := smallParams

	goodTree := makeMultiChunkTree("good.txt")
	evilTree := makeMultiChunkTree("evil.txt")
	goodBytes, err := proto.Marshal(goodTree)
	require.NoError(t, err)
	evilBytes, err := proto.Marshal(evilTree)
	require.NoError(t, err)
	require.NotEqual(t, goodBytes, evilBytes, "good and evil Trees must differ")

	chunkStorage := newInMemoryBlobAccess[*chunk.Chunk]()
	chunkMappingStorage := newInMemoryBlobAccess[chunk.Mapping]()
	putter := bb_cas.NewReaderPutter(chunkStorage, chunkMappingStorage)

	goodDigest := writeBlob(ctx, t, putter, params, goodBytes)
	evilDigest := writeBlob(ctx, t, putter, params, evilBytes)

	// Both Trees must be stored as multiple chunks. Single chunk Trees
	// are self-authenticating (the blob digest is the storage key) and
	// are unaffected by the bug.
	require.False(t, bb_cas.IsSingleChunk(params, goodDigest), "good Tree must be multi-chunk")
	require.False(t, bb_cas.IsSingleChunk(params, evilDigest), "evil Tree must be multi-chunk")

	fetcher := &swappableCDCParametersFetcher{params: params}
	streamReader := bb_cas.NewStorageBackedStreamReader(bb_cas.ReadInfo{
		ChunkBytesReader:     bb_cas.NewChunkBytesReader(chunkStorage),
		ChunkMappingFetcher:  blobstore.NewBlobAccessMappingFetcher(chunkMappingStorage),
		CDCParametersFetcher: fetcher,
	})
	// GetTreeRootDirectory never uses the directoryReader, so a nil
	// reader is safe here.
	directoryFetcher := cas.NewCASDirectoryFetcher(nil, streamReader, 1<<20, 1<<20)

	// Happy path (no regression): an uncorrupted multi-chunk Tree is read
	// back correctly, root and all, with no spurious digest error.
	t.Run("UncorruptedMultiChunkTree", func(t *testing.T) {
		root, err := directoryFetcher.GetTreeRootDirectory(ctx, goodDigest)
		require.NoError(t, err)
		require.Equal(t, "good.txt", root.GetFiles()[0].GetName())
	})

	// Corrupt the chunk mapping stored under the good Tree's digest so
	// that it points at the evil Tree's chunks. This is exactly what a
	// buggy or malicious Chunk Mapping Storage could do.
	swapChunkMapping(t, chunkMappingStorage, goodDigest, evilDigest)

	// Positive control: reading the corrupted stream to completion
	// detects the digest mismatch, proving the corruption is observable
	// when the stream is fully consumed.
	t.Run("CorruptedMappingDetectableAtEOF", func(t *testing.T) {
		r, err := streamReader.ReadStream(ctx, goodDigest)
		require.NoError(t, err)
		_, err = io.ReadAll(r)
		require.Error(t, err)
		require.Equal(t, codes.Internal, status.Code(err))
		require.Contains(t, err.Error(), "digest mismatch")
	})

	// The fix: GetTreeRootDirectory must surface the digest mismatch
	// instead of returning the evil root silently. Before the fix this
	// succeeded and returned the evil root (files:{name:"evil.txt"}).
	t.Run("CorruptedMappingRejected", func(t *testing.T) {
		root, err := directoryFetcher.GetTreeRootDirectory(ctx, goodDigest)
		require.Error(t, err)
		require.Nil(t, root)
		require.Equal(t, codes.Internal, status.Code(err))
		require.Contains(t, err.Error(), "digest mismatch")
	})
}

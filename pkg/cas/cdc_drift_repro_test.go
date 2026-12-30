package cas_test

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"strconv"
	"sync"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	bb_cas "github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// This file is a regression test for the "CDC drift" bug in which blobs
// become unretrievable after the storage backend's MinChunkSizeBytes
// changes between write and read time.
//
// The single chunk versus chunked layout of a blob is derived from the
// RepMaxCdcParams that are in effect at the time the blob is accessed.
// Those parameters are not persisted alongside the blob. As a result a
// change in MinChunkSizeBytes causes readers to look in the wrong place
// (Chunk Storage for a whole blob digest vs. Chunk Mapping Storage for
// a chunk mapping), returning NotFound for blobs whose bytes are still
// fully present in storage.
//
// The read entry points (ReadBlobAt, GetBytes, GetReader, IntoWriter
// and StreamReader) probe the alternative storage on NotFound so that a
// previously stored blob stays retrievable regardless of the CDC
// parameters advertised at read time. Because digests are content
// addressed the probe is unambiguous.

var (
	// A small minimum chunk size: blobs of at least 128 bytes are stored
	// as multiple chunks.
	smallParams = &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64, HorizonSizeBytes: 512}
	// A large minimum chunk size: blobs below 2 MiB are stored as a
	// single chunk.
	largeParams = &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 1 << 20, HorizonSizeBytes: 2 << 20}
)

// inMemoryBlobAccess is a minimal, thread safe implementation of
// blobstore.BlobAccess that keeps its values in memory. It is used here
// to back the Chunk Storage and the Chunk Mapping Storage with
// independent stores, mirroring how the CAS is decomposed in
// production.
type inMemoryBlobAccess[T any] struct {
	blobstore.NonPrefetchingBlobAccess
	mu    sync.Mutex
	blobs map[string]T
}

func newInMemoryBlobAccess[T any]() *inMemoryBlobAccess[T] {
	return &inMemoryBlobAccess[T]{blobs: map[string]T{}}
}

func (*inMemoryBlobAccess[T]) GetCapabilities(_ context.Context, _ digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return &remoteexecution.ServerCapabilities{}, nil
}

func (b *inMemoryBlobAccess[T]) Get(_ context.Context, d digest.Digest) (T, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.blobs[d.GetKey(digest.KeyWithInstance)]
	if !ok {
		var zero T
		return zero, status.Errorf(codes.NotFound, "Blob %s is not present in storage", d.String())
	}
	return v, nil
}

func (b *inMemoryBlobAccess[T]) Put(_ context.Context, d digest.Digest, v T) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Only store the value if no value is present yet, matching the
	// idempotent semantics of a content addressed store.
	if _, ok := b.blobs[d.GetKey(digest.KeyWithInstance)]; !ok {
		b.blobs[d.GetKey(digest.KeyWithInstance)] = v
	}
	return nil
}

func (b *inMemoryBlobAccess[T]) FindMissing(_ context.Context, digests digest.Set) (digest.Set, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	missing := digest.NewSetBuilder(digests.Length())
	for _, d := range digests.Items() {
		if _, ok := b.blobs[d.GetKey(digest.KeyWithInstance)]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

// contains reports whether a digest has been stored. It is a test helper
// used to assert which storage layout a blob was written in.
func (b *inMemoryBlobAccess[T]) contains(d digest.Digest) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.blobs[d.GetKey(digest.KeyWithInstance)]
	return ok
}

// swappableCDCParametersFetcher is a CDCParametersFetcher whose
// returned parameters can be swapped between the write and the read
// phase of a test. This simulates an operator changing
// MinChunkSizeBytes on the storage backend.
type swappableCDCParametersFetcher struct {
	mu     sync.Mutex
	params *remoteexecution.RepMaxCdcParams
}

func (f *swappableCDCParametersFetcher) FetchCDCParameters(_ context.Context, _ digest.InstanceName) (*remoteexecution.RepMaxCdcParams, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Return a copy so callers cannot mutate the test state.
	p := *f.params
	return &p, nil
}

func (f *swappableCDCParametersFetcher) set(params *remoteexecution.RepMaxCdcParams) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.params = params
}

// staticErrorMappingFetcher is a chunk.MappingFetcher that always
// returns the same error. It is used to verify that non NotFound
// errors do not trigger the layout fallback.
type staticErrorMappingFetcher struct {
	err error
}

func (f *staticErrorMappingFetcher) FetchChunkMapping(_ context.Context, _ digest.Digest) (chunk.Mapping, error) {
	return chunk.Mapping{}, f.err
}

// trivialRefusingMappingFetcher is a chunk.MappingFetcher that behaves
// like a gRPC client of bb_storage. The server consults the Chunk
// Mapping Storage for every blob. When the blob is small enough to be
// stored as a single chunk under the server's current CDC parameters
// and no mapping is present, the server returns Unimplemented. This
// models the fixed server behavior that keeps pre-existing mappings
// reachable after MinChunkSizeBytes is raised (CDC parameter drift).
type trivialRefusingMappingFetcher struct {
	chunk.MappingFetcher
	serverParams *remoteexecution.RepMaxCdcParams
}

func (f *trivialRefusingMappingFetcher) FetchChunkMapping(ctx context.Context, d digest.Digest) (chunk.Mapping, error) {
	mapping, err := f.MappingFetcher.FetchChunkMapping(ctx, d)
	if err == nil {
		return mapping, nil
	}
	if bb_cas.IsSingleChunk(f.serverParams, d) && status.Code(err) == codes.NotFound {
		return chunk.Mapping{}, status.Error(codes.Unimplemented, "This server does not implement trivial GetChunkMappings")
	}
	return mapping, err
}

func makeData(size, seed int) []byte {
	data := make([]byte, size)
	rng := rand.New(rand.NewSource(int64(seed)))
	rng.Read(data)
	return data
}

func computeBlobDigest(t *testing.T, data []byte) digest.Digest {
	t.Helper()
	digestFunction := digest.MustNewFunction("default", remoteexecution.DigestFunction_SHA256)
	generator := digestFunction.NewGenerator(int64(len(data)))
	_, err := generator.Write(data)
	require.NoError(t, err)
	return generator.Sum()
}

// writeBlob stores data using the real ReaderPutter, acting under the
// provided CDC parameters. It returns the blob digest.
func writeBlob(ctx context.Context, t *testing.T, putter bb_cas.ReaderPutter, params *remoteexecution.RepMaxCdcParams, data []byte) digest.Digest {
	t.Helper()
	d := computeBlobDigest(t, data)
	require.NoError(t, putter.PutReaderAt(ctx, d, bytes.NewReader(data), params))
	return d
}

func TestCdcDriftDoesNotBreakReads(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name        string
		writeParams *remoteexecution.RepMaxCdcParams
		readParams  *remoteexecution.RepMaxCdcParams
		sizes       []int
	}{
		{
			name:        "SameSmallParameters",
			writeParams: smallParams,
			readParams:  smallParams,
			sizes:       []int{10, 200, 5000},
		},
		{
			name:        "SameLargeParameters",
			writeParams: largeParams,
			readParams:  largeParams,
			sizes:       []int{10, 200, 3 << 20},
		},
		{
			// MinChunkSizeBytes is raised after the write: blobs that
			// were stored as multiple chunks are now reported as single
			// chunk blobs by the read parameters.
			name:        "MinChunkSizeBytesIncreased",
			writeParams: smallParams,
			readParams:  largeParams,
			sizes:       []int{10, 200, 5000},
		},
		{
			// MinChunkSizeBytes is lowered after the write: blobs that
			// were stored as a single chunk are now reported as multiple
			// chunk blobs by the read parameters.
			name:        "MinChunkSizeBytesDecreased",
			writeParams: largeParams,
			readParams:  smallParams,
			sizes:       []int{10, 200, 5000},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, size := range tc.sizes {
				t.Run(strconv.Itoa(size)+"B", func(t *testing.T) {
					chunkStorage := newInMemoryBlobAccess[*chunk.Chunk]()
					chunkMappingStorage := newInMemoryBlobAccess[chunk.Mapping]()

					// Write the blob using the write time parameters.
					fetcher := &swappableCDCParametersFetcher{params: tc.writeParams}
					putter := bb_cas.NewReaderPutter(chunkStorage, chunkMappingStorage)
					data := makeData(size, size)
					d := writeBlob(ctx, t, putter, tc.writeParams, data)

					// Sanity check: the blob was laid out as predicted by
					// the write time parameters. This guards against the
					// test passing for the wrong reason, e.g. the CDC
					// chunker producing a single chunk for a size that is
					// expected to be chunked.
					if bb_cas.IsSingleChunk(tc.writeParams, d) {
						require.True(t, chunkStorage.contains(d), "single chunk blob should be stored in Chunk Storage")
						require.False(t, chunkMappingStorage.contains(d), "single chunk blob should not have a chunk mapping")
					} else {
						require.False(t, chunkStorage.contains(d), "chunked blob should not be stored in Chunk Storage under its blob digest")
						require.True(t, chunkMappingStorage.contains(d), "chunked blob should have a chunk mapping")
					}

					// Switch to the read time parameters and read the
					// blob through every read entry point. The data must
					// round trip byte for byte.
					fetcher.set(tc.readParams)
					chunkBytesReader := bb_cas.NewChunkBytesReader(chunkStorage)
					// Wrap the Chunk Mapping Storage in a fetcher that
					// models the real bb_storage server: it consults the
					// CMS for every blob, refusing with Unimplemented only
					// when a sub-threshold blob has no mapping. This
					// ensures the drift cases exercise the same server
					// behavior that readers observe in production.
					chunkMappingFetcher := &trivialRefusingMappingFetcher{
						MappingFetcher: blobstore.NewBlobAccessMappingFetcher(chunkMappingStorage),
						serverParams:   tc.readParams,
					}

					// GetBytes
					got, err := bb_cas.GetBytes(ctx, chunkBytesReader, chunkMappingFetcher, tc.readParams, d, int64(len(data))+1)
					require.NoError(t, err)
					require.Equal(t, data, got)

					// GetReader
					r, err := bb_cas.GetReader(ctx, chunkBytesReader, chunkMappingFetcher, tc.readParams, d, 0)
					require.NoError(t, err)
					gotReader, err := io.ReadAll(r)
					require.NoError(t, err)
					require.Equal(t, data, gotReader)

					// IntoWriter
					var buf bytes.Buffer
					require.NoError(t, bb_cas.IntoWriter(ctx, chunkBytesReader, chunkMappingFetcher, tc.readParams, d, 0, &buf))
					require.Equal(t, data, buf.Bytes())

					// ReadBlobAt, reading the whole blob in one go.
					readBuf := make([]byte, len(data))
					n, err := bb_cas.ReadBlobAt(ctx, chunkBytesReader, chunkMappingFetcher, tc.readParams, d, readBuf, 0)
					require.NoError(t, err)
					require.Equal(t, len(data), n)
					require.Equal(t, data, readBuf)

					// ReadBlobAt with an offset that leaves suffix
					// unread, verifying random access still works.
					if size > 0 {
						half := size / 2
						suffixBuf := make([]byte, half)
						n, err := bb_cas.ReadBlobAt(ctx, chunkBytesReader, chunkMappingFetcher, tc.readParams, d, suffixBuf, int64(half))
						require.NoError(t, err)
						require.Equal(t, half, n)
						require.Equal(t, data[half:2*half], suffixBuf)
					}

					// StreamReader (validates the blob digest).
					streamReader := bb_cas.NewStorageBackedStreamReader(bb_cas.ReadInfo{
						ChunkBytesReader:     chunkBytesReader,
						ChunkMappingFetcher:  chunkMappingFetcher,
						CDCParametersFetcher: fetcher,
					})
					sr, err := streamReader.ReadStream(ctx, d)
					require.NoError(t, err)
					gotStream, err := io.ReadAll(sr)
					require.NoError(t, err)
					require.Equal(t, data, gotStream)
				})
			}
		})
	}
}

// TestCdcReadsReturnNotFoundForGenuinelyAbsentBlobs verifies that the
// fallback does not mask genuine absence. A blob that was never written
// must still be reported as NotFound, both when the read parameters
// suggest a single chunk layout and when they suggest a chunked layout.
// In both cases the reader probes both storages before concluding the
// blob is absent.
func TestCdcReadsReturnNotFoundForGenuinelyAbsentBlobs(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		params *remoteexecution.RepMaxCdcParams
		size   int
	}{
		{name: "SingleChunk/Small", params: smallParams, size: 10},
		{name: "Chunked/Small", params: smallParams, size: 5000},
		{name: "SingleChunk/Large", params: largeParams, size: 10},
		{name: "Chunked/Large", params: largeParams, size: 3 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunkStorage := newInMemoryBlobAccess[*chunk.Chunk]()
			chunkMappingStorage := newInMemoryBlobAccess[chunk.Mapping]()
			chunkBytesReader := bb_cas.NewChunkBytesReader(chunkStorage)
			chunkMappingFetcher := blobstore.NewBlobAccessMappingFetcher(chunkMappingStorage)

			data := makeData(tc.size, tc.size)
			d := computeBlobDigest(t, data)

			_, err := bb_cas.GetBytes(ctx, chunkBytesReader, chunkMappingFetcher, tc.params, d, int64(tc.size)+1)
			require.Equal(t, codes.NotFound, status.Code(err), "GetBytes should return NotFound for an absent blob")

			_, err = bb_cas.GetReader(ctx, chunkBytesReader, chunkMappingFetcher, tc.params, d, 0)
			require.Equal(t, codes.NotFound, status.Code(err), "GetReader should return NotFound for an absent blob")

			var buf bytes.Buffer
			err = bb_cas.IntoWriter(ctx, chunkBytesReader, chunkMappingFetcher, tc.params, d, 0, &buf)
			require.Equal(t, codes.NotFound, status.Code(err), "IntoWriter should return NotFound for an absent blob")

			readBuf := make([]byte, tc.size)
			_, err = bb_cas.ReadBlobAt(ctx, chunkBytesReader, chunkMappingFetcher, tc.params, d, readBuf, 0)
			require.Equal(t, codes.NotFound, status.Code(err), "ReadBlobAt should return NotFound for an absent blob")

			fetcher := &swappableCDCParametersFetcher{params: tc.params}
			streamReader := bb_cas.NewStorageBackedStreamReader(bb_cas.ReadInfo{
				ChunkBytesReader:     chunkBytesReader,
				ChunkMappingFetcher:  chunkMappingFetcher,
				CDCParametersFetcher: fetcher,
			})
			_, err = streamReader.ReadStream(ctx, d)
			require.Equal(t, codes.NotFound, status.Code(err), "ReadStream should return NotFound for an absent blob")
		})
	}
}

// TestCdcFallbackDoesNotMaskNonNotFoundErrors verifies that the read
// entry points only fall back to the alternative storage when the
// primary lookup returns NotFound. A non NotFound error (for example a
// transient Unavailable from the backend) must be propagated as is,
// even when the blob is present in the other storage. Falling back in
// that case would mask a real backend problem and could surface stale
// data.
func TestCdcFallbackDoesNotMaskNonNotFoundErrors(t *testing.T) {
	ctx := context.Background()
	// Use parameters under which the blob is chunked, so the chunked
	// branch is taken and the chunk mapping is fetched.
	params := smallParams
	data := makeData(5000, 5000)
	d := computeBlobDigest(t, data)
	require.True(t, !bb_cas.IsSingleChunk(params, d), "test assumes a chunked blob")

	// The blob is present as a single chunk in the Chunk Storage. The
	// fallback would find it if it were attempted.
	chunkStorage := newInMemoryBlobAccess[*chunk.Chunk]()
	require.NoError(t, chunkStorage.Put(ctx, d, chunk.NewChunk(append([]byte(nil), data...))))
	chunkBytesReader := bb_cas.NewChunkBytesReader(chunkStorage)

	mappingUnavailable := status.Error(codes.Unavailable, "Mapping backend offline")
	chunkMappingFetcher := &staticErrorMappingFetcher{err: mappingUnavailable}

	// GetBytes propagates the wrapped Unavailable error instead of
	// returning the bytes that are present as a single chunk.
	_, err := bb_cas.GetBytes(ctx, chunkBytesReader, chunkMappingFetcher, params, d, int64(len(data))+1)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// GetReader
	_, err = bb_cas.GetReader(ctx, chunkBytesReader, chunkMappingFetcher, params, d, 0)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// IntoWriter
	var buf bytes.Buffer
	err = bb_cas.IntoWriter(ctx, chunkBytesReader, chunkMappingFetcher, params, d, 0, &buf)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Empty(t, buf.Bytes(), "no data must have been written when the mapping fetch failed")

	// ReadBlobAt
	readBuf := make([]byte, len(data))
	_, err = bb_cas.ReadBlobAt(ctx, chunkBytesReader, chunkMappingFetcher, params, d, readBuf, 0)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// StreamReader
	fetcher := &swappableCDCParametersFetcher{params: params}
	streamReader := bb_cas.NewStorageBackedStreamReader(bb_cas.ReadInfo{
		ChunkBytesReader:     chunkBytesReader,
		ChunkMappingFetcher:  chunkMappingFetcher,
		CDCParametersFetcher: fetcher,
	})
	_, err = streamReader.ReadStream(ctx, d)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestCdcReadsFromServerRefusingTrivialChunkMappings verifies that the
// read entry points don't return the Unimplemented error that bb_storage
// yields for chunk mappings of single chunk blobs. Callers only ask for
// a blob to be uploaded again if it is reported as NotFound.
//
// It also verifies the "MinChunkSizeBytes increased" drift recovery
// path: a blob written as multiple chunks under small parameters is
// read back under large parameters. The server (modeled by
// trivialRefusingMappingFetcher) considers the blob sub-threshold, but
// because it consults the Chunk Mapping Storage before refusing, the
// existing mapping is served and the blob stays reachable.
func TestCdcReadsFromServerRefusingTrivialChunkMappings(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		clientParams *remoteexecution.RepMaxCdcParams
		present      bool
		writeChunked bool
		wantCode     codes.Code
	}{
		{name: "Absent", clientParams: largeParams, wantCode: codes.NotFound},
		{name: "AbsentWithDrift", clientParams: smallParams, wantCode: codes.NotFound},
		{name: "PresentWithDrift", clientParams: smallParams, present: true, wantCode: codes.OK},
		{name: "PresentChunkedWithDrift", clientParams: largeParams, writeChunked: true, wantCode: codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := makeData(5000, 5000)
			d := computeBlobDigest(t, data)
			chunkStorage := newInMemoryBlobAccess[*chunk.Chunk]()
			chunkMappingStorage := newInMemoryBlobAccess[chunk.Mapping]()
			if tc.present {
				require.NoError(t, chunkStorage.Put(ctx, d, chunk.NewChunk(append([]byte(nil), data...))))
			}
			if tc.writeChunked {
				// Write the blob as multiple chunks under
				// smallParams, so the chunks land in the Chunk
				// Storage and the mapping in the Chunk Mapping
				// Storage, while the blob digest itself is absent
				// from the Chunk Storage.
				require.False(t, bb_cas.IsSingleChunk(smallParams, d), "test assumes a chunked blob")
				putter := bb_cas.NewReaderPutter(chunkStorage, chunkMappingStorage)
				require.NoError(t, putter.PutReaderAt(ctx, d, bytes.NewReader(data), smallParams))
			}
			chunkBytesReader := bb_cas.NewChunkBytesReader(chunkStorage)
			chunkMappingFetcher := &trivialRefusingMappingFetcher{
				MappingFetcher: blobstore.NewBlobAccessMappingFetcher(chunkMappingStorage),
				serverParams:   largeParams,
			}
			check := func(name string, got []byte, err error) {
				require.Equal(t, tc.wantCode, status.Code(err), "%s: %v", name, err)
				if tc.wantCode == codes.OK {
					require.Equal(t, data, got, name)
				}
			}

			got, err := bb_cas.GetBytes(ctx, chunkBytesReader, chunkMappingFetcher, tc.clientParams, d, int64(len(data)))
			check("GetBytes", got, err)

			r, err := bb_cas.GetReader(ctx, chunkBytesReader, chunkMappingFetcher, tc.clientParams, d, 0)
			got = nil
			if err == nil {
				got, err = io.ReadAll(r)
			}
			check("GetReader", got, err)

			var buf bytes.Buffer
			err = bb_cas.IntoWriter(ctx, chunkBytesReader, chunkMappingFetcher, tc.clientParams, d, 0, &buf)
			check("IntoWriter", buf.Bytes(), err)

			got = make([]byte, len(data))
			_, err = bb_cas.ReadBlobAt(ctx, chunkBytesReader, chunkMappingFetcher, tc.clientParams, d, got, 0)
			check("ReadBlobAt", got, err)

			r, err = bb_cas.NewStorageBackedStreamReader(bb_cas.ReadInfo{
				ChunkBytesReader:     chunkBytesReader,
				ChunkMappingFetcher:  chunkMappingFetcher,
				CDCParametersFetcher: &swappableCDCParametersFetcher{params: tc.clientParams},
			}).ReadStream(ctx, d)
			got = nil
			if err == nil {
				got, err = io.ReadAll(r)
			}
			check("ReadStream", got, err)
		})
	}
}

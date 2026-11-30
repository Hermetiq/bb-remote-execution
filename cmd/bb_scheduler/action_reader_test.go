package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_scheduler"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	blobstore_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	grpc_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/stretchr/testify/require"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type actionReaderClientFactory struct {
	connection grpc.ClientConnInterface
}

func (f actionReaderClientFactory) NewClientFromConfiguration(*grpc_pb.ClientConfiguration, program.Group) (grpc.ClientConnInterface, error) {
	return f.connection, nil
}

// This server deliberately exposes only legacy CAS capabilities.
// Chunk mapping RPCs fail with Unimplemented.
type legacyActionCAS struct {
	remoteexecution.UnimplementedContentAddressableStorageServer
	remoteexecution.UnimplementedCapabilitiesServer
	data              []byte
	readCode          codes.Code
	reads             atomic.Int32
	capabilitiesReads atomic.Int32
}

func (s *legacyActionCAS) BatchReadBlobs(_ context.Context, request *remoteexecution.BatchReadBlobsRequest) (*remoteexecution.BatchReadBlobsResponse, error) {
	s.reads.Add(1)
	if request.InstanceName != "instance" || len(request.Digests) != 1 {
		return nil, status.Error(codes.InvalidArgument, "Unexpected instance or digest count")
	}
	if !slices.Equal(request.AcceptableCompressors, []remoteexecution.Compressor_Value{remoteexecution.Compressor_IDENTITY}) {
		return nil, status.Error(codes.InvalidArgument, "Legacy Action reads must request IDENTITY compression")
	}
	return &remoteexecution.BatchReadBlobsResponse{
		Responses: []*remoteexecution.BatchReadBlobsResponse_Response{{
			Digest: request.Digests[0],
			Data:   s.data,
			Status: status.New(s.readCode, "legacy CAS response").Proto(),
		}},
	}, nil
}

func (s *legacyActionCAS) GetCapabilities(context.Context, *remoteexecution.GetCapabilitiesRequest) (*remoteexecution.ServerCapabilities, error) {
	s.capabilitiesReads.Add(1)
	return &remoteexecution.ServerCapabilities{CacheCapabilities: &remoteexecution.CacheCapabilities{
		DigestFunctions:      []remoteexecution.DigestFunction_Value{remoteexecution.DigestFunction_SHA256},
		SupportedCompressors: []remoteexecution.Compressor_Value{remoteexecution.Compressor_IDENTITY, remoteexecution.Compressor_ZSTD},
	}}, nil
}

func newActionReaderTestFactory(t *testing.T, backend *legacyActionCAS) actionReaderClientFactory {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	remoteexecution.RegisterContentAddressableStorageServer(server, backend)
	remoteexecution.RegisterCapabilitiesServer(server, backend)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	connection, err := grpc.NewClient("passthrough:///legacy-cas",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	return actionReaderClientFactory{connection: connection}
}

func TestLegacyActionReader(t *testing.T) {
	action := &remoteexecution.Action{DoNotCache: true}
	actionBytes, err := proto.Marshal(action)
	require.NoError(t, err)
	wrongBytes := append([]byte(nil), actionBytes...)
	wrongBytes[len(wrongBytes)-1] ^= 1
	for _, tc := range []struct {
		name              string
		digestData        []byte
		serverData        []byte
		readCode          codes.Code
		maxSize           int64
		wantCode          codes.Code
		wantReads         int32
		enableCompression bool
	}{
		{name: "SuccessWithoutCDC", digestData: actionBytes, serverData: actionBytes, maxSize: 1024, wantReads: 1},
		{name: "CompressionConfiguredWithoutCDC", digestData: actionBytes, serverData: actionBytes, maxSize: 1024, wantReads: 1, enableCompression: true},
		{name: "EmptyBlob", maxSize: 1024},
		{name: "NotFound", digestData: actionBytes, readCode: codes.NotFound, maxSize: 1024, wantCode: codes.FailedPrecondition, wantReads: 1},
		{name: "DigestMismatch", digestData: actionBytes, serverData: wrongBytes, maxSize: 1024, wantCode: codes.Internal, wantReads: 1},
		{name: "TooLarge", digestData: actionBytes, serverData: actionBytes, maxSize: 1, wantCode: codes.InvalidArgument},
		{name: "MalformedProto", digestData: []byte{0xff}, serverData: []byte{0xff}, maxSize: 1024, wantCode: codes.Unknown, wantReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &legacyActionCAS{data: tc.serverData, readCode: tc.readCode}
			factory := newActionReaderTestFactory(t, backend)
			// Exercise the JSON field used by the Helm chart and the same
			// deadline/sharding decorators as the existing deployments.
			var configuration bb_scheduler.ApplicationConfiguration
			require.NoError(t, protojson.Unmarshal([]byte(`{
			  "legacyContentAddressableStorage": {
			    "deadlineEnforcing": { "timeout": "5s", "backend": {
			      "sharding": { "shards": { "0": {
			        "weight": 1, "backend": { "grpc": { "client": { "address": "legacy-cas" } } }
			      } } }
			    } }
			  }
			}`), &configuration))
			configuration.MaximumMessageSizeBytes = tc.maxSize
			configuration.LegacyContentAddressableStorage.GetDeadlineEnforcing().GetBackend().GetSharding().GetShards()["0"].GetBackend().GetGrpc().EnableCompression = tc.enableCompression
			original := proto.Clone(&configuration)
			reader, err := newActionReaderFromConfiguration(&configuration, nil, factory)
			require.NoError(t, err)
			require.True(t, proto.Equal(original, &configuration), "constructing legacy storage must not mutate shared configuration")
			d := digest.MustNewDigest("instance", remoteexecution.DigestFunction_SHA256, fmt.Sprintf("%x", sha256.Sum256(tc.digestData)), int64(len(tc.digestData)))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			got, err := reader.Read(ctx, d)
			require.Equal(t, tc.wantCode, status.Code(err), "%v", err)
			require.Equal(t, tc.wantReads, backend.reads.Load())
			require.Zero(t, backend.capabilitiesReads.Load(), "legacy Action reads must not negotiate CDC capabilities")
			if tc.wantCode == codes.OK {
				want := action
				if len(tc.digestData) == 0 {
					want = &remoteexecution.Action{}
				}
				require.True(t, proto.Equal(want, got))
			}
			if tc.wantCode == codes.FailedPrecondition {
				details := status.Convert(err).Details()
				require.Len(t, details, 1)
				failure, ok := details[0].(*errdetails.PreconditionFailure)
				require.True(t, ok)
				require.Len(t, failure.Violations, 1)
				require.Equal(t, "MISSING", failure.Violations[0].Type)
				require.Contains(t, failure.Violations[0].Subject, d.GetHashString())
			}
		})
	}
}

func TestActionReaderStorageModeValidation(t *testing.T) {
	for _, configuration := range []*bb_scheduler.ApplicationConfiguration{
		{},
		{ContentAddressableStorage: &blobstore_pb.ContentAddressableStorageConfiguration{}, LegacyContentAddressableStorage: &blobstore_pb.BlobAccessConfiguration{}},
	} {
		_, err := newActionReaderFromConfiguration(configuration, nil, nil)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.ErrorContains(t, err, "Configure exactly one")
	}
}

func TestActionReaderCDCConfigurationDoesNotFallBackToLegacy(t *testing.T) {
	backend := &legacyActionCAS{}
	factory := newActionReaderTestFactory(t, backend)
	var configuration bb_scheduler.ApplicationConfiguration
	require.NoError(t, protojson.Unmarshal([]byte(`{
	  "maximumMessageSizeBytes": 1024,
	  "contentAddressableStorage": {
	    "chunkStorage": { "grpc": { "client": { "address": "legacy-cas" } } },
	    "chunkMappingStorage": { "grpc": { "client": { "address": "legacy-cas" } } }
	  }
	}`), &configuration))
	reader, err := newActionReaderFromConfiguration(&configuration, nil, factory)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = reader.Read(ctx, digest.MustNewDigest("instance", remoteexecution.DigestFunction_SHA256, fmt.Sprintf("%x", sha256.Sum256([]byte{1})), 1))
	require.Equal(t, codes.Internal, status.Code(err), "CDC mode must still require CDC capabilities")
	require.Zero(t, backend.reads.Load())
	require.EqualValues(t, 1, backend.capabilitiesReads.Load())
}

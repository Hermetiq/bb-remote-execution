package cas

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"

	"google.golang.org/protobuf/proto"
)

type legacyBlobAccessCreator struct {
	configuration.BlobAccessCreator[*chunk.Chunk]
}

// NewLegacyBlobAccessCreator creates a blob access for complete, unchunked
// CAS blobs, retaining the normal storage decorators. Legacy Action reads
// use IDENTITY compression, even if a shared storage configuration enables
// compression: the CS client's compression negotiation requires a CDC
// server. The supplied configuration is not modified.
func NewLegacyBlobAccessCreator(grpcClientFactory bb_grpc.ClientFactory, maximumMessageSizeBytes int) configuration.BlobAccessCreator[*chunk.Chunk] {
	return &legacyBlobAccessCreator{
		BlobAccessCreator: configuration.NewCSBlobAccessCreator(grpcClientFactory, maximumMessageSizeBytes),
	}
}

func (c *legacyBlobAccessCreator) NewCustomBlobAccess(terminationGroup program.Group, config *pb.BlobAccessConfiguration, nestedCreator configuration.NestedBlobAccessCreator[*chunk.Chunk]) (configuration.BlobAccessInfo[*chunk.Chunk], string, error) {
	if grpcConfig := config.GetGrpc(); grpcConfig != nil && grpcConfig.EnableCompression {
		config = proto.Clone(config).(*pb.BlobAccessConfiguration)
		config.GetGrpc().EnableCompression = false
	}
	return c.BlobAccessCreator.NewCustomBlobAccess(terminationGroup, config, nestedCreator)
}

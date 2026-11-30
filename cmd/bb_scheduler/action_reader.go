package main

import (
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_scheduler"
	blobstore_configuration "github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newActionReaderFromConfiguration(configuration *bb_scheduler.ApplicationConfiguration, dependenciesGroup program.Group, grpcClientFactory bb_grpc.ClientFactory) (reader.Reader[*remoteexecution.Action], error) {
	if (configuration.ContentAddressableStorage != nil) == (configuration.LegacyContentAddressableStorage != nil) {
		return nil, status.Error(codes.InvalidArgument, "Configure exactly one of content_addressable_storage and legacy_content_addressable_storage")
	}
	maximumMessageSizeBytes := int(configuration.MaximumMessageSizeBytes)
	if configuration.LegacyContentAddressableStorage != nil {
		info, err := blobstore_configuration.NewBlobAccessFromConfiguration(
			dependenciesGroup,
			configuration.LegacyContentAddressableStorage,
			re_cas.NewLegacyBlobAccessCreator(grpcClientFactory, maximumMessageSizeBytes),
		)
		if err != nil {
			return nil, err
		}
		return re_cas.NewExistencePreconditionReader(re_cas.NewLegacyMessageReader[remoteexecution.Action](
			cas.NewChunkBytesReader(info.BlobAccess),
			maximumMessageSizeBytes,
		)), nil
	}
	info, err := blobstore_configuration.NewCASFromConfiguration(
		dependenciesGroup,
		configuration.ContentAddressableStorage,
		grpcClientFactory,
		maximumMessageSizeBytes,
	)
	if err != nil {
		return nil, err
	}
	return re_cas.NewExistencePreconditionReader(cas.NewMessageReader[remoteexecution.Action](
		info.ReadInfo,
		maximumMessageSizeBytes,
	)), nil
}

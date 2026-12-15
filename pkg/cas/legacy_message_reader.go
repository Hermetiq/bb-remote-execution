package cas

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type legacyMessageReader[T any, TPtr interface {
	*T
	proto.Message
}] struct {
	base                    reader.Reader[[]byte]
	maximumMessageSizeBytes int
}

// NewLegacyMessageReader reads complete protobuf blobs from a legacy CAS.
// The underlying reader must validate the digest of the returned bytes.
// Unlike a CDC message reader, this reader never queries chunk mappings or
// requires the storage server to advertise chunking capabilities.
func NewLegacyMessageReader[T any, TPtr interface {
	*T
	proto.Message
}](base reader.Reader[[]byte], maximumMessageSizeBytes int) reader.Reader[TPtr] {
	return &legacyMessageReader[T, TPtr]{
		base:                    base,
		maximumMessageSizeBytes: maximumMessageSizeBytes,
	}
}

func (r *legacyMessageReader[T, TPtr]) Read(ctx context.Context, d digest.Digest) (TPtr, error) {
	if d.GetSizeBytes() > int64(r.maximumMessageSizeBytes) {
		return nil, status.Errorf(codes.InvalidArgument, "Digest size of %d bytes exceeds maximum size of %d bytes", d.GetSizeBytes(), r.maximumMessageSizeBytes)
	}
	message := TPtr(new(T))
	if d.GetSizeBytes() == 0 {
		// REv2 defines the empty blob as always present.
		return message, nil
	}
	data, err := r.base.Read(ctx, d)
	if err != nil {
		return nil, err
	}
	if len(data) > r.maximumMessageSizeBytes {
		return nil, status.Errorf(codes.InvalidArgument, "Message size of %d bytes exceeds maximum size of %d bytes", len(data), r.maximumMessageSizeBytes)
	}
	if err := proto.Unmarshal(data, message); err != nil {
		return nil, util.StatusWrap(err, "Failed to unmarshal message")
	}
	return message, nil
}

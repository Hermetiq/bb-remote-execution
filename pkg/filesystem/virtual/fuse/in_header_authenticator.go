//go:build freebsd || linux
// +build freebsd linux

package fuse

import (
	"context"
	"log"

	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type inHeaderAuthenticator struct {
	metadataExtractor *jmespath.Expression
}

// NewInHeaderAuthenticator creates an Authenticator that obtains
// authentication metadata from an incoming FUSE request by inspecting
// the "fuse_in_header" structure that's provided by the kernel. This
// structure contains the user ID, group ID and process ID of the
// calling process.
func NewInHeaderAuthenticator(metadataExtractor *jmespath.Expression) Authenticator {
	return &inHeaderAuthenticator{
		metadataExtractor: metadataExtractor,
	}
}

func (a *inHeaderAuthenticator) Authenticate(ctx context.Context, caller *fuse.Caller) (context.Context, fuse.Status) {
	raw, err := a.metadataExtractor.Search(map[string]any{
		// The configuration proto documents the expression input as JSON
		// numbers, which decode to float64. Test vector validation also
		// evaluates against float64. Supplying the native uint32 fields
		// would make go-jmespath's comparators (==, <, >, ...) silently
		// return nil or compare the wrong Go types, diverging from
		// startup validation.
		"uid": float64(caller.Uid),
		"gid": float64(caller.Gid),
		"pid": float64(caller.Pid),
	})
	if err != nil {
		log.Print("Failed to perform authentication metadata extraction: ", err)
		return nil, fuse.EIO
	}
	authenticationMetadata, err := auth.NewAuthenticationMetadataFromRaw(raw)
	if err != nil {
		log.Print("Failed to create authentication metadata: ", err)
		return nil, fuse.EIO
	}
	return auth.NewContextWithAuthenticationMetadata(ctx, authenticationMetadata), fuse.OK
}

//go:build freebsd || linux
// +build freebsd linux

package fuse_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/fuse"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	go_fuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"
)

func TestInHeaderAuthenticator(t *testing.T) {
	authenticator := fuse.NewInHeaderAuthenticator(jmespath.MustCompile("{\"public\": @}"))

	ctxWithMetadata, s := authenticator.Authenticate(context.Background(), &go_fuse.Caller{
		Owner: go_fuse.Owner{
			Uid: 1000,
			Gid: 100,
		},
		Pid: 10847,
	})
	require.Equal(t, go_fuse.OK, s)
	require.Equal(t, map[string]any{
		"public": map[string]any{
			"uid": 1000.0,
			"gid": 100.0,
			"pid": 10847.0,
		},
	}, auth.AuthenticationMetadataFromContext(ctxWithMetadata).GetRaw())
}

// TestInHeaderAuthenticator_UIDComparisons verifies that JMESPath
// comparison operators against the kernel credentials behave at runtime
// exactly as they do during startup test-vector validation.
//
// The configuration proto documents the expression input as JSON numbers
// (uid/gid/pid of type number), which decode to float64 via structpb.
// go-jmespath's comparators are type-sensitive: ordering operators (<, >,
// <=, >=) only operate on float64 and silently return nil otherwise, while
// == and != use reflect.DeepEqual and thus compare the wrong Go types when
// fed the native uint32 caller fields. These tests would fail or yield EIO
// if the authenticator passed uint32 instead of float64.
func TestInHeaderAuthenticator_UIDComparisons(t *testing.T) {
	t.Run("Ordering", func(t *testing.T) {
		authenticator := fuse.NewInHeaderAuthenticator(
			jmespath.MustCompile("{\"public\": {\"is_worker\": uid < `2000`}}"),
		)
		ctxWithMetadata, s := authenticator.Authenticate(context.Background(), &go_fuse.Caller{
			Owner: go_fuse.Owner{Uid: 1000, Gid: 100},
			Pid:   10847,
		})
		require.Equal(t, go_fuse.OK, s)
		require.Equal(t, map[string]any{
			"public": map[string]any{
				"is_worker": true,
			},
		}, auth.AuthenticationMetadataFromContext(ctxWithMetadata).GetRaw())
	})

	t.Run("Equality", func(t *testing.T) {
		authenticator := fuse.NewInHeaderAuthenticator(
			jmespath.MustCompile("{\"public\": {\"matches\": uid == `1000`}}"),
		)
		ctxWithMetadata, s := authenticator.Authenticate(context.Background(), &go_fuse.Caller{
			Owner: go_fuse.Owner{Uid: 1000, Gid: 100},
			Pid:   10847,
		})
		require.Equal(t, go_fuse.OK, s)
		require.Equal(t, map[string]any{
			"public": map[string]any{
				"matches": true,
			},
		}, auth.AuthenticationMetadataFromContext(ctxWithMetadata).GetRaw())
	})

	t.Run("GidAndPidComparisons", func(t *testing.T) {
		// gid and pid are uint32 fields as well; comparisons against
		// them must also agree with test-vector validation.
		authenticator := fuse.NewInHeaderAuthenticator(
			jmespath.MustCompile("{\"public\": {\"low_gid\": gid < `1000`, \"is_init\": pid == `1`}}"),
		)
		ctxWithMetadata, s := authenticator.Authenticate(context.Background(), &go_fuse.Caller{
			Owner: go_fuse.Owner{Uid: 1000, Gid: 100},
			Pid:   1,
		})
		require.Equal(t, go_fuse.OK, s)
		require.Equal(t, map[string]any{
			"public": map[string]any{
				"low_gid": true,
				"is_init": true,
			},
		}, auth.AuthenticationMetadataFromContext(ctxWithMetadata).GetRaw())
	})

	t.Run("ComparisonResultingInNullMustNotCauseEIO", func(t *testing.T) {
		// With uint32 input, ``uid < `2000` && `{"public":"worker"}` ``
		// evaluates to nil (the ordering comparison returns nil for
		// non-float64 operands, short-circuiting && to nil).
		// auth.NewAuthenticationMetadataFromRaw(nil) then fails, which
		// Authenticate translates to fuse.EIO. With the float64 input
		// the comparison succeeds and valid metadata is produced.
		authenticator := fuse.NewInHeaderAuthenticator(
			jmespath.MustCompile("uid < `2000` && `{\"public\":\"worker\"}`"),
		)
		ctxWithMetadata, s := authenticator.Authenticate(context.Background(), &go_fuse.Caller{
			Owner: go_fuse.Owner{Uid: 1000, Gid: 100},
			Pid:   10847,
		})
		require.Equal(t, go_fuse.OK, s)
		require.Equal(t, map[string]any{
			"public": "worker",
		}, auth.AuthenticationMetadataFromContext(ctxWithMetadata).GetRaw())
	})
}

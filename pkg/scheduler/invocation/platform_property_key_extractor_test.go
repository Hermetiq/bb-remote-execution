package invocation_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/invocation"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/anypb"
)

func TestPlatformPropertyKeyExtractor(t *testing.T) {
	keyExtractor := invocation.NewPlatformPropertyKeyExtractor("persistentWorkerKey")
	tenant1 := digest.MustNewFunction("tenant1", remoteexecution.DigestFunction_SHA256)
	tenant2 := digest.MustNewFunction("tenant2", remoteexecution.DigestFunction_SHA256)
	extractKey := func(digestFunction digest.Function, properties ...*remoteexecution.Platform_Property) invocation.Key {
		key, err := keyExtractor.ExtractKey(
			context.Background(),
			digestFunction,
			&remoteexecution.Action{Platform: &remoteexecution.Platform{Properties: properties}},
			&remoteexecution.RequestMetadata{ToolInvocationId: "9c9e7705-d757-4e57-b0df-58bc69c1cb51"},
		)
		require.NoError(t, err)
		return key
	}

	// Only the property with the provided name should be considered.
	javac := extractKey(
		tenant1,
		&remoteexecution.Platform_Property{Name: "os", Value: "linux"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "javac"},
	)
	id, err := anypb.New(&buildqueuestate.PlatformQueueName{
		InstanceNamePrefix: "tenant1",
		Platform: &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "persistentWorkerKey", Value: "javac"},
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, id, javac.GetID())
	require.Equal(t, javac, extractKey(
		tenant1,
		&remoteexecution.Platform_Property{Name: "os", Value: "freebsd"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "javac"},
	))
	require.NotEqual(t, javac, extractKey(
		tenant1,
		&remoteexecution.Platform_Property{Name: "os", Value: "linux"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "kotlinc"},
	))

	// Tenants that share workers can't reuse each other's processes, even
	// if they use the same tool.
	require.NotEqual(t, javac, extractKey(
		tenant2,
		&remoteexecution.Platform_Property{Name: "os", Value: "linux"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "javac"},
	))

	// Actions without the property should be grouped together.
	ordinary := extractKey(tenant1, &remoteexecution.Platform_Property{Name: "os", Value: "linux"})
	require.NotEqual(t, javac, ordinary)
	withoutPlatform, err := keyExtractor.ExtractKey(context.Background(), tenant2, &remoteexecution.Action{}, nil)
	require.NoError(t, err)
	require.Equal(t, ordinary, withoutPlatform)
}

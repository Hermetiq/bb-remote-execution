package invocation_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/invocation"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/anypb"
)

func TestPlatformPropertyKeyExtractor(t *testing.T) {
	keyExtractor := invocation.NewPlatformPropertyKeyExtractor("persistentWorkerKey")
	extractKey := func(properties ...*remoteexecution.Platform_Property) invocation.Key {
		key, err := keyExtractor.ExtractKey(
			context.Background(),
			&remoteexecution.Action{Platform: &remoteexecution.Platform{Properties: properties}},
			&remoteexecution.RequestMetadata{ToolInvocationId: "9c9e7705-d757-4e57-b0df-58bc69c1cb51"},
		)
		require.NoError(t, err)
		return key
	}

	// Only the property with the provided name should be considered.
	javac := extractKey(
		&remoteexecution.Platform_Property{Name: "os", Value: "linux"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "javac"},
	)
	id, err := anypb.New(&remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "persistentWorkerKey", Value: "javac"},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, id, javac.GetID())
	require.Equal(t, javac, extractKey(
		&remoteexecution.Platform_Property{Name: "os", Value: "freebsd"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "javac"},
	))
	require.NotEqual(t, javac, extractKey(
		&remoteexecution.Platform_Property{Name: "os", Value: "linux"},
		&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: "kotlinc"},
	))

	// Actions without the property should be grouped together.
	ordinary := extractKey(&remoteexecution.Platform_Property{Name: "os", Value: "linux"})
	require.NotEqual(t, javac, ordinary)
	withoutPlatform, err := keyExtractor.ExtractKey(context.Background(), &remoteexecution.Action{}, nil)
	require.NoError(t, err)
	require.Equal(t, ordinary, withoutPlatform)
}

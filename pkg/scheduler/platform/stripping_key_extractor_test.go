package platform_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestStrippingKeyExtractor(t *testing.T) {
	keyExtractor := platform.NewStrippingKeyExtractor(
		platform.ActionKeyExtractor,
		[]string{"persistentWorkerKey", "persistentWorkerProtocol"},
	)
	ctx := context.Background()
	digestFunction := digest.MustNewFunction("hello", remoteexecution.DigestFunction_SHA256)

	// Actions should match workers that don't announce any of the
	// properties that are stripped.
	workerPlatform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "arch", Value: "aarch64"},
			{Name: "os", Value: "linux"},
		},
	}
	expectedKey := platform.MustNewKey("hello", workerPlatform)
	for name, additionalProperties := range map[string][]*remoteexecution.Platform_Property{
		"Unaffected": nil,
		"Key":        {{Name: "persistentWorkerKey", Value: "javac"}},
		"OtherKey":   {{Name: "persistentWorkerKey", Value: "kotlinc"}},
		"KeyAndProtocol": {
			{Name: "persistentWorkerKey", Value: "javac"},
			{Name: "persistentWorkerProtocol", Value: "json"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			action := &remoteexecution.Action{Platform: &remoteexecution.Platform{}}
			action.Platform.Properties = append(action.Platform.Properties, workerPlatform.Properties...)
			action.Platform.Properties = append(action.Platform.Properties, additionalProperties...)
			original := proto.Clone(action)
			key, err := keyExtractor.ExtractKey(ctx, digestFunction, action)
			require.NoError(t, err)
			require.Equal(t, expectedKey, key)

			// The worker should still receive all properties.
			testutil.RequireEqualProto(t, original, action)
		})
	}

	t.Run("OnlyStrippedProperties", func(t *testing.T) {
		key, err := keyExtractor.ExtractKey(ctx, digestFunction, &remoteexecution.Action{
			Platform: &remoteexecution.Platform{
				Properties: []*remoteexecution.Platform_Property{
					{Name: "persistentWorkerKey", Value: "javac"},
				},
			},
		})
		require.NoError(t, err)
		require.Equal(t, platform.MustNewKey("hello", &remoteexecution.Platform{}), key)
	})

	t.Run("NoPlatform", func(t *testing.T) {
		key, err := keyExtractor.ExtractKey(ctx, digestFunction, &remoteexecution.Action{})
		require.NoError(t, err)
		require.Equal(t, platform.MustNewKey("hello", &remoteexecution.Platform{}), key)
	})

	t.Run("InvalidProperties", func(t *testing.T) {
		_, err := keyExtractor.ExtractKey(ctx, digestFunction, &remoteexecution.Action{
			Platform: &remoteexecution.Platform{
				Properties: []*remoteexecution.Platform_Property{
					{Name: "os", Value: "linux"},
					{Name: "arch", Value: "aarch64"},
					{Name: "persistentWorkerKey", Value: "javac"},
				},
			},
		})
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Platform properties are not lexicographically sorted"), err)
	})
}

package routing_test

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Actions that can use a persistent worker have a platform property named
// "persistentWorkerKey". Its value is a hash of the tool, so workers can't
// announce it. This tests that such actions can be sent to workers that
// are dedicated to persistent workers, where every container image has
// workers of its own. Actions that can't use a persistent worker must not
// be affected.
func TestNewActionRouterFromConfigurationPersistentWorkersPerPlatform(t *testing.T) {
	ctx := context.Background()

	simpleRouter := func(platformKeyExtractor *pb.PlatformKeyExtractorConfiguration) *pb.ActionRouterConfiguration {
		return &pb.ActionRouterConfiguration{
			Kind: &pb.ActionRouterConfiguration_Simple{
				Simple: &pb.SimpleActionRouterConfiguration{
					PlatformKeyExtractor: platformKeyExtractor,
					InitialSizeClassAnalyzer: &pb.InitialSizeClassAnalyzerConfiguration{
						DefaultExecutionTimeout: durationpb.New(time.Minute),
						MaximumExecutionTimeout: durationpb.New(time.Hour),
					},
				},
			},
		}
	}
	platformOfAction := &pb.PlatformKeyExtractorConfiguration{
		Kind: &pb.PlatformKeyExtractorConfiguration_Action{Action: &emptypb.Empty{}},
	}
	pool := func(name string) *remoteexecution.Platform {
		return &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{{Name: "pool", Value: name}},
		}
	}
	routerToPool := func(name string) *pb.ActionRouterConfiguration {
		return simpleRouter(&pb.PlatformKeyExtractorConfiguration{
			Kind: &pb.PlatformKeyExtractorConfiguration_Static{Static: pool(name)},
		})
	}
	// The platform properties of an action that requests a container
	// image, and optionally uses a tool as a persistent worker.
	platformOf := func(containerImage, tool, protocol string) *remoteexecution.Platform {
		p := &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "container-image", Value: containerImage},
				{Name: "network", Value: "off"},
			},
		}
		if tool != "" {
			p.Properties = append(p.Properties, &remoteexecution.Platform_Property{
				Name: "persistentWorkerKey", Value: tool,
			})
		}
		if protocol != "" {
			p.Properties = append(p.Properties, &remoteexecution.Platform_Property{
				Name: "persistentWorkerProtocol", Value: protocol,
			})
		}
		return p
	}

	actionRouter, err := routing.NewActionRouterFromConfiguration(&pb.ActionRouterConfiguration{
		Kind: &pb.ActionRouterConfiguration_PlatformPropertyPresence{
			PlatformPropertyPresence: &pb.PlatformPropertyPresenceActionRouterConfiguration{
				PlatformPropertyNames: []string{"persistentWorkerKey", "persistentWorkerProtocol"},
				PresentActionRouter: &pb.ActionRouterConfiguration{
					Kind: &pb.ActionRouterConfiguration_Demultiplexing{
						Demultiplexing: &pb.DemultiplexingActionRouterConfiguration{
							PlatformKeyExtractor: &pb.PlatformKeyExtractorConfiguration{
								Kind: &pb.PlatformKeyExtractorConfiguration_Stripping{
									Stripping: &pb.StrippingPlatformKeyExtractorConfiguration{
										PropertyNames: []string{"persistentWorkerKey", "persistentWorkerProtocol"},
										Base:          platformOfAction,
									},
								},
							},
							Backends: []*pb.DemultiplexingActionRouterConfiguration_Backend{
								{
									Platform:     platformOf("ubuntu22", "", ""),
									ActionRouter: routerToPool("persistent-workers-ubuntu22"),
								},
								{
									Platform:     platformOf("ubuntu24", "", ""),
									ActionRouter: routerToPool("persistent-workers-ubuntu24"),
								},
							},
							DefaultActionRouter: routerToPool("persistent-workers"),
						},
					},
				},
				AbsentActionRouter: simpleRouter(platformOfAction),
			},
		},
	}, nil, nil, nil)
	require.NoError(t, err)

	digestFunction := digest.MustNewFunction("tenant", remoteexecution.DigestFunction_SHA256)
	for name, test := range map[string]struct {
		actionPlatform   *remoteexecution.Platform
		expectedPlatform *remoteexecution.Platform
	}{
		// The container image selects the workers. The tool does not.
		"JavaOnUbuntu22":   {platformOf("ubuntu22", "javac", ""), pool("persistent-workers-ubuntu22")},
		"KotlinOnUbuntu22": {platformOf("ubuntu22", "kotlinc", ""), pool("persistent-workers-ubuntu22")},
		"JavaOnUbuntu24":   {platformOf("ubuntu24", "javac", ""), pool("persistent-workers-ubuntu24")},
		"JavaWithProtocolOnUbuntu22": {
			platformOf("ubuntu22", "javac", "json"),
			pool("persistent-workers-ubuntu22"),
		},
		"JavaWithProtocolOnUbuntu24": {
			platformOf("ubuntu24", "javac", "json"),
			pool("persistent-workers-ubuntu24"),
		},
		"KotlinWithProtocolOnUbuntu24": {
			platformOf("ubuntu24", "kotlinc", "proto"),
			pool("persistent-workers-ubuntu24"),
		},
		// An action that carries persistentWorkerProtocol without
		// persistentWorkerKey should still be sent to a persistent
		// worker pool, as the presence router matches it.
		"ProtocolOnlyOnUbuntu24": {
			platformOf("ubuntu24", "", "json"),
			pool("persistent-workers-ubuntu24"),
		},
		// Container images that don't have workers of their own.
		"JavaOnDebian13": {platformOf("debian13", "javac", ""), pool("persistent-workers")},
		"JavaWithProtocolOnDebian13": {
			platformOf("debian13", "javac", "json"),
			pool("persistent-workers"),
		},
		// Actions that can't use a persistent worker are sent to
		// workers that announce the same platform properties.
		"CxxOnUbuntu22": {platformOf("ubuntu22", "", ""), platformOf("ubuntu22", "", "")},
		"CxxOnUbuntu24": {platformOf("ubuntu24", "", ""), platformOf("ubuntu24", "", "")},
	} {
		t.Run(name, func(t *testing.T) {
			action := &remoteexecution.Action{Platform: test.actionPlatform}
			original := proto.Clone(action)
			routedAction, platformKey, _, _, err := actionRouter.RouteAction(ctx, digestFunction, action, &remoteexecution.RequestMetadata{})
			require.NoError(t, err)
			require.Equal(t, platform.MustNewKey("tenant", test.expectedPlatform), platformKey)

			// The worker needs persistentWorkerKey to determine
			// which persistent worker to use, so the action must be
			// forwarded to it in its original form.
			testutil.RequireEqualProto(t, original, routedAction)
		})
	}
}

package routing_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPlatformPropertyPresenceActionRouter(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	presentActionRouter := mock.NewMockActionRouter(ctrl)
	absentActionRouter := mock.NewMockActionRouter(ctrl)
	actionRouter := routing.NewPlatformPropertyPresenceActionRouter(
		[]string{"persistentWorkerKey", "persistentWorkerProtocol"},
		presentActionRouter,
		absentActionRouter,
	)
	digestFunction := digest.MustNewFunction("tenant", remoteexecution.DigestFunction_SHA256)
	requestMetadata := &remoteexecution.RequestMetadata{ToolInvocationId: "build"}

	for name, test := range map[string]struct {
		platform *remoteexecution.Platform
		expected *mock.MockActionRouter
	}{
		"NoPlatform": {nil, absentActionRouter},
		"OtherProperties": {&remoteexecution.Platform{Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "linux"},
			{Name: "tool", Value: "persistentWorkerKey"},
		}}, absentActionRouter},
		"FirstProperty": {&remoteexecution.Platform{Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "linux"},
			{Name: "persistentWorkerKey", Value: "javac"},
		}}, presentActionRouter},
		"SecondProperty": {&remoteexecution.Platform{Properties: []*remoteexecution.Platform_Property{
			{Name: "persistentWorkerProtocol", Value: "json"},
		}}, presentActionRouter},
	} {
		t.Run(name, func(t *testing.T) {
			// Requests should be forwarded unmodified.
			action := &remoteexecution.Action{Platform: test.platform}
			expectedErr := status.Error(codes.Internal, "Got routed")
			test.expected.EXPECT().RouteAction(ctx, digestFunction, action, requestMetadata).
				Return(nil, platform.Key{}, nil, nil, expectedErr)
			_, _, _, _, err := actionRouter.RouteAction(ctx, digestFunction, action, requestMetadata)
			testutil.RequireEqualStatus(t, expectedErr, err)
		})
	}
}

package scheduler_test

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"

	"go.uber.org/mock/gomock"
)

func linuxPlatformForTesting() *remoteexecution.Platform {
	return &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "linux"},
		},
	}
}

func windowsPlatformForTesting() *remoteexecution.Platform {
	return &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "windows"},
		},
	}
}

// TestInMemoryBuildQueueInFlightDeduplicationIgnoresRoutedPlatform
// verifies that in-flight deduplication does not merge Execute() calls
// for the same action digest when the action router routes them to
// different platforms.
//
// The first request is routed to os=linux (for which a worker exists),
// while the second request is routed to os=windows (for which no
// workers exist). Prior to the fix, the second request was silently
// deduplicated onto the first request's in-flight task, returning a
// successful QUEUED update for the linux operation instead of failing
// with "No workers exist ... windows". With the fix, the divergent
// routing must prevent deduplication, causing the second request to
// fail as expected.
func TestInMemoryBuildQueueInFlightDeduplicationIgnoresRoutedPlatform(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	linuxPlatform := linuxPlatformForTesting()
	windowsPlatform := windowsPlatformForTesting()

	actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(0, 0))
	uuidGenerator := mock.NewMockUUIDGenerator(ctrl)
	actionRouter := mock.NewMockActionRouter(ctrl)
	buildQueue := scheduler.NewInMemoryBuildQueue(actionReader, clock, uuidGenerator.Call, &buildQueueConfigurationForTesting, actionRouter, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer)
	executionClient := getExecutionClient(t, buildQueue)

	// Announce a linux worker, which creates a queue for operations.
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	response, err := buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId: map[string]string{
			"hostname": "worker123",
			"thread":   "42",
		},
		InstanceNamePrefix: "main",
		Platform:           linuxPlatform,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: &remoteexecution.Digest{
						Hash:      "099a3f6dc1e8e91dbcca4ea964cd2237d4b11733",
						SizeBytes: 123,
					},
					ExecutionState: &remoteworker.CurrentState_Executing_FetchingInputs{
						FetchingInputs: &emptypb.Empty{},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1000},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	}, response)

	// The action as stored in the Content Addressable Storage. It has
	// no platform properties; the router mutates it per request.
	baseAction := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "f7a3ac7c17e535bc9b54ab13dbbb95a52ca1f1edaf9503ce23ccb3eca331a4f5",
			SizeBytes: 456,
		},
	}
	linuxAction := &remoteexecution.Action{
		CommandDigest: baseAction.CommandDigest,
		Platform:      linuxPlatform,
	}
	windowsAction := &remoteexecution.Action{
		CommandDigest: baseAction.CommandDigest,
		Platform:      windowsPlatform,
	}
	actionDigest := digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA256, "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2", 123)

	// First client enqueues the action. The action router routes it to
	// os=linux, for which a worker exists. A new task is created and
	// registered in the in-flight deduplication map.
	actionReader.EXPECT().Read(gomock.Any(), actionDigest).Return(baseAction, nil)
	initialSizeClassSelector1 := mock.NewMockSelector(ctrl)
	actionRouter.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, baseAction), nil).Return(
		linuxAction,
		platform.MustNewKey("main", linuxPlatform),
		nil,
		initialSizeClassSelector1,
		nil,
	)
	initialSizeClassLearner1 := mock.NewMockLearner(ctrl)
	initialSizeClassSelector1.EXPECT().Select([]uint32{0}).
		Return(0, 15*time.Minute, 30*time.Minute, initialSizeClassLearner1)
	clock.EXPECT().Now().Return(time.Unix(1010, 0))
	timer1 := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(time.Minute).Return(timer1, nil)
	timer1.EXPECT().Stop().Return(true)
	uuidGenerator.EXPECT().Call().Return(uuid.Parse("b4667823-9f8e-451d-a3e4-4481ec67329f"))
	ctx1, cancel1 := context.WithCancel(ctx)
	stream1, err := executionClient.Execute(ctx1, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
	})
	require.NoError(t, err)
	update, err := stream1.Recv()
	require.NoError(t, err)
	metadata, err := anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_QUEUED,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &longrunningpb.Operation{
		Name:     "b4667823-9f8e-451d-a3e4-4481ec67329f",
		Metadata: metadata,
	}, update)

	// Immediately abandon the first request. The operation remains
	// registered in the in-flight deduplication map for
	// OperationWithNoWaitersTimeout, so the second request below still
	// observes it.
	cancelWait1 := make(chan struct{})
	clock.EXPECT().Now().Return(time.Unix(1010, 0)).Do(func() {
		cancelWait1 <- struct{}{}
	})
	cancel1()
	<-cancelWait1

	// Second client enqueues the same action digest, but the action
	// router now routes it to os=windows, for which no workers exist.
	// Even though an in-flight task for the same digest exists (on
	// linux), the divergent routing must NOT be deduplicated onto it;
	// the request must fail with "No workers exist ... windows".
	actionReader.EXPECT().Read(gomock.Any(), actionDigest).Return(baseAction, nil)
	initialSizeClassSelector2 := mock.NewMockSelector(ctrl)
	actionRouter.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, baseAction), nil).Return(
		windowsAction,
		platform.MustNewKey("main", windowsPlatform),
		nil,
		initialSizeClassSelector2,
		nil,
	)
	initialSizeClassSelector2.EXPECT().Abandoned()
	clock.EXPECT().Now().Return(time.Unix(1015, 0))
	stream2, err := executionClient.Execute(ctx, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
	})
	require.NoError(t, err)
	_, err = stream2.Recv()
	testutil.RequireEqualStatus(t,
		status.Error(codes.FailedPrecondition, "No workers exist for instance name prefix \"main\" platform {\"properties\":[{\"name\":\"os\",\"value\":\"windows\"}]}"),
		err)
}

// TestInMemoryBuildQueueInFlightDeduplicationIgnoresDoNotCache verifies
// that a request whose routed action has DoNotCache set is never
// in-flight deduplicated onto an existing cacheable task, mirroring the
// insertion condition that only cacheable tasks are placed in the
// deduplication map.
//
// Prior to the fix, the second request (routed with DoNotCache=true)
// was silently deduplicated onto the first request's cacheable task,
// reusing its operation name and discarding the DoNotCache routing
// decision. With the fix, the second request must create its own task,
// yielding a distinct operation name.
func TestInMemoryBuildQueueInFlightDeduplicationIgnoresDoNotCache(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	linuxPlatform := linuxPlatformForTesting()

	actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(0, 0))
	uuidGenerator := mock.NewMockUUIDGenerator(ctrl)
	actionRouter := mock.NewMockActionRouter(ctrl)
	buildQueue := scheduler.NewInMemoryBuildQueue(actionReader, clock, uuidGenerator.Call, &buildQueueConfigurationForTesting, actionRouter, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer)
	executionClient := getExecutionClient(t, buildQueue)

	// Announce a linux worker, which creates a queue for operations.
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	response, err := buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId: map[string]string{
			"hostname": "worker123",
			"thread":   "42",
		},
		InstanceNamePrefix: "main",
		Platform:           linuxPlatform,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: &remoteexecution.Digest{
						Hash:      "099a3f6dc1e8e91dbcca4ea964cd2237d4b11733",
						SizeBytes: 123,
					},
					ExecutionState: &remoteworker.CurrentState_Executing_FetchingInputs{
						FetchingInputs: &emptypb.Empty{},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1000},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	}, response)

	// The action as stored in the Content Addressable Storage. The
	// router mutates DoNotCache per request.
	baseAction := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "f7a3ac7c17e535bc9b54ab13dbbb95a52ca1f1edaf9503ce23ccb3eca331a4f5",
			SizeBytes: 456,
		},
	}
	cacheableAction := &remoteexecution.Action{
		CommandDigest: baseAction.CommandDigest,
		Platform:      linuxPlatform,
		DoNotCache:    false,
	}
	doNotCacheAction := &remoteexecution.Action{
		CommandDigest: baseAction.CommandDigest,
		Platform:      linuxPlatform,
		DoNotCache:    true,
	}
	actionDigest := digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA256, "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2", 123)

	// First client enqueues a cacheable action. A new task is created
	// and registered in the in-flight deduplication map.
	actionReader.EXPECT().Read(gomock.Any(), actionDigest).Return(baseAction, nil)
	initialSizeClassSelector1 := mock.NewMockSelector(ctrl)
	actionRouter.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, baseAction), nil).Return(
		cacheableAction,
		platform.MustNewKey("main", linuxPlatform),
		nil,
		initialSizeClassSelector1,
		nil,
	)
	initialSizeClassLearner1 := mock.NewMockLearner(ctrl)
	initialSizeClassSelector1.EXPECT().Select([]uint32{0}).
		Return(0, 15*time.Minute, 30*time.Minute, initialSizeClassLearner1)
	clock.EXPECT().Now().Return(time.Unix(1010, 0))
	timer1 := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(time.Minute).Return(timer1, nil)
	timer1.EXPECT().Stop().Return(true)
	uuidGenerator.EXPECT().Call().Return(uuid.Parse("b4667823-9f8e-451d-a3e4-4481ec67329f"))
	ctx1, cancel1 := context.WithCancel(ctx)
	stream1, err := executionClient.Execute(ctx1, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
	})
	require.NoError(t, err)
	update1, err := stream1.Recv()
	require.NoError(t, err)
	metadata, err := anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_QUEUED,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &longrunningpb.Operation{
		Name:     "b4667823-9f8e-451d-a3e4-4481ec67329f",
		Metadata: metadata,
	}, update1)

	// Immediately abandon the first request. The operation remains
	// registered in the in-flight deduplication map for
	// OperationWithNoWaitersTimeout, so the second request below still
	// observes it.
	cancelWait1 := make(chan struct{})
	clock.EXPECT().Now().Return(time.Unix(1010, 0)).Do(func() {
		cancelWait1 <- struct{}{}
	})
	cancel1()
	<-cancelWait1

	// Second client enqueues the same action digest, but the action
	// router marks the routed action DoNotCache. The request must not
	// be in-flight deduplicated onto the first request's cacheable
	// task; a fresh task must be created, yielding a distinct operation
	// name and consuming the second request's size class selection.
	actionReader.EXPECT().Read(gomock.Any(), actionDigest).Return(baseAction, nil)
	initialSizeClassSelector2 := mock.NewMockSelector(ctrl)
	actionRouter.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, baseAction), nil).Return(
		doNotCacheAction,
		platform.MustNewKey("main", linuxPlatform),
		nil,
		initialSizeClassSelector2,
		nil,
	)
	initialSizeClassLearner2 := mock.NewMockLearner(ctrl)
	initialSizeClassSelector2.EXPECT().Select([]uint32{0}).
		Return(0, 15*time.Minute, 30*time.Minute, initialSizeClassLearner2)
	clock.EXPECT().Now().Return(time.Unix(1015, 0))
	timer2 := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(time.Minute).Return(timer2, nil)
	timer2.EXPECT().Stop().Return(true)
	uuidGenerator.EXPECT().Call().Return(uuid.Parse("1b9e4aaf-b984-4ebc-9b51-0e31bf1b0edb"))
	ctx2, cancel2 := context.WithCancel(ctx)
	stream2, err := executionClient.Execute(ctx2, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
	})
	require.NoError(t, err)
	update2, err := stream2.Recv()
	require.NoError(t, err)
	metadata2, err := anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_QUEUED,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "fc96ea0eee854b45950d3a7448332445730886691b992cb7917da0853664f7c2",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &longrunningpb.Operation{
		Name:     "1b9e4aaf-b984-4ebc-9b51-0e31bf1b0edb",
		Metadata: metadata2,
	}, update2)

	// A distinct operation name confirms a separate task was created,
	// rather than the request being deduplicated onto the first.
	require.NotEqual(t, update1.GetName(), update2.GetName())

	// Tear down the in-flight second request.
	cancelWait2 := make(chan struct{})
	clock.EXPECT().Now().Return(time.Unix(1015, 0)).Do(func() {
		cancelWait2 <- struct{}{}
	})
	cancel2()
	<-cancelWait2
}

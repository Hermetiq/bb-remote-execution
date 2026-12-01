package scheduler_test

import (
	"context"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/blobstore"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	bb_blobstore "github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/proto/iscc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"

	"go.uber.org/mock/gomock"
)

// inMemoryPreviousExecutionStatsStore is a trivial in-memory
// implementation of blobstore.MutableProtoStore[*iscc.PreviousExecutionStats].
// It allows the E2E test to observe ISCC state changes without needing
// a real BlobAccess/CAS backend.
type inMemoryPreviousExecutionStatsStore struct {
	mu    sync.Mutex
	store map[string]*iscc.PreviousExecutionStats
}

func newInMemoryPreviousExecutionStatsStore() *inMemoryPreviousExecutionStatsStore {
	return &inMemoryPreviousExecutionStatsStore{
		store: map[string]*iscc.PreviousExecutionStats{},
	}
}

func (s *inMemoryPreviousExecutionStatsStore) Get(ctx context.Context, reducedActionDigest digest.Digest) (blobstore.MutableProtoHandle[*iscc.PreviousExecutionStats], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := reducedActionDigest.GetKey(digest.KeyWithoutInstance)
	stats, ok := s.store[key]
	if !ok {
		stats = &iscc.PreviousExecutionStats{}
		s.store[key] = stats
	}
	return &inMemoryPreviousExecutionStatsHandle{store: s, key: key, stats: stats}, nil
}

func (s *inMemoryPreviousExecutionStatsStore) getStats(key string) *iscc.PreviousExecutionStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store[key]
}

type inMemoryPreviousExecutionStatsHandle struct {
	store *inMemoryPreviousExecutionStatsStore
	key   string
	stats *iscc.PreviousExecutionStats
}

func (h *inMemoryPreviousExecutionStatsHandle) GetMutableProto() *iscc.PreviousExecutionStats {
	return h.stats
}

func (h *inMemoryPreviousExecutionStatsHandle) Release(isDirty bool) {
}

// TestInMemoryBuildQueueFeedbackDrivenLargestClassNoRetry is a true
// end-to-end test that wires the real FeedbackDrivenAnalyzer with a real
// PageRankStrategyCalculator through a real InMemoryBuildQueue. It
// verifies that when the action has never succeeded on the largest size
// class (but all smaller classes have samples), the scheduler selects the
// largest class and a failure on it is definitive (no retry, client gets
// COMPLETED with the failure), per the fix.
func TestInMemoryBuildQueueFeedbackDrivenLargestClassNoRetry(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
	mockClock := mock.NewMockClock(ctrl)
	mockClock.EXPECT().Now().Return(time.Unix(0, 0))
	uuidGenerator := mock.NewMockUUIDGenerator(ctrl)

	// Build a real FeedbackDrivenAnalyzer with a real
	// PageRankStrategyCalculator and the in-memory ISCC store.
	isccStore := newInMemoryPreviousExecutionStatsStore()
	rng := mock.NewMockSingleThreadedGenerator(ctrl)
	actionTimeoutExtractor := initialsizeclass.NewActionTimeoutExtractor(
		5*time.Minute,
		60*time.Minute,
	)
	strategyCalculator := initialsizeclass.NewPageRankStrategyCalculator(
		5*time.Second, 0.5, 1.5, 0.001,
	)
	analyzer := initialsizeclass.NewFeedbackDrivenAnalyzer(
		isccStore,
		rng,
		mockClock,
		actionTimeoutExtractor,
		/* failureCacheDuration = */ 24*time.Hour,
		strategyCalculator,
		/* historySize = */ 5,
	)

	// Use a real SimpleActionRouter with a static platform key
	// extractor (no invocation key extractors needed).
	platformKeyExtractor := platform.NewStaticKeyExtractor(platformForTesting)
	actionRouter := routing.NewSimpleActionRouter(platformKeyExtractor, nil, analyzer)

	buildQueue := scheduler.NewInMemoryBuildQueue(
		actionReader, mockClock, uuidGenerator.Call,
		&buildQueueConfigurationForTesting, actionRouter,
		allowAllAuthorizer, allowAllAuthorizer,
		allowAllAuthorizer, allowAllAuthorizer,
	)
	executionClient := getExecutionClient(t, buildQueue)

	// Register a platform queue that allows workers up to size class 8.
	mockClock.EXPECT().Now().Return(time.Unix(1000, 0))
	require.NoError(t, buildQueue.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")),
		platformForTesting,
		/* workerInvocationStickinessLimits = */ nil,
		/* maximumQueuedBackgroundLearningOperations = */ 0,
		/* backgroundLearningOperationPriority = */ 0,
		/* sizeClasses = */ []uint32{1, 8},
	))

	// Seed the ISCC so that the largest class (8) has no successful
	// outcomes and all smaller classes (1) have samples. This triggers
	// the pageRankStrategyCalculator's n-strategy early return (last
	// strategy = foreground on largest class, Probability 1.0).
	//
	// We inject the seed by performing a first Execute that writes a
	// Succeeded sample under class 1. But to keep the test focused,
	// we instead seed the ISCC directly through the store.
	//
	// The reduced action digest for our test action is computed by
	// blobstore.GetReducedActionDigest. Rather than duplicating that
	// logic, we let the first Execute call create the entry and then
	// pre-seed isccStore after we know the key. However, the key
	// depends on the action digest and instance name.
	//
	// Simpler approach: use the action digest hash to predict the
	// reduced digest. The test action has no platform properties that
	// matter for reduction. Let's compute it.
	digestFunction := digest.MustNewFunction("main", remoteexecution.DigestFunction_SHA1)
	actionDigest := digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA1,
		"da39a3ee5e6b4b0d3255bfef95601890afd80709", 123)

	// The action that actionReader will return.
	action := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "61c585c297d00409bd477b6b80759c94ec545ab4",
			SizeBytes: 456,
		},
	}
	actionReader.EXPECT().Read(
		gomock.Any(),
		actionDigest,
	).Return(action, nil).AnyTimes()

	// Seed the ISCC entry for this action so that size class 1 has a
	// Succeeded sample and size class 8 has none. The
	// pageRankStrategyCalculator will then return n=2 strategies with
	// the last being {Probability: 1.0, ForegroundExecutionTimeout:
	// originalTimeout} targeting the largest class.
	//
	// We need the reduced action digest. GetReducedActionDigest
	// strips platform properties and keeps instance name + digest
	// function. For a simple action with CommandDigest + InputRootDigest,
	// the reduced action is the same action message. The key in the
	// store is reducedActionDigest.GetKey().
	//
	// Let's compute it the same way the analyzer does.
	reducedAction, err := bb_blobstore.GetReducedActionDigest(digestFunction, action)
	require.NoError(t, err)
	reducedKey := reducedAction.GetKey(digest.KeyWithoutInstance)
	isccStore.store[reducedKey] = &iscc.PreviousExecutionStats{
		SizeClasses: map[uint32]*iscc.PerSizeClassStats{
			1: {
				PreviousExecutions: []*iscc.PreviousExecution{
					{Outcome: &iscc.PreviousExecution_Succeeded{Succeeded: &durationpb.Duration{Seconds: 1}}},
				},
			},
			8: {},
		},
	}

	// The RNG will be called by Select. Return 0.5 so it picks the
	// strategy with Probability 1.0 (the last one = largest class).
	rng.EXPECT().Float64().Return(0.5)

	// Execute: the scheduler should select the largest class (8)
	// directly. No retry learner should be created.
	mockClock.EXPECT().Now().Return(time.Unix(1003, 0))
	timer1 := mock.NewMockTimer(ctrl)
	mockClock.EXPECT().NewTimer(time.Minute).Return(timer1, nil)
	uuidGenerator.EXPECT().Call().Return(uuid.Parse("36ebab65-3c4f-4faf-818b-2eabb4cd1b02"))

	stream1, err := executionClient.Execute(ctx, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: &remoteexecution.Digest{
			Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
			SizeBytes: 123,
		},
	})
	require.NoError(t, err)

	// The client should first see QUEUED.
	update, err := stream1.Recv()
	require.NoError(t, err)
	metadata, err := anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_QUEUED,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA1,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, update, &longrunningpb.Operation{
		Name:     "36ebab65-3c4f-4faf-818b-2eabb4cd1b02",
		Metadata: metadata,
	})

	// A worker for size class 8 picks it up.
	timer1.EXPECT().Stop().Return(true)
	mockClock.EXPECT().Now().Return(time.Unix(1004, 0)).Times(2)
	timer2 := mock.NewMockTimer(ctrl)
	mockClock.EXPECT().NewTimer(time.Minute).Return(timer2, nil)
	response, err := buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId: map[string]string{
			"hostname": "worker456",
			"thread":   "42",
		},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		SizeClass:          8,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1014},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Executing_{
				Executing: &remoteworker.DesiredState_Executing{
					DigestFunction: remoteexecution.DigestFunction_SHA1,
					ActionDigest: &remoteexecution.Digest{
						Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
						SizeBytes: 123,
					},
					Action: &remoteexecution.Action{
						CommandDigest: &remoteexecution.Digest{
							Hash:      "61c585c297d00409bd477b6b80759c94ec545ab4",
							SizeBytes: 456,
						},
						Timeout: &durationpb.Duration{Seconds: 300},
					},
					QueuedTimestamp: &timestamppb.Timestamp{Seconds: 1003},
				},
			},
		},
	}, response)

	// Client should see EXECUTING.
	update, err = stream1.Recv()
	require.NoError(t, err)
	metadata, err = anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_EXECUTING,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA1,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &longrunningpb.Operation{
		Name:     "36ebab65-3c4f-4faf-818b-2eabb4cd1b02",
		Metadata: metadata,
	}, update)

	// The action fails on the largest size class (8). Because the
	// fix ensures a largestLearner is returned for the largest-class
	// foreground strategy, Failed() returns (0, 0, nil). The failure
	// is definitive — no re-queue. The client should see COMPLETED with
	// the failure, NOT QUEUED (which would indicate a retry).
	//
	// Mock expectations for the completion path:
	// - timer2.Stop: the Execute goroutine stops its update timer
	//   after close(stageChangeWakeup) fires.
	// - clock.Now × 2: one for Synchronize.enter(), one for the
	//   Execute goroutine's bq.enter(clock.Now()) after wakeup.
	//   largestLearner.Failed calls updateLastSeenFailure which
	//   uses the already-set bq.now (no extra clock.Now call because
	//   the analyzer's clock IS the same mockClock, but updateLastSeenFailure
	//   calls clock.Now() directly).
	timer2.EXPECT().Stop().Return(true)
	mockClock.EXPECT().Now().Return(time.Unix(1005, 0)).AnyTimes()
	response, err = buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId: map[string]string{
			"hostname": "worker456",
			"thread":   "42",
		},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		SizeClass:          8,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: &remoteexecution.Digest{
						Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
						SizeBytes: 123,
					},
					ExecutionState: &remoteworker.CurrentState_Executing_Completed{
						Completed: &remoteexecution.ExecuteResponse{
							Result: &remoteexecution.ActionResult{
								ExitCode: 137,
							},
						},
					},
				},
			},
		},
		PreferBeingIdle: true,
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1005},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	}, response)

	// The client should receive COMPLETED with the failure response —
	// NOT a QUEUED stage update (which would happen if the bug caused
	// a retry).
	update, err = stream1.Recv()
	require.NoError(t, err)
	metadata, err = anypb.New(&remoteexecution.ExecuteOperationMetadata{
		Stage: remoteexecution.ExecutionStage_COMPLETED,
		ActionDigest: &remoteexecution.Digest{
			Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
			SizeBytes: 123,
		},
		DigestFunction: remoteexecution.DigestFunction_SHA1,
	})
	require.NoError(t, err)
	executeResponse, err := anypb.New(&remoteexecution.ExecuteResponse{
		Result: &remoteexecution.ActionResult{
			ExitCode: 137,
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, update, &longrunningpb.Operation{
		Name:     "36ebab65-3c4f-4faf-818b-2eabb4cd1b02",
		Metadata: metadata,
		Done:     true,
		Result:   &longrunningpb.Operation_Response{Response: executeResponse},
	})

	// Verify the ISCC state: the largest class (8) should NOT have a
	// failure sample added by this cycle. Only LastSeenFailure should
	// be set.
	finalStats := isccStore.getStats(reducedKey)
	require.NotNil(t, finalStats)
	require.NotNil(t, finalStats.LastSeenFailure)
	require.Equal(t, time.Unix(1005, 0).UTC(), finalStats.LastSeenFailure.AsTime())
	// Class 8 should still be empty (no failure sample).
	require.Empty(t, finalStats.SizeClasses[8].PreviousExecutions)
	// Class 1 should be unchanged.
	require.Len(t, finalStats.SizeClasses[1].PreviousExecutions, 1)
}

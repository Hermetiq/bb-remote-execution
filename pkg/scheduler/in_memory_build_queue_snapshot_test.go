package scheduler_test

import (
	"context"
	"io"
	"strconv"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerstate"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.uber.org/mock/gomock"
)

func newBuildQueueForRestoreTest(t *testing.T, now *time.Time, sizeClasses []uint32) *scheduler.InMemoryBuildQueue {
	t.Helper()
	ctrl := gomock.NewController(t)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().DoAndReturn(func() time.Time { return *now }).AnyTimes()
	bq := scheduler.NewInMemoryBuildQueue(nil, clock, nil, &buildQueueConfigurationForTesting, nil,
		allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer)
	require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")), platformForTesting, nil, 0, 0, sizeClasses,
	))
	return bq
}

// cancelExecutionAndWait cancels a client's Execute() call, and waits for
// the server to notice. The client sees the cancelation right away, while
// the server only stops its timer and reads the clock some time later. A
// test that doesn't wait for that may end before those calls are made.
func cancelExecutionAndWait(t *testing.T, cancel context.CancelFunc, stream remoteexecution.Execution_ExecuteClient, clock *mock.MockClock, timer *mock.MockTimer, now time.Time) {
	t.Helper()
	timer.EXPECT().Stop().Return(true)
	serverNoticed := make(chan struct{})
	clock.EXPECT().Now().DoAndReturn(func() time.Time {
		close(serverNoticed)
		return now
	})
	cancel()
	_, err := stream.Recv()
	require.Error(t, err)
	<-serverNoticed
}

func snapshotTaskForRestoreTest(stage remoteexecution.ExecutionStage_Value) *schedulerstate.TaskSnapshot {
	task := &schedulerstate.TaskSnapshot{
		InstanceName: "main",
		DesiredState: &remoteworker.DesiredState_Executing{
			ActionDigest:   &remoteexecution.Digest{Hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 123},
			DigestFunction: remoteexecution.DigestFunction_SHA1,
			Action:         &remoteexecution.Action{Timeout: durationpb.New(15 * time.Second)},
		},
		Stage:                 stage,
		Operations:            []*schedulerstate.OperationSnapshot{{Name: "operation"}},
		CurrentStageStartTime: timestamppb.New(time.Unix(1000, 0)),
		ExpectedDuration:      durationpb.New(15 * time.Second),
	}
	if stage == remoteexecution.ExecutionStage_EXECUTING {
		task.ExecutingWorkerId = map[string]string{"id": "old-worker"}
	}
	if stage == remoteexecution.ExecutionStage_COMPLETED {
		task.DesiredState.Action = nil
		task.ExecuteResponse = &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}}
	}
	return task
}

func snapshotForRestoreTest(sizeClass uint32, tasks ...*schedulerstate.TaskSnapshot) *schedulerstate.Snapshot {
	return &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
		InstanceNamePrefix: "main", Platform: platformForTesting,
		SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{SizeClass: sizeClass, Tasks: tasks}},
	}}}
}

type restoredTaskMetricTotals struct {
	scheduled        float64
	completed        uint64
	queuedSeconds    float64
	executingSeconds float64
}

func taskMetricsForRestoreTest(t *testing.T, instanceName string, sizeClass uint32) restoredTaskMetricTotals {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var totals restoredTaskMetricTotals
	for _, family := range families {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["instance_name_prefix"] != instanceName || labels["size_class"] != strconv.FormatUint(uint64(sizeClass), 10) {
				continue
			}
			switch family.GetName() {
			case "buildbarn_builder_in_memory_build_queue_tasks_scheduled_total":
				totals.scheduled += metric.GetCounter().GetValue()
			case "buildbarn_builder_in_memory_build_queue_tasks_executing_duration_seconds":
				totals.completed += metric.GetHistogram().GetSampleCount()
				totals.executingSeconds += metric.GetHistogram().GetSampleSum()
			case "buildbarn_builder_in_memory_build_queue_tasks_queued_duration_seconds":
				totals.queuedSeconds += metric.GetHistogram().GetSampleSum()
			}
		}
	}
	return totals
}

func restoreTaskForMetricsTest(t *testing.T, now *time.Time, sizeClasses []uint32, oldSizeClass uint32, task *schedulerstate.TaskSnapshot) (*scheduler.InMemoryBuildQueue, string) {
	t.Helper()
	instanceName := "restore-metrics/" + uuid.NewString()
	bq := newBuildQueueForRestoreTest(t, now, sizeClasses)
	require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName(instanceName)), platformForTesting, nil, 0, 0, sizeClasses,
	))
	task.InstanceName = instanceName
	snapshot := snapshotForRestoreTest(oldSizeClass, task)
	snapshot.PlatformQueues[0].InstanceNamePrefix = instanceName
	require.NoError(t, bq.RestoreState(snapshot))
	return bq, instanceName
}

func TestInMemoryBuildQueueRestoreTaskMetrics(t *testing.T) {
	for _, stage := range []remoteexecution.ExecutionStage_Value{remoteexecution.ExecutionStage_QUEUED, remoteexecution.ExecutionStage_EXECUTING, remoteexecution.ExecutionStage_COMPLETED} {
		for _, oldSizeClass := range []uint32{2, 4} {
			for _, doNotCache := range []bool{false, true} {
				t.Run(stage.String()+"/size="+strconv.FormatUint(uint64(oldSizeClass), 10)+"/doNotCache="+strconv.FormatBool(doNotCache), func(t *testing.T) {
					now := time.Unix(1000, 0)
					task := snapshotTaskForRestoreTest(stage)
					task.CurrentStageStartTime = timestamppb.New(now.Add(-10 * time.Second))
					if task.DesiredState.Action != nil {
						task.DesiredState.Action.DoNotCache = doNotCache
					}
					// Deduplicated operations must still count as one task.
					task.Operations = append(task.Operations, &schedulerstate.OperationSnapshot{
						Name: "deduplicated", InvocationIds: []*anypb.Any{util.Must(anypb.New(&remoteexecution.RequestMetadata{ToolInvocationId: "other"}))},
					})
					bq, instanceName := restoreTaskForMetricsTest(t, &now, []uint32{2}, oldSizeClass, task)
					wantScheduled := float64(1)
					if stage == remoteexecution.ExecutionStage_COMPLETED {
						wantScheduled = 0
					}
					require.Equal(t, restoredTaskMetricTotals{scheduled: wantScheduled}, taskMetricsForRestoreTest(t, instanceName, 2))
					if oldSizeClass != 2 {
						require.Equal(t, restoredTaskMetricTotals{}, taskMetricsForRestoreTest(t, instanceName, oldSizeClass))
					}
					roundTrip, err := bq.Snapshot()
					require.NoError(t, err)
					for _, pq := range roundTrip.PlatformQueues {
						if pq.InstanceNamePrefix == instanceName {
							testutil.RequireEqualProto(t, task.CurrentStageStartTime, pq.SizeClassQueues[0].Tasks[0].CurrentStageStartTime)
						}
					}
					if stage == remoteexecution.ExecutionStage_COMPLETED {
						return
					}

					workerID := task.ExecutingWorkerId
					workerSizeClass := oldSizeClass
					if stage == remoteexecution.ExecutionStage_QUEUED {
						workerID = map[string]string{"id": "new-worker"}
						workerSizeClass = 2
						response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
							InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: workerSizeClass, WorkerId: workerID,
							CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
						})
						require.NoError(t, err)
						testutil.RequireEqualProto(t, task.DesiredState.ActionDigest, response.DesiredState.GetExecuting().ActionDigest)
					}
					now = now.Add(time.Second)
					_, err = bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
						InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: workerSizeClass, WorkerId: workerID, PreferBeingIdle: true,
						CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
							ActionDigest:   task.DesiredState.ActionDigest,
							ExecutionState: &remoteworker.CurrentState_Executing_Completed{Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}}},
						}}},
					})
					require.NoError(t, err)
					want := restoredTaskMetricTotals{scheduled: 1, completed: 1, executingSeconds: 11}
					if stage == remoteexecution.ExecutionStage_QUEUED {
						want.queuedSeconds = 10
						want.executingSeconds = 1
					}
					require.Equal(t, want, taskMetricsForRestoreTest(t, instanceName, 2))
				})
			}
		}
	}
}

func TestInMemoryBuildQueueRestoreRequeuedTaskMetrics(t *testing.T) {
	for _, mode := range []string{"idle", "mismatched", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Unix(1000, 0)
			task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
			bq, instanceName := restoreTaskForMetricsTest(t, &now, []uint32{2}, 4, task)
			require.Equal(t, restoredTaskMetricTotals{scheduled: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
			if mode == "timeout" {
				now = now.Add(16 * time.Second)
				bq.ForceCleanup()
			} else {
				currentState := &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}}
				if mode == "mismatched" {
					currentState.WorkerState = &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
						ActionDigest:   &remoteexecution.Digest{Hash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SizeBytes: 123},
						ExecutionState: &remoteworker.CurrentState_Executing_Running{Running: &emptypb.Empty{}},
					}}
				}
				_, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
					InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: 4, WorkerId: task.ExecutingWorkerId,
					CurrentState: currentState,
				})
				require.NoError(t, err)
			}
			// Requeueing retains one outstanding task and does not invent an
			// execution completion or duration for the unadopted worker.
			require.Equal(t, restoredTaskMetricTotals{scheduled: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
			request := &remoteworker.SynchronizeRequest{
				InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: 2, WorkerId: map[string]string{"id": "new-worker"},
				CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
			}
			response, err := bq.Synchronize(context.Background(), request)
			require.NoError(t, err)
			testutil.RequireEqualProto(t, task.DesiredState.ActionDigest, response.DesiredState.GetExecuting().ActionDigest)
			now = now.Add(time.Second)
			request.PreferBeingIdle = true
			request.CurrentState.WorkerState = &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
				ActionDigest:   task.DesiredState.ActionDigest,
				ExecutionState: &remoteworker.CurrentState_Executing_Completed{Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}}},
			}}
			_, err = bq.Synchronize(context.Background(), request)
			require.NoError(t, err)
			require.Equal(t, restoredTaskMetricTotals{scheduled: 1, completed: 1, executingSeconds: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
		})
	}
}

func TestInMemoryBuildQueueRestoredFallbackTaskMetrics(t *testing.T) {
	now := time.Unix(1000, 0)
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	task.RetryOnLargestSizeClass = proto.Bool(true)
	task.FallbackExecutionTimeout = durationpb.New(30 * time.Minute)
	task.FallbackExpectedDuration = durationpb.New(2 * time.Minute)
	bq, instanceName := restoreTaskForMetricsTest(t, &now, []uint32{1, 2}, 1, task)
	now = now.Add(time.Second)
	_, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: 1, WorkerId: task.ExecutingWorkerId, PreferBeingIdle: true,
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
			ActionDigest:   task.DesiredState.ActionDigest,
			ExecutionState: &remoteworker.CurrentState_Executing_Completed{Completed: &remoteexecution.ExecuteResponse{Status: status.New(codes.DeadlineExceeded, "exploratory timeout").Proto()}},
		}}},
	})
	require.NoError(t, err)
	require.Equal(t, restoredTaskMetricTotals{scheduled: 1, completed: 1, executingSeconds: 1}, taskMetricsForRestoreTest(t, instanceName, 1))
	require.Equal(t, restoredTaskMetricTotals{scheduled: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
	request := &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: instanceName, Platform: platformForTesting, SizeClass: 2, WorkerId: map[string]string{"id": "large-worker"},
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
	}
	_, err = bq.Synchronize(context.Background(), request)
	require.NoError(t, err)
	now = now.Add(time.Second)
	request.PreferBeingIdle = true
	request.CurrentState.WorkerState = &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
		ActionDigest:   task.DesiredState.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_Completed{Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}}},
	}}
	_, err = bq.Synchronize(context.Background(), request)
	require.NoError(t, err)
	require.Equal(t, restoredTaskMetricTotals{scheduled: 1, completed: 1, executingSeconds: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
}

func TestInMemoryBuildQueueRestoreCompletedSharedInvocationAncestors(t *testing.T) {
	for _, paths := range [][][]string{{{"shared", "a"}, {"shared", "b"}}, {{"shared"}, {"shared", "child"}}} {
		now := time.Unix(1000, 0)
		bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
		task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_COMPLETED)
		task.Operations = nil
		for index, path := range paths {
			op := &schedulerstate.OperationSnapshot{Name: []string{"first", "second"}[index]}
			for _, id := range path {
				op.InvocationIds = append(op.InvocationIds, util.Must(anypb.New(&remoteexecution.RequestMetadata{ToolInvocationId: id})))
			}
			task.Operations = append(task.Operations, op)
		}
		require.NoError(t, bq.RestoreState(snapshotForRestoreTest(0, task)))
		for _, name := range []string{"first", "second"} {
			op, err := bq.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: name})
			require.NoError(t, err)
			require.NotNil(t, op.Operation.GetCompleted())
		}
		roundTrip, err := bq.Snapshot()
		require.NoError(t, err)
		require.Len(t, roundTrip.PlatformQueues[0].SizeClassQueues[0].Tasks[0].Operations, 2)
		now = now.Add(time.Minute + time.Second)
		bq.ForceCleanup()
		_, err = bq.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: "first"})
		require.Equal(t, codes.NotFound, status.Code(err))
	}
}

func TestInMemoryBuildQueueRestoreRemovedQueuedSizeClass(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 4})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	snapshot := snapshotForRestoreTest(2, task)
	// A wildcard drain on the removed class must not be transplanted onto
	// the replacement queue, where it would prevent the restored work running.
	snapshot.PlatformQueues[0].SizeClassQueues[0].Drains = []*buildqueuestate.DrainState{{}}
	require.NoError(t, bq.RestoreState(snapshot))
	op, err := bq.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: "operation"})
	require.NoError(t, err)
	require.Equal(t, uint32(4), op.Operation.InvocationName.SizeClassQueueName.SizeClass)
	queues, err := bq.ListPlatformQueues(context.Background(), &emptypb.Empty{})
	require.NoError(t, err)
	require.Len(t, queues.PlatformQueues[0].SizeClassQueues, 2)
	require.Zero(t, queues.PlatformQueues[0].SizeClassQueues[1].DrainsCount)
	response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 4,
		WorkerId:     map[string]string{"id": "new-worker"},
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, task.DesiredState.ActionDigest, response.DesiredState.GetExecuting().ActionDigest)
}

func TestInMemoryBuildQueueRestoreRemovedExecutingSizeClass(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 2})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	queuedTask := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	queuedTask.Operations[0].Name = "queued"
	queuedTask.DesiredState.ActionDigest.Hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	require.NoError(t, bq.RestoreState(snapshotForRestoreTest(4, task, queuedTask)))
	request := &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 4, WorkerId: task.ExecutingWorkerId,
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
			ActionDigest:   task.DesiredState.ActionDigest,
			ExecutionState: &remoteworker.CurrentState_Executing_Running{Running: &emptypb.Empty{}},
		}}},
	}
	response, err := bq.Synchronize(context.Background(), request)
	require.NoError(t, err)
	require.Nil(t, response.DesiredState)
	// Another handover must retain the physical worker's original size class.
	snapshot, err := bq.Snapshot()
	require.NoError(t, err)
	nextBQ := newBuildQueueForRestoreTest(t, &now, []uint32{1, 2})
	require.NoError(t, nextBQ.RestoreState(snapshot))
	response, err = nextBQ.Synchronize(context.Background(), request)
	require.NoError(t, err)
	require.Nil(t, response.DesiredState)
	request.CurrentState.GetExecuting().ExecutionState = &remoteworker.CurrentState_Executing_Completed{
		Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}},
	}
	response, err = nextBQ.Synchronize(context.Background(), request)
	require.NoError(t, err)
	require.NotNil(t, response.DesiredState.GetIdle())
	op, err := nextBQ.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: "operation"})
	require.NoError(t, err)
	require.NotNil(t, op.Operation.GetCompleted())
	queued, err := nextBQ.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: "queued"})
	require.NoError(t, err)
	require.NotNil(t, queued.Operation.GetQueued())
}

func TestInMemoryBuildQueueRestoreRemovedWorkerRequeuesTask(t *testing.T) {
	for _, mode := range []string{"idle", "mismatched", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Unix(1000, 0)
			bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 2})
			task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
			task.RetryOnLargestSizeClass = proto.Bool(true)
			task.FallbackExecutionTimeout = durationpb.New(30 * time.Minute)
			task.FallbackExpectedDuration = durationpb.New(2 * time.Minute)
			require.NoError(t, bq.RestoreState(snapshotForRestoreTest(4, task)))
			if mode == "timeout" {
				now = now.Add(16 * time.Second)
				bq.ForceCleanup()
			} else {
				currentState := &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}}
				if mode == "mismatched" {
					currentState.WorkerState = &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
						ActionDigest:   &remoteexecution.Digest{Hash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SizeBytes: 123},
						ExecutionState: &remoteworker.CurrentState_Executing_Running{Running: &emptypb.Empty{}},
					}}
				}
				response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
					InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 4,
					WorkerId: task.ExecutingWorkerId, CurrentState: currentState,
				})
				require.NoError(t, err)
				require.NotNil(t, response.DesiredState.GetIdle())
			}
			response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
				InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 2,
				WorkerId:     map[string]string{"id": "new-worker"},
				CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
			})
			require.NoError(t, err)
			testutil.RequireEqualProto(t, task.DesiredState.ActionDigest, response.DesiredState.GetExecuting().ActionDigest)
			require.Equal(t, 30*time.Minute, response.DesiredState.GetExecuting().Action.Timeout.AsDuration())
		})
	}
}

func TestInMemoryBuildQueueRestoreRejectsCollidingWorkerIDs(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 2})
	first := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	second := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	second.Operations[0].Name = "other"
	second.DesiredState.ActionDigest.Hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	snapshot := snapshotForRestoreTest(2, first)
	snapshot.PlatformQueues[0].SizeClassQueues = append(snapshot.PlatformQueues[0].SizeClassQueues,
		&schedulerstate.SizeClassQueueSnapshot{SizeClass: 4, Tasks: []*schedulerstate.TaskSnapshot{second}})
	require.Equal(t, codes.FailedPrecondition, status.Code(bq.RestoreState(snapshot)))
}

func TestInMemoryBuildQueueRestoreRejectsNonEmptyQueue(t *testing.T) {
	// Restoring is only safe into a queue that holds no work of its
	// own, as restored entries would otherwise be merged with, or
	// collide with, existing ones. The queue must remain unmodified.
	ctx := context.Background()

	t.Run("Operations", func(t *testing.T) {
		now := time.Unix(1000, 0)
		bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
		require.NoError(t, bq.RestoreState(snapshotForRestoreTest(0, snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED))))

		second := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
		second.Operations[0].Name = "other"
		second.DesiredState.ActionDigest.Hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.FailedPrecondition, "Cannot restore a snapshot into a build queue that already contains operations"),
			bq.RestoreState(snapshotForRestoreTest(0, second)),
		)
		_, err := bq.GetOperation(ctx, &buildqueuestate.GetOperationRequest{OperationName: "other"})
		require.Equal(t, codes.NotFound, status.Code(err))
	})

	t.Run("Workers", func(t *testing.T) {
		bq := newHandoverTestQueue()
		synchronizeCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		_, err := bq.Synchronize(synchronizeCtx, &remoteworker.SynchronizeRequest{
			WorkerId:           map[string]string{"worker": "idle"},
			InstanceNamePrefix: "main",
			Platform:           platformForTesting,
			CurrentState: &remoteworker.CurrentState{
				WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}},
			},
		})
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))

		testutil.RequireEqualStatus(
			t,
			status.Error(codes.FailedPrecondition, "Cannot restore a snapshot into a build queue that already contains workers"),
			bq.RestoreState(handoverTestSnapshot()),
		)
		_, err = bq.GetOperation(ctx, &buildqueuestate.GetOperationRequest{OperationName: "operation"})
		require.Equal(t, codes.NotFound, status.Code(err))
	})
}

func TestInMemoryBuildQueueRestoredFallbackTimeout(t *testing.T) {
	for _, oldSizeClass := range []uint32{1, 2} {
		now := time.Unix(1000, 0)
		bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 4})
		task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
		task.RetryOnLargestSizeClass = proto.Bool(true)
		task.FallbackExecutionTimeout = durationpb.New(30 * time.Minute)
		task.FallbackExpectedDuration = durationpb.New(2 * time.Minute)
		require.NoError(t, bq.RestoreState(snapshotForRestoreTest(oldSizeClass, task)))
		// Verify the retry parameters survive another snapshot/restore, too.
		snapshot, err := bq.Snapshot()
		require.NoError(t, err)
		bq = newBuildQueueForRestoreTest(t, &now, []uint32{1, 4})
		require.NoError(t, bq.RestoreState(snapshot))
		request := &remoteworker.SynchronizeRequest{
			InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 1,
			WorkerId:     map[string]string{"id": "small-worker"},
			CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
		}
		if oldSizeClass == 1 {
			response, err := bq.Synchronize(context.Background(), request)
			require.NoError(t, err)
			require.Equal(t, 15*time.Second, response.DesiredState.GetExecuting().Action.Timeout.AsDuration())
			request.PreferBeingIdle = true
			request.CurrentState.WorkerState = &remoteworker.CurrentState_Executing_{Executing: &remoteworker.CurrentState_Executing{
				ActionDigest:   task.DesiredState.ActionDigest,
				ExecutionState: &remoteworker.CurrentState_Executing_Completed{Completed: &remoteexecution.ExecuteResponse{Status: status.New(codes.DeadlineExceeded, "exploratory timeout").Proto()}},
			}}
			_, err = bq.Synchronize(context.Background(), request)
			require.NoError(t, err)
		}
		response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
			InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 4,
			WorkerId:     map[string]string{"id": "large-worker"},
			CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
		})
		require.NoError(t, err)
		require.Equal(t, 30*time.Minute, response.DesiredState.GetExecuting().Action.Timeout.AsDuration())
	}
}

func TestInMemoryBuildQueueSnapshotRestoreAndAdopt(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
	clockO := mock.NewMockClock(ctrl)
	clockO.EXPECT().Now().Return(time.Unix(1000, 0))
	uuidGeneratorO := mock.NewMockUUIDGenerator(ctrl)
	actionRouterO := mock.NewMockActionRouter(ctrl)

	configO := buildQueueConfigurationForTesting
	configO.WorkerAdoptionTimeout = 15 * time.Second
	configO.RecoveredOperationWithNoWaitersTimeout = 30 * time.Second

	bqO := scheduler.NewInMemoryBuildQueue(
		actionReader,
		clockO,
		uuidGeneratorO.Call,
		&configO,
		actionRouterO,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
	)
	execClientO := getExecutionClient(t, bqO)

	clockO.EXPECT().Now().Return(time.Unix(1000, 0))
	require.NoError(t, bqO.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")),
		platformForTesting,
		nil,
		0,
		0,
		[]uint32{0},
	))

	// Add a drain to verify drain round-tripping.
	clockO.EXPECT().Now().Return(time.Unix(1001, 0))
	_, err := bqO.AddDrain(ctx, &buildqueuestate.AddOrRemoveDrainRequest{
		SizeClassQueueName: &buildqueuestate.SizeClassQueueName{
			PlatformQueueName: &buildqueuestate.PlatformQueueName{
				InstanceNamePrefix: "main",
				Platform:           platformForTesting,
			},
			SizeClass: 0,
		},
		WorkerIdPattern: map[string]string{"hostname": "drained-worker"},
	})
	require.NoError(t, err)

	// Enqueue two actions on bqO: action1 (will become EXECUTING on worker-1) and action2 (will stay QUEUED).
	action1 := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "1111111111111111111111111111111111111111",
			SizeBytes: 100,
		},
	}
	digest1 := &remoteexecution.Digest{
		Hash:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SizeBytes: 123,
	}
	actionReader.EXPECT().Read(
		gomock.Any(),
		digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA1, digest1.Hash, digest1.SizeBytes),
	).Return(action1, nil)
	selector1 := mock.NewMockSelector(ctrl)
	learner1 := mock.NewMockLearner(ctrl)
	actionRouterO.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, action1), nil).Return(
		action1,
		platform.MustNewKey("main", platformForTesting),
		nil,
		selector1,
		nil,
	)
	selector1.EXPECT().Select([]uint32{0}).Return(0, 10*time.Minute, 20*time.Minute, learner1)
	clockO.EXPECT().Now().Return(time.Unix(1002, 0))
	timer1 := mock.NewMockTimer(ctrl)
	clockO.EXPECT().NewTimer(time.Minute).Return(timer1, nil)
	uuidGeneratorO.EXPECT().Call().Return(uuid.Parse("11111111-1111-1111-1111-111111111111"))

	ctx1, cancel1 := context.WithCancel(ctx)
	stream1, err := execClientO.Execute(ctx1, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: digest1,
	})
	require.NoError(t, err)
	op1Queued, err := stream1.Recv()
	require.NoError(t, err)
	require.Equal(t, "11111111-1111-1111-1111-111111111111", op1Queued.Name)

	// Assign action1 to worker-1 so it is EXECUTING.
	clockO.EXPECT().Now().Return(time.Unix(1003, 0))
	timer1.EXPECT().Stop().Return(true)
	clockO.EXPECT().Now().Return(time.Unix(1003, 0))
	timer1Exec := mock.NewMockTimer(ctrl)
	clockO.EXPECT().NewTimer(time.Minute).Return(timer1Exec, nil)

	syncResp, err := bqO.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId:           map[string]string{"hostname": "worker-1"},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, syncResp.DesiredState.GetExecuting())
	_, err = stream1.Recv()
	require.NoError(t, err)

	// Enqueue action2 (stays QUEUED).
	action2 := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "2222222222222222222222222222222222222222",
			SizeBytes: 200,
		},
	}
	digest2 := &remoteexecution.Digest{
		Hash:      "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		SizeBytes: 234,
	}
	actionReader.EXPECT().Read(
		gomock.Any(),
		digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA1, digest2.Hash, digest2.SizeBytes),
	).Return(action2, nil)
	selector2 := mock.NewMockSelector(ctrl)
	learner2 := mock.NewMockLearner(ctrl)
	actionRouterO.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, action2), nil).Return(
		action2,
		platform.MustNewKey("main", platformForTesting),
		nil,
		selector2,
		nil,
	)
	selector2.EXPECT().Select([]uint32{0}).Return(0, 5*time.Minute, 15*time.Minute, learner2)
	clockO.EXPECT().Now().Return(time.Unix(1004, 0))
	timer2 := mock.NewMockTimer(ctrl)
	clockO.EXPECT().NewTimer(time.Minute).Return(timer2, nil)
	uuidGeneratorO.EXPECT().Call().Return(uuid.Parse("22222222-2222-2222-2222-222222222222"))

	ctx2, cancel2 := context.WithCancel(ctx)
	stream2, err := execClientO.Execute(ctx2, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: digest2,
	})
	require.NoError(t, err)
	op2Queued, err := stream2.Recv()
	require.NoError(t, err)
	require.Equal(t, "22222222-2222-2222-2222-222222222222", op2Queued.Name)

	// Interrupt client streams on bqO (simulating LeaderGate freeze before Snapshot).
	cancelExecutionAndWait(t, cancel1, stream1, clockO, timer1Exec, time.Unix(1005, 0))
	cancelExecutionAndWait(t, cancel2, stream2, clockO, timer2, time.Unix(1005, 0))

	// Take Snapshot on bqO at t=1005.
	clockO.EXPECT().Now().Return(time.Unix(1005, 0))
	snap, err := bqO.Snapshot()
	require.NoError(t, err)
	require.Len(t, snap.PlatformQueues, 1)
	require.Len(t, snap.PlatformQueues[0].SizeClassQueues[0].Tasks, 2)

	// Create candidate scheduler bqN and restore the snapshot at t=1005.
	clockN := mock.NewMockClock(ctrl)
	clockN.EXPECT().Now().Return(time.Unix(1005, 0))
	uuidGeneratorN := mock.NewMockUUIDGenerator(ctrl)
	actionRouterN := mock.NewMockActionRouter(ctrl)
	bqN := scheduler.NewInMemoryBuildQueue(
		actionReader,
		clockN,
		uuidGeneratorN.Call,
		&configO,
		actionRouterN,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
	)
	execClientN := getExecutionClient(t, bqN)

	clockN.EXPECT().Now().Return(time.Unix(1005, 0))
	require.NoError(t, bqN.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")),
		platformForTesting,
		nil,
		0,
		0,
		[]uint32{0},
	))
	clockN.EXPECT().Now().Return(time.Unix(1005, 0))
	require.NoError(t, bqN.RestoreState(snap))

	// Verify ListDrains, ListQueuedOperations, and ListWorkers match between bqO and bqN.
	clockO.EXPECT().Now().Return(time.Unix(1005, 0))
	drainsO, err := bqO.ListDrains(ctx, &buildqueuestate.ListDrainsRequest{
		SizeClassQueueName: &buildqueuestate.SizeClassQueueName{
			PlatformQueueName: &buildqueuestate.PlatformQueueName{
				InstanceNamePrefix: "main",
				Platform:           platformForTesting,
			},
		},
	})
	require.NoError(t, err)
	clockN.EXPECT().Now().Return(time.Unix(1005, 0))
	drainsN, err := bqN.ListDrains(ctx, &buildqueuestate.ListDrainsRequest{
		SizeClassQueueName: &buildqueuestate.SizeClassQueueName{
			PlatformQueueName: &buildqueuestate.PlatformQueueName{
				InstanceNamePrefix: "main",
				Platform:           platformForTesting,
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, drainsO, drainsN)

	// Re-attach to operation 1 on bqN via WaitExecution (simulating O's stream relay).
	clockN.EXPECT().Now().Return(time.Unix(1006, 0)).Times(2)
	timerN1 := mock.NewMockTimer(ctrl)
	clockN.EXPECT().NewTimer(time.Minute).Return(timerN1, nil)
	waitStream1, err := execClientN.WaitExecution(ctx, &remoteexecution.WaitExecutionRequest{
		Name: "11111111-1111-1111-1111-111111111111",
	})
	require.NoError(t, err)
	op1OnN, err := waitStream1.Recv()
	require.NoError(t, err)
	require.False(t, op1OnN.Done)

	// Worker-1 synchronizes with bqN reporting Executing on digest1, adopting the task,
	// and then reports Completed!
	clockN.EXPECT().Now().Return(time.Unix(1007, 0))
	syncRespN, err := bqN.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId:           map[string]string{"hostname": "worker-1"},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: digest1,
					ExecutionState: &remoteworker.CurrentState_Executing_Running{
						Running: &emptypb.Empty{},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1017},
	}, syncRespN)

	// Now worker-1 reports Completed for digest1; bqN completes op1 and immediately assigns queued action2 to worker-1!
	clockN.EXPECT().Now().Return(time.Unix(1008, 0)).Times(3)
	timerN1.EXPECT().Stop().Return(true)
	syncRespN2, err := bqN.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId:           map[string]string{"hostname": "worker-1"},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: digest1,
					ExecutionState: &remoteworker.CurrentState_Executing_Completed{
						Completed: &remoteexecution.ExecuteResponse{
							Result: &remoteexecution.ActionResult{
								ExitCode: 0,
								ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{
									VirtualExecutionDuration: durationpb.New(5 * time.Second),
								},
							},
						},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, syncRespN2.DesiredState.GetExecuting())
	testutil.RequireEqualProto(t, digest2, syncRespN2.DesiredState.GetExecuting().ActionDigest)

	op1Final, err := waitStream1.Recv()
	require.NoError(t, err)
	require.True(t, op1Final.Done)
	_, err = waitStream1.Recv()
	require.Equal(t, io.EOF, err)
}

func TestInMemoryBuildQueueAdoptionTimeoutReenqueuesTask(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
	clockO := mock.NewMockClock(ctrl)
	clockO.EXPECT().Now().Return(time.Unix(1000, 0))
	uuidGenerator := mock.NewMockUUIDGenerator(ctrl)
	actionRouter := mock.NewMockActionRouter(ctrl)

	config := buildQueueConfigurationForTesting
	config.WorkerAdoptionTimeout = 15 * time.Second
	config.RecoveredOperationWithNoWaitersTimeout = 60 * time.Second

	bqO := scheduler.NewInMemoryBuildQueue(
		actionReader,
		clockO,
		uuidGenerator.Call,
		&config,
		actionRouter,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
	)
	execClientO := getExecutionClient(t, bqO)

	clockO.EXPECT().Now().Return(time.Unix(1000, 0))
	require.NoError(t, bqO.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")),
		platformForTesting,
		nil,
		0,
		0,
		[]uint32{0},
	))

	action1 := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "1111111111111111111111111111111111111111",
			SizeBytes: 100,
		},
	}
	digest1 := &remoteexecution.Digest{
		Hash:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SizeBytes: 123,
	}
	actionReader.EXPECT().Read(
		gomock.Any(),
		digest.MustNewDigest("main", remoteexecution.DigestFunction_SHA1, digest1.Hash, digest1.SizeBytes),
	).Return(action1, nil)
	selector1 := mock.NewMockSelector(ctrl)
	learner1 := mock.NewMockLearner(ctrl)
	actionRouter.EXPECT().RouteAction(gomock.Any(), gomock.Any(), testutil.EqProto(t, action1), nil).Return(
		action1,
		platform.MustNewKey("main", platformForTesting),
		nil,
		selector1,
		nil,
	)
	selector1.EXPECT().Select([]uint32{0}).Return(0, 10*time.Minute, 20*time.Minute, learner1)
	clockO.EXPECT().Now().Return(time.Unix(1001, 0))
	timer1 := mock.NewMockTimer(ctrl)
	clockO.EXPECT().NewTimer(time.Minute).Return(timer1, nil)
	uuidGenerator.EXPECT().Call().Return(uuid.Parse("11111111-1111-1111-1111-111111111111"))

	ctx1, cancel1 := context.WithCancel(ctx)
	stream1, err := execClientO.Execute(ctx1, &remoteexecution.ExecuteRequest{
		InstanceName: "main",
		ActionDigest: digest1,
	})
	require.NoError(t, err)
	_, err = stream1.Recv()
	require.NoError(t, err)

	// Start task on worker-dead.
	clockO.EXPECT().Now().Return(time.Unix(1002, 0))
	timer1.EXPECT().Stop().Return(true)
	clockO.EXPECT().Now().Return(time.Unix(1002, 0))
	timer1Exec := mock.NewMockTimer(ctrl)
	clockO.EXPECT().NewTimer(time.Minute).Return(timer1Exec, nil)

	_, err = bqO.Synchronize(ctx, &remoteworker.SynchronizeRequest{
		WorkerId:           map[string]string{"hostname": "worker-dead"},
		InstanceNamePrefix: "main",
		Platform:           platformForTesting,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})
	require.NoError(t, err)
	_, err = stream1.Recv()
	require.NoError(t, err)

	cancelExecutionAndWait(t, cancel1, stream1, clockO, timer1Exec, time.Unix(1003, 0))

	clockO.EXPECT().Now().Return(time.Unix(1003, 0))
	snap, err := bqO.Snapshot()
	require.NoError(t, err)

	// Restore onto bqN at t=1003.
	clockN := mock.NewMockClock(ctrl)
	clockN.EXPECT().Now().Return(time.Unix(1003, 0))
	bqN := scheduler.NewInMemoryBuildQueue(
		actionReader,
		clockN,
		uuidGenerator.Call,
		&config,
		actionRouter,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
		allowAllAuthorizer,
	)
	clockN.EXPECT().Now().Return(time.Unix(1003, 0))
	require.NoError(t, bqN.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")),
		platformForTesting,
		nil,
		0,
		0,
		[]uint32{0},
	))
	clockN.EXPECT().Now().Return(time.Unix(1003, 0))
	require.NoError(t, bqN.RestoreState(snap))

	// Advance clock past WorkerAdoptionTimeout (1003 + 15 = 1018).
	// Instead of failing the operation with codes.Unavailable, bqN must re-enqueue the task!
	clockN.EXPECT().Now().Return(time.Unix(1019, 0))
	opResp, err := bqN.GetOperation(ctx, &buildqueuestate.GetOperationRequest{
		OperationName: "11111111-1111-1111-1111-111111111111",
	})
	require.NoError(t, err)
	require.NotNil(t, opResp.Operation.GetQueued())
}

func TestInMemoryBuildQueueRestoreRejectsMalformedSnapshots(t *testing.T) {
	// Malformed or inconsistent snapshots must return clean gRPC errors
	// without panicking and without leaving partial state behind in bq.
	for _, tc := range []struct {
		name     string
		build    func() *schedulerstate.Snapshot
		wantCode codes.Code
	}{
		{
			name: "QueuedWithoutAction",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				task.DesiredState.Action = nil
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecutingWithoutAction",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
				task.DesiredState.Action = nil
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "CompletedWithoutExecuteResponse",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_COMPLETED)
				task.ExecuteResponse = nil
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "UnsupportedStage",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_UNKNOWN)
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "EmptyOperations",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				task.Operations = nil
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "EmptyOperationName",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				task.Operations[0].Name = ""
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "DuplicateOperationNameAcrossTasks",
			build: func() *schedulerstate.Snapshot {
				first := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				second := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				second.DesiredState.ActionDigest.Hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
				return snapshotForRestoreTest(0, first, second)
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "DuplicateInvocationPathOnTask",
			build: func() *schedulerstate.Snapshot {
				task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				task.Operations = append(task.Operations, &schedulerstate.OperationSnapshot{Name: "op-2"})
				return snapshotForRestoreTest(0, task)
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "DuplicateInFlightCacheableDigest",
			build: func() *schedulerstate.Snapshot {
				first := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				second := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
				second.Operations[0].Name = "op-2"
				return snapshotForRestoreTest(0, first, second)
			},
			wantCode: codes.FailedPrecondition,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
			err := bq.RestoreState(tc.build())
			require.Equal(t, tc.wantCode, status.Code(err), "%v", err)

			// Validate that RestoreState did not partially mutate the queue
			// before failing.
			listResp, err := bq.ListOperations(context.Background(), &buildqueuestate.ListOperationsRequest{PageSize: 10})
			require.NoError(t, err)
			require.Empty(t, listResp.Operations)
		})
	}
}

// TestInMemoryBuildQueueRestoreSameDigestAcrossPlatforms verifies that
// restoring a snapshot containing two cacheable in-flight tasks for the
// same action digest on different platforms succeeds. The live queue
// keys in-flight deduplication by {actionDigest, platform} (commit
// cacc52a), so such a snapshot is legal. The snapshot validator must key
// its uniqueness check by the same tuple, matching RestoreState.
func TestInMemoryBuildQueueRestoreSameDigestAcrossPlatforms(t *testing.T) {
	linuxPlatform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "linux"},
		},
	}
	windowsPlatform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "windows"},
		},
	}

	for _, tc := range []struct {
		name          string
		stage1        remoteexecution.ExecutionStage_Value
		stage2        remoteexecution.ExecutionStage_Value
		doNotCacheTwo bool
	}{
		{name: "QueuedQueued", stage1: remoteexecution.ExecutionStage_QUEUED, stage2: remoteexecution.ExecutionStage_QUEUED},
		{name: "ExecutingExecuting", stage1: remoteexecution.ExecutionStage_EXECUTING, stage2: remoteexecution.ExecutionStage_EXECUTING},
		{name: "QueuedExecuting", stage1: remoteexecution.ExecutionStage_QUEUED, stage2: remoteexecution.ExecutionStage_EXECUTING},
		{name: "QueuedQueuedDoNotCacheSecond", stage1: remoteexecution.ExecutionStage_QUEUED, stage2: remoteexecution.ExecutionStage_QUEUED, doNotCacheTwo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})

			task1 := snapshotTaskForRestoreTest(tc.stage1)
			task1.Operations[0].Name = "op-linux"
			task2 := snapshotTaskForRestoreTest(tc.stage2)
			task2.Operations[0].Name = "op-windows"
			if tc.doNotCacheTwo {
				task2.DesiredState.Action.DoNotCache = true
			}

			snapshot := &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
				InstanceNamePrefix: "main", Platform: linuxPlatform,
				SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{SizeClass: 0, Tasks: []*schedulerstate.TaskSnapshot{task1}}},
			}, {
				InstanceNamePrefix: "main", Platform: windowsPlatform,
				SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{SizeClass: 0, Tasks: []*schedulerstate.TaskSnapshot{task2}}},
			}}}

			require.NoError(t, bq.RestoreState(snapshot))

			// Both operations must be accessible by name.
			for _, opName := range []string{"op-linux", "op-windows"} {
				op, err := bq.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: opName})
				require.NoError(t, err)
				require.NotNil(t, op.Operation)
			}

			// Round-trip: Snapshot the restored queue and restore onto a
			// fresh queue to mimic a second handover. The snapshot may also
			// contain the predeclared queue (with no tasks); only count
			// platform queues that actually carry our tasks.
			roundTrip, err := bq.Snapshot()
			require.NoError(t, err)
			platformsWithTask := 0
			for _, pq := range roundTrip.PlatformQueues {
				hasTask := false
				for _, scq := range pq.SizeClassQueues {
					if len(scq.Tasks) > 0 {
						hasTask = true
						break
					}
				}
				if hasTask {
					platformsWithTask++
				}
			}
			require.Equal(t, 2, platformsWithTask)

			bq2 := newBuildQueueForRestoreTest(t, &now, []uint32{0})
			require.NoError(t, bq2.RestoreState(roundTrip))

			// Both operations must survive the round-trip.
			for _, opName := range []string{"op-linux", "op-windows"} {
				op, err := bq2.GetOperation(context.Background(), &buildqueuestate.GetOperationRequest{OperationName: opName})
				require.NoError(t, err)
				require.NotNil(t, op.Operation)
			}
		})
	}
}

// TestInMemoryBuildQueueRestoreRejectsDuplicateInFlightDigestOnSamePlatform
// verifies that the validator still rejects two cacheable in-flight tasks
// with the same action digest on the SAME platform, which is a genuine
// conflict: RestoreState would silently overwrite the first map entry.
func TestInMemoryBuildQueueRestoreRejectsDuplicateInFlightDigestOnSamePlatform(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	first := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	second := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	second.Operations[0].Name = "op-2"
	require.Equal(t, codes.FailedPrecondition, status.Code(bq.RestoreState(snapshotForRestoreTest(0, first, second))))
}

func workerMetricsForRestoreTest(t *testing.T, instanceName string, sizeClass uint32) (created, terminating, removed float64) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["instance_name_prefix"] != instanceName || labels["size_class"] != strconv.FormatUint(uint64(sizeClass), 10) {
				continue
			}
			switch family.GetName() {
			case "buildbarn_builder_in_memory_build_queue_workers_created_total":
				created += metric.GetCounter().GetValue()
			case "buildbarn_builder_in_memory_build_queue_workers_terminating_total":
				terminating += metric.GetCounter().GetValue()
			case "buildbarn_builder_in_memory_build_queue_workers_removed_total":
				removed += metric.GetCounter().GetValue()
			}
		}
	}
	return created, terminating, removed
}

func TestInMemoryBuildQueueRestoreWorkerRemovalMetricsBalanced(t *testing.T) {
	// Every worker registered in scq.workers during RestoreState increments
	// workers_created_total; removing it (either on adoption timeout or
	// after completing a task from a removed size class) must keep
	// workers_created_total == workers_terminating_total == workers_removed_total.
	t.Run("UnadoptedWorkerTimeout", func(t *testing.T) {
		now := time.Unix(1000, 0)
		task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
		bq, instanceName := restoreTaskForMetricsTest(t, &now, []uint32{2}, 2, task)
		now = now.Add(16 * time.Second)
		bq.ForceCleanup()
		created, terminating, removed := workerMetricsForRestoreTest(t, instanceName, 2)
		require.Equal(t, float64(1), created)
		require.Equal(t, float64(1), terminating)
		require.Equal(t, float64(1), removed)
	})

	t.Run("RemovedSizeClassWorkerCompletion", func(t *testing.T) {
		now := time.Unix(1000, 0)
		task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
		bq, instanceName := restoreTaskForMetricsTest(t, &now, []uint32{2}, 4, task)
		_, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
			InstanceNamePrefix: instanceName,
			Platform:           platformForTesting,
			SizeClass:          4,
			WorkerId:           task.ExecutingWorkerId,
			PreferBeingIdle:    true,
			CurrentState: &remoteworker.CurrentState{
				WorkerState: &remoteworker.CurrentState_Executing_{
					Executing: &remoteworker.CurrentState_Executing{
						ActionDigest: task.DesiredState.ActionDigest,
						ExecutionState: &remoteworker.CurrentState_Executing_Completed{
							Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}},
						},
					},
				},
			},
		})
		require.NoError(t, err)
		created, terminating, removed := workerMetricsForRestoreTest(t, instanceName, 2)
		require.Equal(t, float64(1), created)
		require.Equal(t, float64(1), terminating)
		require.Equal(t, float64(1), removed)
	})
}

// newBuildQueueAndClockForRestoreTest is like newBuildQueueForRestoreTest,
// but also returns the mock clock so callers can set expectations on
// non-Now methods such as NewTimer for blocking Synchronize flows.
func newBuildQueueAndClockForRestoreTest(t *testing.T, now *time.Time, sizeClasses []uint32) (*scheduler.InMemoryBuildQueue, *mock.MockClock) {
	t.Helper()
	ctrl := gomock.NewController(t)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().DoAndReturn(func() time.Time { return *now }).AnyTimes()
	bq := scheduler.NewInMemoryBuildQueue(nil, clock, nil, &buildQueueConfigurationForTesting, nil,
		allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer)
	require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName("main")), platformForTesting, nil, 0, 0, sizeClasses,
	))
	return bq, clock
}

func listWorkersForRestoreTest(t *testing.T, bq *scheduler.InMemoryBuildQueue, sizeClass uint32) *buildqueuestate.ListWorkersResponse {
	t.Helper()
	resp, err := bq.ListWorkers(context.Background(), &buildqueuestate.ListWorkersRequest{
		Filter: &buildqueuestate.ListWorkersRequest_Filter{
			Type: &buildqueuestate.ListWorkersRequest_Filter_All{
				All: &buildqueuestate.SizeClassQueueName{
					PlatformQueueName: &buildqueuestate.PlatformQueueName{
						InstanceNamePrefix: "main",
						Platform:           platformForTesting,
					},
					SizeClass: sizeClass,
				},
			},
		},
		PageSize: 1000,
	})
	require.NoError(t, err)
	return resp
}

func terminatingWorker(id map[string]string) *schedulerstate.TerminatingWorkerSnapshot {
	return &schedulerstate.TerminatingWorkerSnapshot{WorkerId: id}
}

// TestInMemoryBuildQueueRestoreTerminatingExecutingWorkerDrained verifies
// that a worker restored from an executing task it was terminating for is
// reported as drained, proving the per-worker terminating flag survived the
// handover.
func TestInMemoryBuildQueueRestoreTerminatingExecutingWorkerDrained(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	snapshot := snapshotForRestoreTest(0, task)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(task.ExecutingWorkerId),
	}
	require.NoError(t, bq.RestoreState(snapshot))

	workers := listWorkersForRestoreTest(t, bq, 0)
	require.Len(t, workers.Workers, 1)
	require.True(t, workers.Workers[0].Drained, "executing terminating worker must be drained after restore")
}

// TestInMemoryBuildQueueRestoreTerminatingIdleWorkerDrained verifies that
// an idle terminating worker (which has no executing task in the snapshot)
// is recreated on the candidate and reported as drained.
func TestInMemoryBuildQueueRestoreTerminatingIdleWorkerDrained(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	queuedTask := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	snapshot := snapshotForRestoreTest(0, queuedTask)
	idleWorkerID := map[string]string{"id": "idle-terminating"}
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(idleWorkerID),
	}
	require.NoError(t, bq.RestoreState(snapshot))

	workers := listWorkersForRestoreTest(t, bq, 0)
	require.Len(t, workers.Workers, 1)
	require.Equal(t, idleWorkerID, workers.Workers[0].Id)
	require.True(t, workers.Workers[0].Drained, "idle terminating worker must be drained after restore")
}

// TestInMemoryBuildQueueRestoreNonTerminatingWorkerNotDrained is a
// regression guard: a worker restored without a terminating flag must not
// be reported as drained.
func TestInMemoryBuildQueueRestoreNonTerminatingWorkerNotDrained(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	require.NoError(t, bq.RestoreState(snapshotForRestoreTest(0, task)))

	workers := listWorkersForRestoreTest(t, bq, 0)
	require.Len(t, workers.Workers, 1)
	require.False(t, workers.Workers[0].Drained, "non-terminating worker must not be drained")
}

// TestInMemoryBuildQueueSnapshotTerminatingWorkersRoundTrip verifies that
// terminating workers (both executing and idle) survive a Snapshot()
// taken after RestoreState(), so repeated handovers preserve the drain.
func TestInMemoryBuildQueueSnapshotTerminatingWorkersRoundTrip(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	idleWorkerID := map[string]string{"id": "idle-terminating"}
	snapshot := snapshotForRestoreTest(0, task)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(task.ExecutingWorkerId),
		terminatingWorker(idleWorkerID),
	}
	require.NoError(t, bq.RestoreState(snapshot))

	roundTrip, err := bq.Snapshot()
	require.NoError(t, err)
	scq := roundTrip.PlatformQueues[0].SizeClassQueues[0]
	require.Len(t, scq.TerminatingWorkers, 2)
	ids := make([]map[string]string, 0, len(scq.TerminatingWorkers))
	for _, tw := range scq.TerminatingWorkers {
		ids = append(ids, tw.WorkerId)
	}
	require.ElementsMatch(t, []map[string]string{task.ExecutingWorkerId, idleWorkerID}, ids)
}

// TestInMemoryBuildQueueRestoreTerminatingWorkerMetricsBalanced verifies
// that a restored terminating worker keeps the
// created == terminating == removed metric invariant, whether it times
// out while idle or while still attached to an unadopted executing task.
func TestInMemoryBuildQueueRestoreTerminatingWorkerMetricsBalanced(t *testing.T) {
	t.Run("IdleTerminatingWorkerTimeout", func(t *testing.T) {
		now := time.Unix(1000, 0)
		instanceName := "terminate-idle-metrics/" + uuid.NewString()
		bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
		require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
			util.Must(digest.NewInstanceName(instanceName)), platformForTesting, nil, 0, 0, []uint32{0},
		))
		snapshot := &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
			InstanceNamePrefix: instanceName, Platform: platformForTesting,
			SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{
				SizeClass: 0,
				TerminatingWorkers: []*schedulerstate.TerminatingWorkerSnapshot{
					terminatingWorker(map[string]string{"id": "idle-terminating"}),
				},
			}},
		}}}
		require.NoError(t, bq.RestoreState(snapshot))
		// Advance past WorkerWithNoSynchronizationsTimeout (1m).
		now = now.Add(2 * time.Minute)
		bq.ForceCleanup()
		created, terminating, removed := workerMetricsForRestoreTest(t, instanceName, 0)
		require.Equal(t, float64(1), created)
		require.Equal(t, float64(1), terminating)
		require.Equal(t, float64(1), removed)
	})

	t.Run("ExecutingTerminatingWorkerTimeout", func(t *testing.T) {
		now := time.Unix(1000, 0)
		instanceName := "terminate-exec-metrics/" + uuid.NewString()
		bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
		require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
			util.Must(digest.NewInstanceName(instanceName)), platformForTesting, nil, 0, 0, []uint32{0},
		))
		task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
		task.InstanceName = instanceName
		snapshot := &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
			InstanceNamePrefix: instanceName, Platform: platformForTesting,
			SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{
				SizeClass: 0,
				Tasks:     []*schedulerstate.TaskSnapshot{task},
				TerminatingWorkers: []*schedulerstate.TerminatingWorkerSnapshot{
					terminatingWorker(task.ExecutingWorkerId),
				},
			}},
		}}}
		require.NoError(t, bq.RestoreState(snapshot))
		// Advance past the default WorkerAdoptionTimeout (15s).
		now = now.Add(16 * time.Second)
		bq.ForceCleanup()
		created, terminating, removed := workerMetricsForRestoreTest(t, instanceName, 0)
		require.Equal(t, float64(1), created)
		require.Equal(t, float64(1), terminating)
		require.Equal(t, float64(1), removed)
	})
}

// TestInMemoryBuildQueueRestoreRejectsDuplicateTerminatingWorker verifies
// that the restore validator rejects a snapshot listing the same
// terminating worker twice in one size class queue.
func TestInMemoryBuildQueueRestoreRejectsDuplicateTerminatingWorker(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	task := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	snapshot := snapshotForRestoreTest(0, task)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(task.ExecutingWorkerId),
		terminatingWorker(task.ExecutingWorkerId),
	}
	require.Equal(t, codes.FailedPrecondition, status.Code(bq.RestoreState(snapshot)))
}

// TestInMemoryBuildQueueRestoreRejectsNilTerminatingWorker verifies that
// a nil entry in the terminating workers list is rejected.
func TestInMemoryBuildQueueRestoreRejectsNilTerminatingWorker(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{0})
	snapshot := snapshotForRestoreTest(0)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{nil}
	require.Equal(t, codes.InvalidArgument, status.Code(bq.RestoreState(snapshot)))
}

// TestInMemoryBuildQueueRestoreTerminatingWorkerRemovedSizeClassNotTransplanted
// verifies that an idle terminating worker in a size class removed by the
// candidate's configuration is not recreated in the replacement queue,
// mirroring the existing behavior for drains.
func TestInMemoryBuildQueueRestoreTerminatingWorkerRemovedSizeClassNotTransplanted(t *testing.T) {
	now := time.Unix(1000, 0)
	bq := newBuildQueueForRestoreTest(t, &now, []uint32{1, 2})
	snapshot := &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
		InstanceNamePrefix: "main", Platform: platformForTesting,
		SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{
			SizeClass: 4,
			TerminatingWorkers: []*schedulerstate.TerminatingWorkerSnapshot{
				terminatingWorker(map[string]string{"id": "idle-terminating"}),
			},
		}},
	}}}
	require.NoError(t, bq.RestoreState(snapshot))
	workers := listWorkersForRestoreTest(t, bq, 2)
	require.Empty(t, workers.Workers, "idle terminating worker must not be transplanted into the replacement size class")
}

// TestInMemoryBuildQueueRestoreTerminatingExecutingWorkerDoesNotReceiveNewTask
// is the end-to-end repro for the bug: a worker marked terminating before a
// handover must not receive a queued task after completing the task it was
// executing at snapshot time.
func TestInMemoryBuildQueueRestoreTerminatingExecutingWorkerDoesNotReceiveNewTask(t *testing.T) {
	ctrl := gomock.NewController(t)
	now := time.Unix(1000, 0)
	bq, clock := newBuildQueueAndClockForRestoreTest(t, &now, []uint32{0})

	executingTask := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_EXECUTING)
	queuedTask := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	queuedTask.Operations[0].Name = "queued"
	queuedTask.DesiredState.ActionDigest.Hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	snapshot := snapshotForRestoreTest(0, executingTask, queuedTask)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(executingTask.ExecutingWorkerId),
	}
	require.NoError(t, bq.RestoreState(snapshot))

	// The worker reports completion of the task it was executing. Because it
	// is terminating, getNextTask must treat it as drained and block on the
	// idle synchronization interval instead of assigning the queued task.
	timer := mock.NewMockTimer(ctrl)
	wakeup := make(chan time.Time, 1)
	clock.EXPECT().NewTimer(time.Minute).Return(timer, wakeup)
	timer.EXPECT().Stop().Return(true)
	now = now.Add(time.Second)

	type syncResult struct {
		resp *remoteworker.SynchronizeResponse
		err  error
	}
	completeResult := make(chan syncResult, 1)
	go func() {
		resp, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
			InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 0,
			WorkerId: executingTask.ExecutingWorkerId,
			CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: executingTask.DesiredState.ActionDigest,
					ExecutionState: &remoteworker.CurrentState_Executing_Completed{
						Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}},
					},
				},
			}},
		})
		completeResult <- syncResult{resp, err}
	}()
	wakeup <- now
	select {
	case r := <-completeResult:
		require.NoError(t, r.err)
		require.NotNil(t, r.resp.DesiredState.GetIdle(), "terminating worker must go idle, not receive a new task")
	case <-time.After(5 * time.Second):
		t.Fatal("completion Synchronize did not return")
	}

	// The queued task must still be available for a non-terminating worker.
	response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 0,
		WorkerId:     map[string]string{"id": "replacement-worker"},
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
	})
	require.NoError(t, err)
	require.NotNil(t, response.DesiredState.GetExecuting())
	require.Equal(t, queuedTask.DesiredState.ActionDigest.Hash, response.DesiredState.GetExecuting().ActionDigest.Hash)
}

// TestInMemoryBuildQueueRestoreTerminatingIdleWorkerDoesNotReceiveNewTask
// verifies that an idle terminating worker recreated by RestoreState does
// not pick up a queued task on its first Synchronize; the task goes to a
// non-terminating worker instead.
func TestInMemoryBuildQueueRestoreTerminatingIdleWorkerDoesNotReceiveNewTask(t *testing.T) {
	ctrl := gomock.NewController(t)
	now := time.Unix(1000, 0)
	bq, clock := newBuildQueueAndClockForRestoreTest(t, &now, []uint32{0})

	queuedTask := snapshotTaskForRestoreTest(remoteexecution.ExecutionStage_QUEUED)
	terminatingID := map[string]string{"id": "idle-terminating"}
	snapshot := snapshotForRestoreTest(0, queuedTask)
	snapshot.PlatformQueues[0].SizeClassQueues[0].TerminatingWorkers = []*schedulerstate.TerminatingWorkerSnapshot{
		terminatingWorker(terminatingID),
	}
	require.NoError(t, bq.RestoreState(snapshot))

	// The terminating worker synchronizes while idle. It must be drained and
	// block on the idle synchronization interval, not receive the queued task.
	timer := mock.NewMockTimer(ctrl)
	wakeup := make(chan time.Time, 1)
	clock.EXPECT().NewTimer(time.Minute).Return(timer, wakeup)
	timer.EXPECT().Stop().Return(true)
	now = now.Add(time.Second)

	type syncResult struct {
		resp *remoteworker.SynchronizeResponse
		err  error
	}
	completeResult := make(chan syncResult, 1)
	go func() {
		resp, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
			InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 0,
			WorkerId:     terminatingID,
			CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
		})
		completeResult <- syncResult{resp, err}
	}()
	wakeup <- now
	select {
	case r := <-completeResult:
		require.NoError(t, r.err)
		require.NotNil(t, r.resp.DesiredState.GetIdle(), "terminating worker must go idle, not receive a new task")
	case <-time.After(5 * time.Second):
		t.Fatal("idle Synchronize did not return")
	}

	// The queued task must still be available for a non-terminating worker.
	response, err := bq.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{
		InstanceNamePrefix: "main", Platform: platformForTesting, SizeClass: 0,
		WorkerId:     map[string]string{"id": "replacement-worker"},
		CurrentState: &remoteworker.CurrentState{WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}}},
	})
	require.NoError(t, err)
	require.NotNil(t, response.DesiredState.GetExecuting())
	require.Equal(t, queuedTask.DesiredState.ActionDigest.Hash, response.DesiredState.GetExecuting().ActionDigest.Hash)
}

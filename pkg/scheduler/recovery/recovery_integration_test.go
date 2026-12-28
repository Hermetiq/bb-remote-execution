package recovery_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerstate"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/recovery"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	journalEnv   = "BB_TEST_SCHEDULER_JOURNAL"
	snapshotsEnv = "BB_TEST_SCHEDULER_SNAPSHOTS"
)

var actionDigest = &remoteexecution.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 123}

type actionReader struct{}

func (actionReader) Read(context.Context, digest.Digest) (*remoteexecution.Action, error) {
	return &remoteexecution.Action{CommandDigest: &remoteexecution.Digest{Hash: strings.Repeat("b", 64), SizeBytes: 42}}, nil
}

func newQueue(t *testing.T, busyInterval time.Duration) *scheduler.InMemoryBuildQueue {
	t.Helper()
	allow := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	router := routing.NewSimpleActionRouter(platform.NewStaticKeyExtractor(nil), nil,
		initialsizeclass.NewFallbackAnalyzer(initialsizeclass.NewActionTimeoutExtractor(time.Minute, time.Minute)))
	queue := scheduler.NewInMemoryBuildQueue(actionReader{}, clock.SystemClock, uuid.NewRandom,
		&scheduler.InMemoryBuildQueueConfiguration{
			ExecutionUpdateInterval:              time.Minute,
			OperationWithNoWaitersTimeout:        time.Minute,
			PlatformQueueWithNoWorkersTimeout:    time.Minute,
			BusyWorkerSynchronizationInterval:    busyInterval,
			GetIdleWorkerSynchronizationInterval: func() time.Duration { return 0 },
			WorkerTaskRetryCount:                 9,
			WorkerWithNoSynchronizationsTimeout:  time.Minute,
			WorkerAdoptionTimeout:                time.Minute,
		}, router, allow, allow, allow, allow)
	require.NoError(t, queue.RegisterPredeclaredPlatformQueue(digest.EmptyInstanceName, nil, nil, 0, 0, []uint32{0}))
	t.Cleanup(queue.RemoveMetrics)
	return queue
}

// dispatchRecorder is a test-only journal for one task and one dispatch.
// Capture the queued checkpoint before Synchronize, then durably record
// the scheduler's actual assignment before the worker can see it.
type dispatchRecorder struct {
	*scheduler.LeaderGate
	stores
	position recovery.Position
}

func (r *dispatchRecorder) Synchronize(ctx context.Context, request *remoteworker.SynchronizeRequest) (*remoteworker.SynchronizeResponse, error) {
	before, err := r.BuildQueue().Snapshot()
	if err != nil {
		return nil, err
	}
	checkpoint, err := proto.Marshal(before)
	if err != nil {
		return nil, err
	}
	reference, err := r.snapshots.Put(ctx, checkpoint)
	if err != nil {
		return nil, err
	}
	// This single-dispatch fixture has two records after the initial
	// claim, a checkpoint reference and the assigned task.
	cut, err := r.journal.Append(ctx, r.position, []byte(reference))
	if err != nil {
		return nil, err
	}
	response, err := r.LeaderGate.Synchronize(ctx, request)
	if err != nil {
		return nil, err
	}
	after, err := r.BuildQueue().Snapshot()
	if err != nil {
		return nil, err
	}
	tasks, err := snapshotTasks(after)
	if err != nil {
		return nil, err
	}
	assignment, err := proto.Marshal(tasks[0])
	if err != nil {
		return nil, err
	}
	if _, err := r.journal.Append(ctx, cut, assignment); err != nil {
		return nil, err
	}
	return response, nil
}

func snapshotTasks(snapshot *schedulerstate.Snapshot) ([]*schedulerstate.TaskSnapshot, error) {
	if len(snapshot.PlatformQueues) != 1 || len(snapshot.PlatformQueues[0].SizeClassQueues) != 1 {
		return nil, fmt.Errorf("expected one platform and size class")
	}
	tasks := snapshot.PlatformQueues[0].SizeClassQueues[0].Tasks
	if len(tasks) != 1 || len(tasks[0].Operations) != 1 {
		return nil, fmt.Errorf("expected one task with one operation")
	}
	return tasks, nil
}

func serveIncumbent(t *testing.T, target backendTarget) {
	storage := openStores(t, target)
	position, err := storage.journal.Claim(t.Context(), 0, []byte("incumbent"))
	require.NoError(t, err)

	// The first busy heartbeat is due immediately, so the worker can
	// observe the outage without a wall-clock sleep.
	gate := scheduler.NewLeaderGate(newQueue(t, 0), nil, scheduler.GateRoleLeader, nil)
	s := grpc.NewServer()
	remoteexecution.RegisterExecutionServer(s, gate)
	remoteworker.RegisterOperationQueueServer(s, &dispatchRecorder{LeaderGate: gate, stores: storage, position: position})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	fmt.Println(listener.Addr())
	require.NoError(t, s.Serve(listener))
}

func startIncumbent(t *testing.T, ctx context.Context, target backendTarget) (*exec.Cmd, string) {
	t.Helper()
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestSchedulerRecoveryAfterDispatch$")
	cmd.Env = append(os.Environ(), journalEnv+"="+target.journal, snapshotsEnv+"="+target.snapshots)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	address, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(t, err, "scheduler exited before listening")
	return cmd, strings.TrimSpace(address)
}

func dialScheduler(t *testing.T, address string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func restoreSuccessor(t *testing.T, ctx context.Context, storage stores, name string) *grpc.ClientConn {
	t.Helper()
	tail, err := storage.journal.Tail(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), tail, "expected a writer claim, checkpoint and dispatch")
	claim, err := storage.journal.Claim(ctx, tail, []byte("successor"))
	require.NoError(t, err)
	reference, err := storage.journal.Read(ctx, claim.Sequence-2)
	require.NoError(t, err)
	data, err := storage.snapshots.Get(ctx, string(reference))
	require.NoError(t, err)
	var snapshot schedulerstate.Snapshot
	require.NoError(t, proto.Unmarshal(data, &snapshot))
	tasks, err := snapshotTasks(&snapshot)
	require.NoError(t, err)
	require.Equal(t, remoteexecution.ExecutionStage_QUEUED, tasks[0].Stage)
	require.Equal(t, name, tasks[0].Operations[0].Name)

	record, err := storage.journal.Read(ctx, claim.Sequence-1)
	require.NoError(t, err)
	var assignment schedulerstate.TaskSnapshot
	require.NoError(t, proto.Unmarshal(record, &assignment))
	require.Equal(t, remoteexecution.ExecutionStage_EXECUTING, assignment.Stage)
	require.Len(t, assignment.Operations, 1)
	require.Equal(t, name, assignment.Operations[0].Name)
	require.Equal(t, map[string]string{"id": "original"}, assignment.ExecutingWorkerId)
	tasks[0] = &assignment

	queue := newQueue(t, time.Minute)
	require.NoError(t, queue.RestoreState(&snapshot))
	gate := scheduler.NewLeaderGate(queue, nil, scheduler.GateRoleLeader, nil)
	s := grpc.NewServer()
	remoteexecution.RegisterExecutionServer(s, gate)
	remoteworker.RegisterOperationQueueServer(s, gate)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = s.Serve(listener) }()
	t.Cleanup(s.Stop)
	return dialScheduler(t, listener.Addr().String())
}

// Change the RPC destination without replacing the BuildClient or its executor.
type workerEndpoint struct {
	remoteworker.OperationQueueClient
	lastDesired *remoteworker.DesiredState
}

func (e *workerEndpoint) Synchronize(ctx context.Context, request *remoteworker.SynchronizeRequest, opts ...grpc.CallOption) (*remoteworker.SynchronizeResponse, error) {
	response, err := e.OperationQueueClient.Synchronize(ctx, request, opts...)
	e.lastDesired = response.GetDesiredState()
	return response, err
}

type blockingExecutor struct {
	starts  atomic.Int32
	started chan context.Context
	finish  chan struct{}
}

func (*blockingExecutor) CheckReadiness(context.Context) error { return nil }

func (e *blockingExecutor) Execute(ctx context.Context, _ pool.FilePool, _ access.UnreadDirectoryMonitor, _ digest.Function, request *remoteworker.DesiredState_Executing, _ chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
	start := e.starts.Add(1)
	if start == 1 {
		e.started <- ctx
	}
	select {
	case <-ctx.Done():
		return &remoteexecution.ExecuteResponse{Status: status.FromContextError(ctx.Err()).Proto()}
	case <-e.finish:
		response := builder.NewDefaultExecuteResponse(request)
		response.Result.StdoutRaw = []byte(fmt.Sprintf("execution %d", start))
		return response
	}
}

func TestSchedulerRecoveryAfterDispatch(t *testing.T) {
	if journal := os.Getenv(journalEnv); journal != "" {
		serveIncumbent(t, backendTarget{journal: journal, snapshots: os.Getenv(snapshotsEnv)})
		return
	}

	withBackends(t, testSchedulerRecoveryAfterDispatch)
}

func testSchedulerRecoveryAfterDispatch(t *testing.T, target backendTarget) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	incumbent, address := startIncumbent(t, ctx, target)
	conn := dialScheduler(t, address)
	execute, err := remoteexecution.NewExecutionClient(conn).Execute(ctx, &remoteexecution.ExecuteRequest{ActionDigest: actionDigest})
	require.NoError(t, err)
	queued, err := execute.Recv()
	require.NoError(t, err)
	require.NotEmpty(t, queued.Name)
	require.False(t, queued.Done)

	endpoint := &workerEndpoint{OperationQueueClient: remoteworker.NewOperationQueueClient(conn)}
	executor := &blockingExecutor{started: make(chan context.Context, 1), finish: make(chan struct{})}
	release := sync.OnceFunc(func() { close(executor.finish) })
	defer release()
	worker := builder.NewBuildClient(endpoint, executor, nil, clock.SystemClock, map[string]string{"id": "original"}, digest.EmptyInstanceName, nil, 0)
	idle, err := worker.Run(ctx)
	require.NoError(t, err)
	require.False(t, idle)
	var execution context.Context
	select {
	case execution = <-executor.started:
	case <-ctx.Done():
		t.Fatal("worker never started the action")
	}

	// No SIGTERM, peer handover or final checkpoint. The existing Execute
	// stream must break and the same worker must survive a failed heartbeat.
	require.NoError(t, incumbent.Process.Kill())
	var exitError *exec.ExitError
	require.ErrorAs(t, incumbent.Wait(), &exitError)
	require.NoError(t, ctx.Err())
	for {
		update, err := execute.Recv()
		if err != nil {
			require.Equal(t, codes.Unavailable, status.Code(err))
			break
		}
		require.False(t, update.Done)
	}
	_, err = worker.Run(ctx)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, execution.Err())

	successor := restoreSuccessor(t, ctx, openStores(t, target), queued.Name)
	endpoint.OperationQueueClient = remoteworker.NewOperationQueueClient(successor)
	wait, err := remoteexecution.NewExecutionClient(successor).WaitExecution(ctx, &remoteexecution.WaitExecutionRequest{Name: queued.Name})
	require.NoError(t, err)
	running, err := wait.Recv()
	require.NoError(t, err)
	require.Equal(t, queued.Name, running.Name)
	require.False(t, running.Done)
	var metadata remoteexecution.ExecuteOperationMetadata
	require.NoError(t, running.Metadata.UnmarshalTo(&metadata))
	require.Equal(t, remoteexecution.ExecutionStage_EXECUTING, metadata.Stage)
	require.True(t, proto.Equal(actionDigest, metadata.ActionDigest))

	// A redispatch would cause BuildClient.startExecution to cancel the
	// original context, even if the action digest remained the same.
	idle, err = worker.Run(ctx)
	require.NoError(t, err)
	require.False(t, idle)
	require.NoError(t, execution.Err(), "adoption canceled the original action")
	require.Nil(t, endpoint.lastDesired, "adoption must not issue a new command")
	release()
	idle, err = worker.Run(ctx)
	require.NoError(t, err)
	require.True(t, idle)
	completed, err := wait.Recv()
	require.NoError(t, err)
	require.True(t, completed.Done)
	require.Equal(t, queued.Name, completed.Name)
	var result remoteexecution.ExecuteResponse
	require.NoError(t, completed.GetResponse().UnmarshalTo(&result))
	require.NoError(t, status.ErrorProto(result.Status))
	require.Equal(t, "execution 1", string(result.GetResult().GetStdoutRaw()))
	require.Equal(t, int32(1), executor.starts.Load())
	_, err = wait.Recv()
	require.ErrorIs(t, err, io.EOF)
}

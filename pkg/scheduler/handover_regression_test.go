package scheduler_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/coordinator"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerhandover"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerstate"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newHandoverTestQueue() *scheduler.InMemoryBuildQueue {
	a := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	config := buildQueueConfigurationForTesting
	return scheduler.NewInMemoryBuildQueue(nil, clock.SystemClock, uuid.NewRandom, &config, nil, a, a, a, a)
}

// handoverTestSnapshot returns a snapshot containing a single queued
// task with a single operation named "operation".
func handoverTestSnapshot() *schedulerstate.Snapshot {
	return &schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
		InstanceNamePrefix: "main", SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{Tasks: []*schedulerstate.TaskSnapshot{{
			InstanceName: "main", Stage: remoteexecution.ExecutionStage_QUEUED,
			DesiredState: &remoteworker.DesiredState_Executing{
				DigestFunction: remoteexecution.DigestFunction_SHA256,
				ActionDigest:   &remoteexecution.Digest{Hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 1},
				Action:         &remoteexecution.Action{}, QueuedTimestamp: timestamppb.Now(),
			}, Operations: []*schedulerstate.OperationSnapshot{{Name: "operation"}},
		}}}},
	}}}
}

func restoreHandoverTestOperation(t *testing.T, q *scheduler.InMemoryBuildQueue) {
	t.Helper()
	require.NoError(t, q.RestoreState(handoverTestSnapshot()))
}

type blockedExecutionStream struct {
	grpc.ServerStream
	ctx              context.Context
	started, release chan struct{}
	once             sync.Once
}

func (s *blockedExecutionStream) Context() context.Context { return s.ctx }
func (s *blockedExecutionStream) Send(*longrunningpb.Operation) error {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestLeaderGateEmptyWaitExecution(t *testing.T) {
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleLeader, nil)
	err := gate.WaitExecution(&remoteexecution.WaitExecutionRequest{}, &blockedExecutionStream{ctx: context.Background()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestLeaderGateHandoverWithBlockedClientSend(t *testing.T) {
	q := newHandoverTestQueue()
	restoreHandoverTestOperation(t, q)
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &blockedExecutionStream{ctx: ctx, started: make(chan struct{}), release: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- gate.WaitExecution(&remoteexecution.WaitExecutionRequest{Name: "operation"}, stream) }()
	select {
	case <-stream.started:
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not start")
	}
	takeoverCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	require.NoError(t, gate.BeginHandoverContext(takeoverCtx), "client backpressure must not prevent queue quiescence")
	require.Equal(t, scheduler.GateRoleHandingOver, gate.Role())
	gate.AbortHandover()
	cancel()
	select {
	case <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("client call did not terminate")
	}
}

type coordinatorTestServer struct {
	coordinator.UnimplementedCoordinatorServer
	watch func(*coordinator.WatchRequest, coordinator.Coordinator_WatchServer) error
}

func (s *coordinatorTestServer) Watch(req *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
	return s.watch(req, stream)
}

func testGRPCConnection(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.Dial("bufnet", grpc.WithInsecure(), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestCoordinatorLoopFailedTakeoverNeverReady(t *testing.T) {
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		coordinator.RegisterCoordinatorServer(server, &coordinatorTestServer{watch: func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
			if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_TAKE_OVER, Leader: &schedulerhandover.LeaderEndpoints{LeaderId: "old"}}); err != nil {
				return err
			}
			<-stream.Context().Done()
			return stream.Context().Err()
		}})
	})
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ready atomic.Bool
	err := scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(conn), &schedulerhandover.LeaderEndpoints{LeaderId: "new"}, time.Millisecond, scheduler.DefaultHandoverPeerTimeout, func() { ready.Store(true) }, nil)
	require.Error(t, err)
	require.False(t, ready.Load())
	require.Equal(t, scheduler.GateRoleFenced, gate.Role())
}

func TestCoordinatorLoopWatchFailurePermanentlyFences(t *testing.T) {
	disconnect := make(chan struct{})
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		coordinator.RegisterCoordinatorServer(server, &coordinatorTestServer{watch: func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
			if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_LEADER}); err != nil {
				return err
			}
			select {
			case <-disconnect:
				return status.Error(codes.Unavailable, "coordinator connection lost")
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}})
	})
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, nil)
	ready, result := make(chan struct{}), make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		result <- scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(conn), &schedulerhandover.LeaderEndpoints{LeaderId: "self"}, time.Millisecond, scheduler.DefaultHandoverPeerTimeout, func() { close(ready) }, nil)
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("never became ready")
	}
	close(disconnect)
	select {
	case err := <-result:
		require.Error(t, err)
	case <-ctx.Done():
		t.Fatal("Watch failure did not stop scheduler")
	}
	require.Equal(t, scheduler.GateRoleFenced, gate.Role())
	gate.SetLeader(nil)
	require.Equal(t, scheduler.GateRoleFenced, gate.Role(), "stale state must not regain leadership")
}

type transferCoordinatorClient struct {
	coordinator.CoordinatorClient
	transfer func(context.Context, *coordinator.TransferLeadershipRequest) (*coordinator.TransferLeadershipResponse, error)
	get      func(context.Context, *coordinator.GetLeadershipRequest) (*coordinator.WatchResponse, error)
}

func (c *transferCoordinatorClient) TransferLeadership(ctx context.Context, r *coordinator.TransferLeadershipRequest, _ ...grpc.CallOption) (*coordinator.TransferLeadershipResponse, error) {
	return c.transfer(ctx, r)
}

func (c *transferCoordinatorClient) GetLeadership(ctx context.Context, r *coordinator.GetLeadershipRequest, _ ...grpc.CallOption) (*coordinator.WatchResponse, error) {
	return c.get(ctx, r)
}

type lostTransferServer struct {
	schedulerhandover.UnimplementedHandoverServer
	inner *scheduler.HandoverServer
}

func (s *lostTransferServer) TakeOver(stream schedulerhandover.Handover_TakeOverServer) error {
	return s.inner.TakeOver(&lostTransferStream{Handover_TakeOverServer: stream})
}

type lostTransferStream struct {
	schedulerhandover.Handover_TakeOverServer
}

func (s *lostTransferStream) Send(msg *schedulerhandover.HandoverLeaderToClient) error {
	if msg.GetLeadershipTransferred() != nil {
		return status.Error(codes.Unavailable, "leadership transfer response lost")
	}
	return s.Handover_TakeOverServer.Send(msg)
}

func handoverTestEndpoints(id string) *schedulerhandover.LeaderEndpoints {
	return &schedulerhandover.LeaderEndpoints{LeaderId: id, ClientEndpoint: id, WorkerEndpoint: id, StateEndpoint: id, HandoverEndpoint: id}
}

func TestHandoverResolvesAmbiguousTransfer(t *testing.T) {
	for _, scenario := range []struct {
		name                                         string
		casError, dropResponse, unresolved, rejected bool
	}{
		{name: "CAS response lost", casError: true},
		{name: "handover response lost", dropResponse: true},
		{name: "unresolved CAS fences", casError: true, unresolved: true},
		{name: "confirmed rejection resumes old leader", casError: true, rejected: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			oldEndpoints, newEndpoints := handoverTestEndpoints("old"), handoverTestEndpoints("new")
			oldGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleLeader, oldEndpoints)
			newGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, oldEndpoints)
			oldCoordinator := &transferCoordinatorClient{
				transfer: func(context.Context, *coordinator.TransferLeadershipRequest) (*coordinator.TransferLeadershipResponse, error) {
					if scenario.casError {
						return nil, status.Error(codes.Unavailable, "CAS response unavailable")
					}
					return &coordinator.TransferLeadershipResponse{NewEpoch: 8}, nil
				},
				get: func(_ context.Context, _ *coordinator.GetLeadershipRequest) (*coordinator.WatchResponse, error) {
					if scenario.unresolved {
						return nil, status.Error(codes.Unavailable, "Lease unavailable")
					}
					if scenario.rejected {
						return &coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: oldEndpoints, LeaseEpoch: 7}, nil
					}
					return &coordinator.WatchResponse{Role: coordinator.Role_FOLLOWER, Leader: newEndpoints, LeaseEpoch: 8}, nil
				},
			}
			newCoordinator := &transferCoordinatorClient{get: func(ctx context.Context, r *coordinator.GetLeadershipRequest) (*coordinator.WatchResponse, error) {
				return oldCoordinator.get(ctx, r)
			}}
			conn := testGRPCConnection(t, func(server *grpc.Server) {
				handler := scheduler.NewHandoverServer(oldGate, oldCoordinator, scheduler.DefaultHandoverPeerTimeout)
				if scenario.dropResponse {
					schedulerhandover.RegisterHandoverServer(server, &lostTransferServer{inner: handler})
				} else {
					schedulerhandover.RegisterHandoverServer(server, handler)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := scheduler.ExecuteTakeOver(ctx, newGate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, newCoordinator, newEndpoints, oldEndpoints, 7, scheduler.DefaultHandoverPeerTimeout)
			if scenario.unresolved || scenario.rejected {
				require.Error(t, err)
				require.Equal(t, scheduler.GateRoleFollower, newGate.Role())
				if scenario.unresolved {
					require.Equal(t, scheduler.GateRoleFenced, oldGate.Role())
				} else {
					require.Equal(t, scheduler.GateRoleLeader, oldGate.Role())
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, scheduler.GateRoleLeader, newGate.Role())
				require.Equal(t, scheduler.GateRoleRetired, oldGate.Role())
			}
		})
	}
}

func TestLeaderGateCanceledQuiescenceResumesLeader(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var enterOnce sync.Once
	a := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { enterOnce.Do(func() { close(entered) }); <-release; return false })
	config := buildQueueConfigurationForTesting
	q := scheduler.NewInMemoryBuildQueue(nil, clock.SystemClock, uuid.NewRandom, &config, nil, a, a, a, a)
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, nil)
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		_, _ = gate.Synchronize(context.Background(), &remoteworker.SynchronizeRequest{InstanceNamePrefix: "main", WorkerId: map[string]string{"worker": "one"}})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("local call never started")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err := gate.BeginHandoverContext(ctx)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.Equal(t, scheduler.GateRoleLeader, gate.Role())
	close(release)
	select {
	case <-callDone:
	case <-time.After(5 * time.Second):
		t.Fatal("local call did not exit")
	}
}

// startHandoverServer serves a HandoverServer for gate, and returns a
// client for it.
func startHandoverServer(t *testing.T, gate *scheduler.LeaderGate, peerTimeout time.Duration) schedulerhandover.HandoverClient {
	t.Helper()
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, scheduler.NewHandoverServer(gate, nil, peerTimeout))
	})
	return schedulerhandover.NewHandoverClient(conn)
}

// beginTakeOverAndReceiveSnapshot acts as a candidate that starts a
// takeover and receives the full snapshot, without acknowledging it.
func beginTakeOverAndReceiveSnapshot(t *testing.T, stream schedulerhandover.Handover_TakeOverClient) {
	t.Helper()
	require.NoError(t, stream.Send(&schedulerhandover.HandoverClientToLeader{
		Message: &schedulerhandover.HandoverClientToLeader_Begin{
			Begin: &schedulerhandover.HandoverClientToLeader_BeginRequest{
				Candidate:     handoverTestEndpoints("new"),
				ExpectedEpoch: 7,
			},
		},
	}))
	for {
		msg, err := stream.Recv()
		require.NoError(t, err)
		if msg.GetSnapshotChunk().GetIsLast() {
			return
		}
	}
}

// receiveHandoverError waits for the leader to terminate a takeover
// stream. The client's context has no deadline of its own, so that a
// DeadlineExceeded error can only originate from the leader.
func receiveHandoverError(t *testing.T, stream schedulerhandover.Handover_TakeOverClient) error {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("leader kept waiting for the candidate")
		return nil
	}
}

func TestHandoverServerUnfreezesWhenCandidateStopsResponding(t *testing.T) {
	// A candidate that receives the snapshot and then hangs without
	// closing its connection (e.g., because its node failed) must not
	// keep the leader frozen. The leader must resume serving locally.
	q := newHandoverTestQueue()
	restoreHandoverTestOperation(t, q)
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, handoverTestEndpoints("old"))
	client := startHandoverServer(t, gate, 100*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := client.TakeOver(ctx)
	require.NoError(t, err)
	beginTakeOverAndReceiveSnapshot(t, stream)
	require.Equal(t, scheduler.GateRoleHandingOver, gate.Role())

	err = receiveHandoverError(t, stream)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "leader must give up on the unresponsive candidate")
	require.Eventually(t, func() bool { return gate.Role() == scheduler.GateRoleLeader }, 5*time.Second, time.Millisecond)

	// Callers that were parked during the handover attempt are served
	// locally again.
	response, err := gate.GetOperation(ctx, &buildqueuestate.GetOperationRequest{OperationName: "operation"})
	require.NoError(t, err)
	require.NotNil(t, response.Operation)
}

func TestHandoverServerRetiresWhenActivationIsNotAcknowledged(t *testing.T) {
	// Once leadership has been transferred, the old leader must not
	// keep callers parked indefinitely while waiting for the candidate
	// to acknowledge activation. The Lease belongs to the candidate, so
	// the old leader retires.
	q := newHandoverTestQueue()
	restoreHandoverTestOperation(t, q)
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, handoverTestEndpoints("old"))
	client := startHandoverServer(t, gate, 100*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := client.TakeOver(ctx)
	require.NoError(t, err)
	beginTakeOverAndReceiveSnapshot(t, stream)
	require.NoError(t, stream.Send(&schedulerhandover.HandoverClientToLeader{
		Message: &schedulerhandover.HandoverClientToLeader_RestoredAck_{
			RestoredAck: &schedulerhandover.HandoverClientToLeader_RestoredAck{Success: true},
		},
	}))
	msg, err := stream.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 8, msg.GetLeadershipTransferred().GetEpoch())
	require.Equal(t, scheduler.GateRoleHandingOver, gate.Role(), "callers stay parked until activation")

	err = receiveHandoverError(t, stream)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.Eventually(t, func() bool { return gate.Role() == scheduler.GateRoleRetired }, 5*time.Second, time.Millisecond)
}

// scriptedHandoverServer acts as a leader that sends a single,
// predefined snapshot chunk, and records the candidate's response.
type scriptedHandoverServer struct {
	schedulerhandover.UnimplementedHandoverServer
	chunk *schedulerhandover.HandoverLeaderToClient_SnapshotChunk
	acks  chan *schedulerhandover.HandoverClientToLeader_RestoredAck
}

func (s *scriptedHandoverServer) TakeOver(stream schedulerhandover.Handover_TakeOverServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
		Message: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk_{SnapshotChunk: s.chunk},
	}); err != nil {
		return err
	}
	msg, err := stream.Recv()
	if err != nil {
		return err
	}
	s.acks <- msg.GetRestoredAck()
	return nil
}

func TestExecuteTakeOverRejectsIncompleteSnapshot(t *testing.T) {
	// The leader announces how many tasks and operations its snapshot
	// contains. A candidate must not restore and serve a snapshot that
	// is missing some of them.
	snapshotBytes, err := proto.Marshal(handoverTestSnapshot())
	require.NoError(t, err)
	leader := &scriptedHandoverServer{
		chunk: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk{
			Data:            snapshotBytes,
			IsLast:          true,
			TasksCount:      2,
			OperationsCount: 2,
		},
		acks: make(chan *schedulerhandover.HandoverClientToLeader_RestoredAck, 1),
	}
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, leader)
	})
	q := newHandoverTestQueue()
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleFollower, handoverTestEndpoints("old"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = scheduler.ExecuteTakeOver(ctx, gate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, nil, handoverTestEndpoints("new"), handoverTestEndpoints("old"), 7, scheduler.DefaultHandoverPeerTimeout)
	require.Equal(t, codes.DataLoss, status.Code(err))

	select {
	case ack := <-leader.acks:
		require.False(t, ack.GetSuccess(), "the leader must be told to unfreeze")
	case <-ctx.Done():
		t.Fatal("candidate did not report the failed restore")
	}
	require.Equal(t, scheduler.GateRoleFollower, gate.Role())
	_, err = q.GetOperation(ctx, &buildqueuestate.GetOperationRequest{OperationName: "operation"})
	require.Equal(t, codes.NotFound, status.Code(err), "the incomplete snapshot must not be restored")
}

func TestLeaderGateDoesNotReplayCompletedCall(t *testing.T) {
	// A local call that completes successfully just as a handover
	// interrupts it has already taken effect. It must return its
	// result instead of waiting for the handover and running again.
	entered, release := make(chan struct{}), make(chan struct{})
	var authorizations atomic.Int32
	a := auth.NewStaticAuthorizer(func(digest.InstanceName) bool {
		if authorizations.Add(1) == 1 {
			close(entered)
			<-release
		}
		return true
	})
	config := buildQueueConfigurationForTesting
	q := scheduler.NewInMemoryBuildQueue(nil, clock.SystemClock, uuid.NewRandom, &config, nil, a, a, a, a)
	require.NoError(t, q.RegisterPredeclaredPlatformQueue(util.Must(digest.NewInstanceName("main")), platformForTesting, nil, 0, 0, []uint32{0}))
	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, nil)
	defer gate.AbortHandover()

	addDrainResult := make(chan error, 1)
	go func() {
		_, err := gate.AddDrain(context.Background(), &buildqueuestate.AddOrRemoveDrainRequest{
			SizeClassQueueName: &buildqueuestate.SizeClassQueueName{
				PlatformQueueName: &buildqueuestate.PlatformQueueName{InstanceNamePrefix: "main", Platform: platformForTesting},
			},
			WorkerIdPattern: map[string]string{"worker": "a"},
		})
		addDrainResult <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("local call never started")
	}

	beginResult := make(chan error, 1)
	go func() { beginResult <- gate.BeginHandover() }()
	require.Eventually(t, func() bool { return gate.Role() == scheduler.GateRoleHandingOver }, 5*time.Second, time.Millisecond)
	close(release)

	select {
	case err := <-addDrainResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("completed call was parked to be replayed after the handover")
	}
	require.NoError(t, <-beginResult)
	require.EqualValues(t, 1, authorizations.Load(), "completed call must not run twice")

	// The drain was applied before the queue froze, so the snapshot
	// handed to the successor contains it.
	snapshot, err := q.Snapshot()
	require.NoError(t, err)
	require.Len(t, snapshot.PlatformQueues, 1)
	require.Len(t, snapshot.PlatformQueues[0].SizeClassQueues, 1)
	require.Len(t, snapshot.PlatformQueues[0].SizeClassQueues[0].Drains, 1)
}

type rejectingHandoverCoordinatorServer struct {
	coordinatorTestServer
	requests atomic.Int32
}

func (s *rejectingHandoverCoordinatorServer) RequestHandover(context.Context, *coordinator.RequestHandoverRequest) (*coordinator.RequestHandoverResponse, error) {
	s.requests.Add(1)
	return nil, status.Error(codes.Unavailable, "No peer scheduler available")
}

func TestCoordinatorLoopRateLimitsShutdownHandoverRequests(t *testing.T) {
	// A single-replica leader waits for its replacement on shutdown.
	// While no peer exists, it must not ask the coordinator for one
	// in a tight loop.
	self := handoverTestEndpoints("self")
	server := &rejectingHandoverCoordinatorServer{}
	server.watch = func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
		if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: self, LeaseEpoch: 1}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	conn := testGRPCConnection(t, func(grpcServer *grpc.Server) {
		coordinator.RegisterCoordinatorServer(grpcServer, server)
	})
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready, result := make(chan struct{}), make(chan error, 1)
	go func() {
		result <- scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(conn), self, 1500*time.Millisecond, scheduler.DefaultHandoverPeerTimeout, func() { close(ready) }, nil)
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not become ready")
	}
	cancel()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("drain period did not expire")
	}
	// Requests are sent at most once per second during the 1.5 second
	// drain period. Allow for scheduling delays, but not for retrying
	// every 100 milliseconds.
	requests := server.requests.Load()
	require.GreaterOrEqual(t, requests, int32(1))
	require.LessOrEqual(t, requests, int32(3))
}

func TestNewHandoverServerDefaultsNonPositivePeerTimeout(t *testing.T) {
	// Passing peerTimeout <= 0 must fall back to DefaultHandoverPeerTimeout
	// instead of creating an already-expired deadline on every TakeOver.
	qO := newHandoverTestQueue()
	restoreHandoverTestOperation(t, qO)
	gateO := scheduler.NewLeaderGate(qO, nil, scheduler.GateRoleLeader, handoverTestEndpoints("old"))
	connO := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, scheduler.NewHandoverServer(gateO, nil, 0))
	})

	qN := newHandoverTestQueue()
	gateN := scheduler.NewLeaderGate(qN, nil, scheduler.GateRoleFollower, handoverTestEndpoints("old"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, scheduler.ExecuteTakeOver(
		ctx,
		gateN,
		func(string) (grpc.ClientConnInterface, error) { return connO, nil },
		nil,
		handoverTestEndpoints("new"),
		handoverTestEndpoints("old"),
		7,
		scheduler.DefaultHandoverPeerTimeout,
	))
	require.Equal(t, scheduler.GateRoleLeader, gateN.Role())
	require.Equal(t, scheduler.GateRoleRetired, gateO.Role())
}

type blockingFinalExecutionStream struct {
	grpc.ServerStream
	ctx           context.Context
	finalStarted  chan struct{}
	releaseFinal  chan struct{}
	mu            sync.Mutex
	receivedCount int
	doneCount     int
}

func (s *blockingFinalExecutionStream) Context() context.Context { return s.ctx }
func (s *blockingFinalExecutionStream) Send(op *longrunningpb.Operation) error {
	if op.GetDone() {
		close(s.finalStarted)
		<-s.releaseFinal
	}
	s.mu.Lock()
	s.receivedCount++
	if op.GetDone() {
		s.doneCount++
	}
	s.mu.Unlock()
	return nil
}

func TestLeaderGateDoesNotSendDuplicateFinalResponseOnHandover(t *testing.T) {
	// If a handover interrupts a local WaitExecution right while its final
	// (Done: true) response is in flight on the stream, the gate must not
	// relay a second final response after the handover completes.
	q := newHandoverTestQueue()
	snap := handoverTestSnapshot()
	snap.PlatformQueues[0].SizeClassQueues[0].Tasks[0].Stage = remoteexecution.ExecutionStage_COMPLETED
	snap.PlatformQueues[0].SizeClassQueues[0].Tasks[0].DesiredState.Action = nil
	snap.PlatformQueues[0].SizeClassQueues[0].Tasks[0].ExecuteResponse = &remoteexecution.ExecuteResponse{
		Result: &remoteexecution.ActionResult{ExitCode: 0},
	}
	require.NoError(t, q.RestoreState(snap))

	gate := scheduler.NewLeaderGate(q, nil, scheduler.GateRoleLeader, handoverTestEndpoints("old"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream := &blockingFinalExecutionStream{
		ctx:          ctx,
		finalStarted: make(chan struct{}),
		releaseFinal: make(chan struct{}),
	}
	callResult := make(chan error, 1)
	go func() {
		callResult <- gate.WaitExecution(&remoteexecution.WaitExecutionRequest{Name: "operation"}, stream)
	}()

	select {
	case <-stream.finalStarted:
	case <-ctx.Done():
		t.Fatal("final Send did not start")
	}

	// Quiesce the queue while the final Send is still blocked on flow control.
	require.NoError(t, gate.BeginHandoverContext(ctx))
	// Now let the final Send complete successfully before releasing parked callers.
	close(stream.releaseFinal)
	gate.AbortHandover()

	select {
	case err := <-callResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("WaitExecution did not return")
	}

	stream.mu.Lock()
	defer stream.mu.Unlock()
	require.Equal(t, 1, stream.doneCount, "final Done Operation must be delivered at most once")
}

func TestLeaderGateDialerDoesNotHoldGateLock(t *testing.T) {
	// Dialing a peer endpoint must not hold g.mu, so concurrent Role() or
	// state transitions do not stall behind slow TLS/DNS initialization,
	// and concurrent dials for the same endpoint coalesce into one call.
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	var dialCount atomic.Int32
	var startOnce sync.Once

	leader := handoverTestEndpoints("leader")
	backendConn := testGRPCConnection(t, func(server *grpc.Server) {
		buildqueuestate.RegisterBuildQueueStateServer(server, newHandoverTestQueue())
	})
	gate := scheduler.NewLeaderGate(
		newHandoverTestQueue(),
		func(string) (grpc.ClientConnInterface, error) {
			dialCount.Add(1)
			startOnce.Do(func() { close(dialStarted) })
			<-releaseDial
			return backendConn, nil
		},
		scheduler.GateRoleFollower,
		leader,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := gate.ListPlatformQueues(ctx, nil)
			errs <- err
		}()
	}

	select {
	case <-dialStarted:
	case <-ctx.Done():
		t.Fatal("dialer was not invoked")
	}

	// Reading Role() must not block while dialer is in progress.
	roleDone := make(chan scheduler.GateRole, 1)
	go func() { roleDone <- gate.Role() }()
	select {
	case role := <-roleDone:
		require.Equal(t, scheduler.GateRoleFollower, role)
	case <-time.After(time.Second):
		t.Fatal("Role() blocked on in-flight dialer")
	}

	close(releaseDial)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, dialCount.Load(), "concurrent dials to the same endpoint must coalesce")
}

func TestCoordinatorLoopUpdatesRetiredLeaderOnChainedHandover(t *testing.T) {
	// If a retired scheduler (O -> N1) learns via Watch that leadership has
	// moved again (N1 -> N2), it must stay Retired while forwarding any
	// remaining callers to N2 rather than dead N1.
	self := handoverTestEndpoints("old")
	first := handoverTestEndpoints("first")
	second := handoverTestEndpoints("second")

	qSecond := newHandoverTestQueue()
	restoreHandoverTestOperation(t, qSecond)
	secondConn := testGRPCConnection(t, func(server *grpc.Server) {
		buildqueuestate.RegisterBuildQueueStateServer(server, qSecond)
	})

	sendSecondLeader := make(chan struct{})
	secondLeaderSent := make(chan struct{})
	coordConn := testGRPCConnection(t, func(server *grpc.Server) {
		coordinator.RegisterCoordinatorServer(server, &coordinatorTestServer{watch: func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
			if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: self, LeaseEpoch: 1}); err != nil {
				return err
			}
			select {
			case <-sendSecondLeader:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
			if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_FOLLOWER, Leader: second, LeaseEpoch: 3}); err != nil {
				return err
			}
			close(secondLeaderSent)
			<-stream.Context().Done()
			return stream.Context().Err()
		}})
	})

	gate := scheduler.NewLeaderGate(
		newHandoverTestQueue(),
		func(endpoint string) (grpc.ClientConnInterface, error) {
			if endpoint == second.GetStateEndpoint() {
				return secondConn, nil
			}
			return nil, status.Errorf(codes.Unavailable, "unexpected endpoint %s", endpoint)
		},
		scheduler.GateRoleFollower,
		nil,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	loopDone := make(chan error, 1)
	go func() {
		loopDone <- scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(coordConn), self, time.Second, scheduler.DefaultHandoverPeerTimeout, func() { close(ready) }, nil)
	}()

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not become ready")
	}

	require.NoError(t, gate.BeginHandover())
	gate.CommitHandover(first)
	require.Equal(t, scheduler.GateRoleRetired, gate.Role())

	close(sendSecondLeader)
	select {
	case <-secondLeaderSent:
	case <-time.After(5 * time.Second):
		t.Fatal("second leader Watch update not sent")
	}

	require.Eventually(t, func() bool {
		resp, err := gate.GetOperation(ctx, &buildqueuestate.GetOperationRequest{OperationName: "operation"})
		return err == nil && resp.GetOperation() != nil
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, scheduler.GateRoleRetired, gate.Role())

	cancel()
	select {
	case err := <-loopDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit")
	}
}

// delayedTransferServer is a fake leader that completes the snapshot and
// restore exchange immediately, then pauses before sending the
// LeadershipTransferred message. This models a slow-but-leader-tolerated
// TransferLeadership CAS, exercising the candidate's deadline during the
// window between restore acknowledgement and leadership transfer.
type delayedTransferServer struct {
	schedulerhandover.UnimplementedHandoverServer
	transferDelay time.Duration
}

func (s *delayedTransferServer) TakeOver(stream schedulerhandover.Handover_TakeOverServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
		Message: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk_{
			SnapshotChunk: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk{IsLast: true},
		},
	}); err != nil {
		return err
	}
	ack, err := stream.Recv()
	if err != nil {
		return err
	}
	if !ack.GetRestoredAck().GetSuccess() {
		return status.Error(codes.Aborted, "candidate failed to restore")
	}
	time.Sleep(s.transferDelay)
	if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
		Message: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred_{
			LeadershipTransferred: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred{Epoch: 8},
		},
	}); err != nil {
		return err
	}
	commit, err := stream.Recv()
	if err != nil {
		return err
	}
	if !commit.GetCommit().GetCommitted() {
		return status.Error(codes.Aborted, "candidate did not activate")
	}
	return nil
}

// TestExecuteTakeOverBudgetExceedsSinglePeerTimeout verifies that the
// candidate's overall deadline covers more than a single peerTimeout. The
// leader grants two separate peerTimeout windows plus the CAS window; a
// candidate bounded by only one peerTimeout expires while the leader still
// considers the handover healthy. Here the leadership transfer message
// arrives after several peerTimeouts, yet well inside the candidate's
// 2*peerTimeout+CAS deadline, so the candidate must wait and succeed.
func TestExecuteTakeOverBudgetExceedsSinglePeerTimeout(t *testing.T) {
	peerTimeout := 100 * time.Millisecond
	leader := &delayedTransferServer{transferDelay: 6 * peerTimeout}
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, leader)
	})
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, handoverTestEndpoints("old"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := scheduler.ExecuteTakeOver(ctx, gate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, nil, handoverTestEndpoints("new"), handoverTestEndpoints("old"), 7, peerTimeout)
	require.NoError(t, err)
	require.Equal(t, scheduler.GateRoleLeader, gate.Role())
}

// TestExecuteTakeOverSucceedsWithSlowCAS is the end-to-end reproduction of the
// budget mismatch: the real HandoverServer on the leader drives a
// TransferLeadership CAS that takes far longer than a single peerTimeout, but
// stays inside the leader's CAS window and the candidate's overall deadline.
// The candidate must not give up while the leader still considers the
// handover in progress; the old leader must retire onto a living successor.
//
// The fake coordinator's GetLeadership reflects the actual CAS state, so a
// candidate whose budget expired during the in-flight CAS (the bug) would
// resolve to the still-current old leader and fail with Unavailable.
func TestExecuteTakeOverSucceedsWithSlowCAS(t *testing.T) {
	peerTimeout := 100 * time.Millisecond
	oldEndpoints, newEndpoints := handoverTestEndpoints("old"), handoverTestEndpoints("new")
	oldGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleLeader, oldEndpoints)
	restoreHandoverTestOperation(t, oldGate.BuildQueue())

	// A CAS lasting an order of magnitude longer than peerTimeout, but well
	// inside the leader's CAS window (10s) and the candidate's deadline.
	casDelay := 1500 * time.Millisecond
	var casStarted, casCommitted atomic.Bool
	coord := &transferCoordinatorClient{
		transfer: func(context.Context, *coordinator.TransferLeadershipRequest) (*coordinator.TransferLeadershipResponse, error) {
			casStarted.Store(true)
			time.Sleep(casDelay)
			casCommitted.Store(true)
			return &coordinator.TransferLeadershipResponse{NewEpoch: 8}, nil
		},
		get: func(_ context.Context, _ *coordinator.GetLeadershipRequest) (*coordinator.WatchResponse, error) {
			// Until the CAS commits, the lease still names the old leader.
			if casCommitted.Load() {
				return &coordinator.WatchResponse{Role: coordinator.Role_FOLLOWER, Leader: newEndpoints, LeaseEpoch: 8}, nil
			}
			return &coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: oldEndpoints, LeaseEpoch: 7}, nil
		},
	}
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, scheduler.NewHandoverServer(oldGate, coord, peerTimeout))
	})

	newGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, oldEndpoints)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := scheduler.ExecuteTakeOver(ctx, newGate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, coord, newEndpoints, oldEndpoints, 7, peerTimeout)
	require.NoError(t, err)
	require.True(t, casStarted.Load(), "leader must have attempted the TransferLeadership CAS")
	require.Equal(t, scheduler.GateRoleLeader, newGate.Role(), "candidate must activate the restored queue")
	require.Equal(t, scheduler.GateRoleRetired, oldGate.Role(), "old leader must retire onto the living candidate")
}

// TestExecuteTakeOverFencesPendingTransferOnStreamBreak reproduces the race
// where the candidate's confirmation stream to the old leader fails while the
// leader's TransferLeadership CAS is still in flight at the coordinator. The
// candidate's resolution read (GetLeadership) must send FencePendingTransfer so
// that the pending CAS write is invalidated. Without fencing, the CAS commits
// after the candidate gives up, orphaning the lease on the dead candidate while
// the healthy old leader retires onto it. With fencing, the CAS is invalidated,
// and the old leader aborts the handover and resumes serving.
func TestExecuteTakeOverFencesPendingTransferOnStreamBreak(t *testing.T) {
	peerTimeout := 100 * time.Millisecond
	oldEndpoints, newEndpoints := handoverTestEndpoints("old"), handoverTestEndpoints("new")
	oldGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleLeader, oldEndpoints)
	restoreHandoverTestOperation(t, oldGate.BuildQueue())

	var (
		casStarted   = make(chan struct{})
		releaseCAS   = make(chan struct{})
		casCommitted atomic.Bool
		casFenced    atomic.Bool
		fenceFlagsMu sync.Mutex
		fenceFlags   []bool
	)
	coord := &transferCoordinatorClient{
		transfer: func(_ context.Context, _ *coordinator.TransferLeadershipRequest) (*coordinator.TransferLeadershipResponse, error) {
			close(casStarted)
			select {
			case <-releaseCAS:
			case <-time.After(5 * time.Second):
				return nil, status.Error(codes.DeadlineExceeded, "CAS timed out")
			}
			if casFenced.Load() {
				return nil, status.Error(codes.FailedPrecondition, "lease resource version changed")
			}
			casCommitted.Store(true)
			return &coordinator.TransferLeadershipResponse{NewEpoch: 8}, nil
		},
		get: func(_ context.Context, r *coordinator.GetLeadershipRequest) (*coordinator.WatchResponse, error) {
			fenceFlagsMu.Lock()
			fenceFlags = append(fenceFlags, r.GetFencePendingTransfer())
			fenceFlagsMu.Unlock()
			if r.GetFencePendingTransfer() {
				casFenced.Store(true)
			}
			if casCommitted.Load() {
				return &coordinator.WatchResponse{Role: coordinator.Role_FOLLOWER, Leader: newEndpoints, LeaseEpoch: 8}, nil
			}
			return &coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: oldEndpoints, LeaseEpoch: 7}, nil
		},
	}
	conn := testGRPCConnection(t, func(server *grpc.Server) {
		schedulerhandover.RegisterHandoverServer(server, scheduler.NewHandoverServer(oldGate, coord, peerTimeout))
	})

	newGate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, oldEndpoints)
	candidateCtx, candidateCancel := context.WithCancel(context.Background())
	defer candidateCancel()
	takeoverResult := make(chan error, 1)
	go func() {
		takeoverResult <- scheduler.ExecuteTakeOver(candidateCtx, newGate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, coord, newEndpoints, oldEndpoints, 7, peerTimeout)
	}()

	// Wait for the leader to enter the in-flight TransferLeadership CAS.
	select {
	case <-casStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("leader never started TransferLeadership CAS")
	}

	// Break the candidate's confirmation stream while the CAS is in flight.
	candidateCancel()

	// The candidate must give up after its resolution read. Its Unavailable
	// error is fatal by design ("restart after a failed attempt").
	select {
	case err := <-takeoverResult:
		require.Error(t, err)
		require.Equal(t, codes.Unavailable, status.Code(err))
	case <-time.After(5 * time.Second):
		t.Fatal("candidate did not return after stream break")
	}

	// Release the in-flight CAS. With fencing it must be invalidated; without
	// fencing it would commit and orphan the lease on the dead candidate.
	close(releaseCAS)

	// The candidate's resolution read must have fenced the pending transfer.
	fenceFlagsMu.Lock()
	require.NotEmpty(t, fenceFlags, "candidate must have called GetLeadership")
	require.True(t, fenceFlags[0], "candidate's resolution read must set FencePendingTransfer")
	fenceFlagsMu.Unlock()

	// The old leader must abort the handover and resume serving, not retire
	// onto the dead candidate.
	require.Eventually(t, func() bool {
		return oldGate.Role() == scheduler.GateRoleLeader
	}, 5*time.Second, time.Millisecond)
}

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
	"github.com/buildbarn/bb-remote-execution/pkg/proto/coordinator"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerhandover"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerstate"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newHandoverTestQueue() *scheduler.InMemoryBuildQueue {
	a := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	config := buildQueueConfigurationForTesting
	return scheduler.NewInMemoryBuildQueue(nil, clock.SystemClock, uuid.NewRandom, &config, nil, a, a, a, a)
}

func restoreHandoverTestOperation(t *testing.T, q *scheduler.InMemoryBuildQueue) {
	t.Helper()
	require.NoError(t, q.RestoreState(&schedulerstate.Snapshot{PlatformQueues: []*schedulerstate.PlatformQueueSnapshot{{
		InstanceNamePrefix: "main", SizeClassQueues: []*schedulerstate.SizeClassQueueSnapshot{{Tasks: []*schedulerstate.TaskSnapshot{{
			InstanceName: "main", Stage: remoteexecution.ExecutionStage_QUEUED,
			DesiredState: &remoteworker.DesiredState_Executing{
				DigestFunction: remoteexecution.DigestFunction_SHA256,
				ActionDigest:   &remoteexecution.Digest{Hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 1},
				Action:         &remoteexecution.Action{}, QueuedTimestamp: timestamppb.Now(),
			}, Operations: []*schedulerstate.OperationSnapshot{{Name: "operation"}},
		}}}},
	}}}))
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
	err := scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(conn), &schedulerhandover.LeaderEndpoints{LeaderId: "new"}, time.Millisecond, func() { ready.Store(true) }, nil)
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
		result <- scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(conn), &schedulerhandover.LeaderEndpoints{LeaderId: "self"}, time.Millisecond, func() { close(ready) }, nil)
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
	get      func(context.Context) (*coordinator.WatchResponse, error)
}

func (c *transferCoordinatorClient) TransferLeadership(ctx context.Context, r *coordinator.TransferLeadershipRequest, _ ...grpc.CallOption) (*coordinator.TransferLeadershipResponse, error) {
	return c.transfer(ctx, r)
}

func (c *transferCoordinatorClient) GetLeadership(ctx context.Context, _ *coordinator.GetLeadershipRequest, _ ...grpc.CallOption) (*coordinator.WatchResponse, error) {
	return c.get(ctx)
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
				get: func(context.Context) (*coordinator.WatchResponse, error) {
					if scenario.unresolved {
						return nil, status.Error(codes.Unavailable, "Lease unavailable")
					}
					if scenario.rejected {
						return &coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: oldEndpoints, LeaseEpoch: 7}, nil
					}
					return &coordinator.WatchResponse{Role: coordinator.Role_FOLLOWER, Leader: newEndpoints, LeaseEpoch: 8}, nil
				},
			}
			newCoordinator := &transferCoordinatorClient{get: func(ctx context.Context) (*coordinator.WatchResponse, error) { return oldCoordinator.get(ctx) }}
			conn := testGRPCConnection(t, func(server *grpc.Server) {
				handler := scheduler.NewHandoverServer(oldGate, oldCoordinator)
				if scenario.dropResponse {
					schedulerhandover.RegisterHandoverServer(server, &lostTransferServer{inner: handler})
				} else {
					schedulerhandover.RegisterHandoverServer(server, handler)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := scheduler.ExecuteTakeOver(ctx, newGate, func(string) (grpc.ClientConnInterface, error) { return conn, nil }, newCoordinator, newEndpoints, oldEndpoints, 7)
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

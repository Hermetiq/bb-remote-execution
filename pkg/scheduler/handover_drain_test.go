package scheduler_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/coordinator"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
)

type drainingCoordinatorTestServer struct {
	coordinatorTestServer
	requested chan struct{}
	once      sync.Once
}

func (s *drainingCoordinatorTestServer) RequestHandover(context.Context, *coordinator.RequestHandoverRequest) (*coordinator.RequestHandoverResponse, error) {
	s.once.Do(func() { close(s.requested) })
	return &coordinator.RequestHandoverResponse{}, nil
}

func TestCoordinatorLoopDrainsOnlyAfterHandoverAndPreservesWatch(t *testing.T) {
	self, successor := handoverTestEndpoints("self"), handoverTestEndpoints("successor")
	watchEnded, ready := make(chan struct{}), make(chan struct{})
	server := &drainingCoordinatorTestServer{requested: make(chan struct{})}
	server.watch = func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
		defer close(watchEnded)
		if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: self, LeaseEpoch: 1}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	connection := testGRPCConnection(t, func(grpcServer *grpc.Server) {
		coordinator.RegisterCoordinatorServer(grpcServer, server)
	})
	gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	releaseDrain := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDrain) }) }
	defer release()
	drainStarted := make(chan scheduler.GateRole, 1)
	var calls atomic.Int32
	result := make(chan error, 1)
	go func() {
		result <- scheduler.RunCoordinatorLoop(ctx, gate, nil, coordinator.NewCoordinatorClient(connection), self, 5*time.Second, scheduler.DefaultHandoverPeerTimeout,
			func() { close(ready) },
			func(drainCtx context.Context) error {
				calls.Add(1)
				drainStarted <- gate.Role()
				select {
				case <-releaseDrain:
					return nil
				case <-drainCtx.Done():
					return drainCtx.Err()
				}
			},
		)
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not become ready")
	}
	cancel() // SIGTERM must request handover before draining servers.
	select {
	case <-server.requested:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not request a handover")
	}
	require.Zero(t, calls.Load(), "leader must remain reachable for handover")
	require.NoError(t, gate.BeginHandover())
	select {
	case <-drainStarted:
		t.Fatal("servers began draining before the state transfer committed")
	case <-time.After(20 * time.Millisecond):
	}
	gate.AbortHandover()
	require.Zero(t, calls.Load(), "an aborted handover must not close the leader's servers")
	require.NoError(t, gate.BeginHandover())
	gate.CommitHandover(successor)
	select {
	case role := <-drainStarted:
		require.Equal(t, scheduler.GateRoleRetired, role)
	case <-time.After(5 * time.Second):
		t.Fatal("retired scheduler did not begin draining")
	}
	select {
	case <-watchEnded:
		t.Fatal("coordinator Watch ended while existing streams were still draining")
	case err := <-result:
		t.Fatalf("coordinator loop ended before drain completed: %v", err)
	default:
	}
	release()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not finish after drain completed")
	}
	require.EqualValues(t, 1, calls.Load())
	select {
	case <-watchEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator Watch was not released after shutdown")
	}
}

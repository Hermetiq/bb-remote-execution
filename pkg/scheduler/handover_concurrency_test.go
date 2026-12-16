package scheduler_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/coordinator"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerhandover"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type delayedSnapshotServer struct {
	schedulerhandover.UnimplementedHandoverServer
	started   chan struct{}
	release   chan struct{}
	activated chan struct{}
}

func (s *delayedSnapshotServer) TakeOver(stream schedulerhandover.Handover_TakeOverServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	close(s.started)
	select {
	case <-s.release:
	case <-stream.Context().Done():
		return stream.Context().Err()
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
		return status.Error(codes.Aborted, "candidate did not restore")
	}
	if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
		Message: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred_{
			LeadershipTransferred: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred{Epoch: 8},
		},
	}); err != nil {
		return err
	}
	ack, err = stream.Recv()
	if err != nil {
		return err
	}
	if !ack.GetCommit().GetCommitted() {
		return status.Error(codes.Aborted, "candidate did not activate")
	}
	close(s.activated)
	return nil
}

func TestCoordinatorLoopWaitsForTakeoverBeforeServingOrDraining(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		name := "PrematureLeaderUpdate"
		if shutdown {
			name = "ShutdownDuringTakeover"
		}
		t.Run(name, func(t *testing.T) {
			oldEndpoints, selfEndpoints := handoverTestEndpoints("old"), handoverTestEndpoints("new")
			handover := &delayedSnapshotServer{
				started: make(chan struct{}), release: make(chan struct{}), activated: make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(handover.release) }) }
			defer release()
			handoverConn := testGRPCConnection(t, func(server *grpc.Server) {
				schedulerhandover.RegisterHandoverServer(server, handover)
			})
			leaderSent := make(chan struct{})
			coordConn := testGRPCConnection(t, func(server *grpc.Server) {
				coordinator.RegisterCoordinatorServer(server, &coordinatorTestServer{watch: func(_ *coordinator.WatchRequest, stream coordinator.Coordinator_WatchServer) error {
					if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_TAKE_OVER, Leader: oldEndpoints, LeaseEpoch: 7}); err != nil {
						return err
					}
					select {
					case <-handover.started:
					case <-stream.Context().Done():
						return stream.Context().Err()
					}
					if err := stream.Send(&coordinator.WatchResponse{Role: coordinator.Role_LEADER, Leader: selfEndpoints, LeaseEpoch: 8}); err != nil {
						return err
					}
					close(leaderSent)
					<-stream.Context().Done()
					return stream.Context().Err()
				}})
			})
			gate := scheduler.NewLeaderGate(newHandoverTestQueue(), nil, scheduler.GateRoleFollower, oldEndpoints)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var ready atomic.Bool
			result := make(chan error, 1)
			go func() {
				result <- scheduler.RunCoordinatorLoop(ctx, gate,
					func(string) (grpc.ClientConnInterface, error) { return handoverConn, nil },
					coordinator.NewCoordinatorClient(coordConn), selfEndpoints, 20*time.Millisecond, scheduler.DefaultHandoverPeerTimeout,
					func() { ready.Store(true) }, nil)
			}()
			select {
			case <-leaderSent:
			case <-time.After(5 * time.Second):
				t.Fatal("takeover did not start")
			}
			if shutdown {
				cancel()
			}
			// Neither a Watch update nor SIGTERM may bypass the outstanding
			// snapshot/activation exchange, even though no relays exist yet.
			select {
			case err := <-result:
				t.Fatalf("coordinator loop exited during snapshot transfer: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			require.False(t, ready.Load())
			require.Equal(t, scheduler.GateRoleFollower, gate.Role())
			release()
			select {
			case <-handover.activated:
			case <-time.After(5 * time.Second):
				t.Fatal("candidate did not activate its restored queue")
			}
			if !shutdown {
				require.Eventually(t, ready.Load, 5*time.Second, time.Millisecond)
				cancel()
			}
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator loop did not finish draining")
			}
			require.Equal(t, !shutdown, ready.Load())
		})
	}
}

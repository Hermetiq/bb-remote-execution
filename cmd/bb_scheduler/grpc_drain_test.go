package main

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerhandover"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type drainingExecutionBackend struct {
	remoteexecution.UnimplementedExecutionServer
	release chan struct{}
	calls   atomic.Int32
}

func (s *drainingExecutionBackend) Execute(_ *remoteexecution.ExecuteRequest, stream remoteexecution.Execution_ExecuteServer) error {
	s.calls.Add(1)
	if err := stream.Send(&longrunningpb.Operation{Name: "operation"}); err != nil {
		return err
	}
	select {
	case <-s.release:
		return stream.Send(&longrunningpb.Operation{Name: "operation", Done: true})
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

func (*drainingExecutionBackend) WaitExecution(_ *remoteexecution.WaitExecutionRequest, stream remoteexecution.Execution_WaitExecutionServer) error {
	return stream.Send(&longrunningpb.Operation{Name: "outbound-client-alive", Done: true})
}

func newDrainTestServer(t *testing.T, register func(*grpc.Server)) (*grpc.Server, *grpc.ClientConn) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	connection, err := grpc.NewClient("passthrough:///drain-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	return server, connection
}

func TestDrainGRPCServersPreservesRelaysAndRejectsNewStreams(t *testing.T) {
	backend := &drainingExecutionBackend{release: make(chan struct{})}
	_, outbound := newDrainTestServer(t, func(server *grpc.Server) {
		remoteexecution.RegisterExecutionServer(server, backend)
	})
	gate := scheduler.NewLeaderGate(nil,
		func(string) (grpc.ClientConnInterface, error) { return outbound, nil },
		scheduler.GateRoleRetired, &schedulerhandover.LeaderEndpoints{ClientEndpoint: "successor"},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var servers []*grpc.Server
	var connections []*grpc.ClientConn
	var streams []remoteexecution.Execution_ExecuteClient
	for range 2 {
		server, connection := newDrainTestServer(t, func(server *grpc.Server) {
			remoteexecution.RegisterExecutionServer(server, gate)
		})
		stream, err := remoteexecution.NewExecutionClient(connection).Execute(ctx, &remoteexecution.ExecuteRequest{})
		require.NoError(t, err)
		operation, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, "operation", operation.Name)
		servers = append(servers, server)
		connections = append(connections, connection)
		streams = append(streams, stream)
	}
	done := make(chan error, 1)
	go func() { done <- drainGRPCServers(ctx, servers) }()
	// Both servers must send GOAWAY concurrently. Waiting for one server's
	// active RPCs before starting the other would leave its connection Ready.
	require.Eventually(t, func() bool {
		return connections[0].GetState() != connectivity.Ready && connections[1].GetState() != connectivity.Ready
	}, 2*time.Second, time.Millisecond)
	for _, connection := range connections {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		stream, err := remoteexecution.NewExecutionClient(connection).Execute(callCtx, &remoteexecution.ExecuteRequest{})
		if err == nil {
			_, err = stream.Recv()
		}
		callCancel()
		require.Equal(t, codes.Unavailable, status.Code(err), "retired server must reject new streams at the transport")
	}
	require.EqualValues(t, 2, backend.calls.Load(), "new calls must not reach the successor through the retired server")
	// The outbound successor connection must remain usable throughout drain.
	probe, err := remoteexecution.NewExecutionClient(outbound).WaitExecution(ctx, &remoteexecution.WaitExecutionRequest{Name: "probe"})
	require.NoError(t, err)
	operation, err := probe.Recv()
	require.NoError(t, err)
	require.Equal(t, "outbound-client-alive", operation.Name)
	// Drain must keep waiting as long as the relays are active, not
	// merely at a single point in time.
	require.Never(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 50*time.Millisecond, time.Millisecond, "drain returned before existing relays completed")
	close(backend.release)
	for _, stream := range streams {
		operation, err := stream.Recv()
		require.NoError(t, err)
		require.True(t, operation.Done)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("drain did not finish after relays completed")
	}
}

func TestDrainGRPCServersHonorsDeadline(t *testing.T) {
	backend := &drainingExecutionBackend{release: make(chan struct{})}
	server, connection := newDrainTestServer(t, func(server *grpc.Server) {
		remoteexecution.RegisterExecutionServer(server, backend)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := remoteexecution.NewExecutionClient(connection).Execute(ctx, &remoteexecution.ExecuteRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)
	drainCtx, drainCancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer drainCancel()
	done := make(chan error, 1)
	go func() { done <- drainGRPCServers(drainCtx, []*grpc.Server{server}) }()
	select {
	case err := <-done:
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	case <-ctx.Done():
		t.Fatal("stuck stream prevented bounded shutdown")
	}
	_, err = stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err), "deadline must force-close stuck streams")
}

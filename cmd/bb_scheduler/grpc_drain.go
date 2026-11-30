package main

import (
	"context"
	"sync"

	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc"
)

// drainGRPCServers sends GOAWAY to every server before waiting for existing
// RPCs. This prevents persistent frontend connections from opening new
// Execute streams on a retired scheduler while its existing relays drain.
// Outbound clients and the coordinator remain alive in the dependency group.
func drainGRPCServers(ctx context.Context, servers []*grpc.Server) error {
	var pending sync.WaitGroup
	for _, server := range servers {
		pending.Add(1)
		go func() {
			defer pending.Done()
			server.GracefulStop()
		}()
	}
	done := make(chan struct{})
	go func() {
		pending.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Stop is the gRPC-supported way to interrupt GracefulStop. Do
		// not let an unresponsive client extend the configured deadline.
		for _, server := range servers {
			server.Stop()
		}
		<-done
		return util.StatusFromContext(ctx)
	}
}

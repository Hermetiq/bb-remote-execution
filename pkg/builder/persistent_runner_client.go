package builder

import (
	"context"
	"math"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"

	"google.golang.org/grpc"
)

type persistentRunnerClient struct {
	runner_pb.PersistentRunnerClient
}

// NewPersistentRunnerClient creates a gRPC client for the PersistentRunner
// service. It differs from the generated one in that it accepts responses
// of any size. The runner already limits these through its
// maximum_work_response_size_bytes option. By default, gRPC rejects
// responses larger than 4 MiB, causing actions that emit a large amount of
// diagnostics to fail.
func NewPersistentRunnerClient(connection grpc.ClientConnInterface) runner_pb.PersistentRunnerClient {
	return &persistentRunnerClient{
		PersistentRunnerClient: runner_pb.NewPersistentRunnerClient(connection),
	}
}

func (c *persistentRunnerClient) ExecuteInPersistentWorker(ctx context.Context, request *runner_pb.ExecuteInPersistentWorkerRequest, options ...grpc.CallOption) (*runner_pb.ExecuteInPersistentWorkerResponse, error) {
	return c.PersistentRunnerClient.ExecuteInPersistentWorker(
		ctx,
		request,
		append([]grpc.CallOption{grpc.MaxCallRecvMsgSize(math.MaxInt32)}, options...)...,
	)
}

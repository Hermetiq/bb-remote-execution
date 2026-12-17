package main

import (
	"context"
	"math"
	"runtime"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_runner"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const minimumSessionLeaseDuration = 10 * time.Second

// defaultMaximumReceivedMessageSizeBytes is the maximum size of gRPC
// requests if persistent workers are enabled. Requests contain the paths and
// digests of all input files of an action. gRPC's default of 4 MiB is
// exceeded by actions that have tens of thousands of them.
const defaultMaximumReceivedMessageSizeBytes = 64 * 1024 * 1024

// getGRPCServersConfiguration returns the configuration of gRPC servers,
// having a higher default maximum request size if persistent workers are
// enabled. Limits in the configuration file are respected.
func getGRPCServersConfiguration(configuration *bb_runner.ApplicationConfiguration) []*grpc.ServerConfiguration {
	if configuration.PersistentWorkers == nil {
		return configuration.GrpcServers
	}
	servers := make([]*grpc.ServerConfiguration, 0, len(configuration.GrpcServers))
	for _, server := range configuration.GrpcServers {
		if server.GetMaximumReceivedMessageSizeBytes() == 0 {
			server = proto.Clone(server).(*grpc.ServerConfiguration)
			server.MaximumReceivedMessageSizeBytes = defaultMaximumReceivedMessageSizeBytes
		}
		servers = append(servers, server)
	}
	return servers
}

func newPersistentRunnerFromConfiguration(ctx context.Context, configuration *bb_runner.ApplicationConfiguration, directory filesystem.Directory, directoryPath *path.Builder, commandCreator runner.CommandCreator, idleInvoker *cleaner.IdleInvoker) (runner_pb.PersistentRunnerServer, *runner.PersistentRunner, error) {
	persistent := configuration.PersistentWorkers
	if persistent == nil {
		return nil, nil, nil
	}

	if persistent.MaximumWorkResponseSizeBytes == 0 || persistent.MaximumWorkResponseSizeBytes > math.MaxInt {
		return nil, nil, status.Error(codes.InvalidArgument, "Persistent worker response size must be positive and fit in an int")
	}
	if len(configuration.SymlinkTemporaryDirectories) > 0 || configuration.TemporaryDirectoryInstaller != nil {
		return nil, nil, status.Error(codes.InvalidArgument, "Persistent workers cannot use global temporary directory rewrites; use set_tmpdir_environment_variable instead")
	}

	var sessionLeaseDuration time.Duration
	if d := persistent.SessionLeaseDuration; d != nil {
		if err := d.CheckValid(); err != nil {
			return nil, nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid persistent worker session lease duration")
		}
		// bb_worker checks once per second whether sessions need to
		// be renewed. Leases need to be long enough to tolerate delays.
		if sessionLeaseDuration = d.AsDuration(); sessionLeaseDuration < minimumSessionLeaseDuration {
			return nil, nil, status.Errorf(codes.InvalidArgument, "Persistent worker session lease duration must be at least %s", minimumSessionLeaseDuration)
		}
	}

	server := runner.NewPersistentRunner(ctx, directory, directoryPath, commandCreator, configuration.SetTmpdirEnvironmentVariable, persistent.MaximumWorkResponseSizeBytes, sessionLeaseDuration, idleInvoker)
	var decorated runner_pb.PersistentRunnerServer = server
	if len(configuration.ReadinessCheckingPathnames) > 0 {
		decorated = runner.NewPathExistenceCheckingPersistentRunner(decorated, configuration.ReadinessCheckingPathnames)
	}

	if runtime.GOOS == "darwin" {
		decorated = runner.NewAppleXcodeResolvingPersistentRunner(decorated, configuration.AppleXcodeDeveloperDirectories,
			runner.NewCachingAppleXcodeSDKRootResolver(runner.LocalAppleXcodeSDKRootResolver))
	}

	return decorated, server, nil
}

package main

import (
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_scheduler"
	"github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidateCoordinatorConfiguration(t *testing.T) {
	handoverGrpcServers := []*grpc.ServerConfiguration{{}}
	validCoordinator := func() *bb_scheduler.CoordinatorConfiguration {
		return &bb_scheduler.CoordinatorConfiguration{
			Client:               &grpc.ClientConfiguration{Address: "unix:///run/bb-coordinator/coordinator.sock"},
			SelfId:               "scheduler-0",
			SelfClientEndpoint:   "10.0.0.1:8982",
			SelfWorkerEndpoint:   "10.0.0.1:8983",
			SelfStateEndpoint:    "10.0.0.1:8984",
			SelfHandoverEndpoint: "10.0.0.1:8985",
		}
	}

	t.Run("Disabled", func(t *testing.T) {
		require.NoError(t, validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{}))
	})

	t.Run("Complete", func(t *testing.T) {
		require.NoError(t, validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{
			Coordinator:         validCoordinator(),
			HandoverGrpcServers: handoverGrpcServers,
		}))
	})

	t.Run("CoordinatorWithoutHandoverServers", func(t *testing.T) {
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.InvalidArgument, "Coordinator and handover gRPC servers must be configured together"),
			validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{
				Coordinator: validCoordinator(),
			}),
		)
	})

	t.Run("HandoverServersWithoutCoordinator", func(t *testing.T) {
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.InvalidArgument, "Coordinator and handover gRPC servers must be configured together"),
			validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{
				HandoverGrpcServers: handoverGrpcServers,
			}),
		)
	})

	t.Run("MissingClient", func(t *testing.T) {
		coordinator := validCoordinator()
		coordinator.Client = nil
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.InvalidArgument, "No coordinator client configuration provided"),
			validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{
				Coordinator:         coordinator,
				HandoverGrpcServers: handoverGrpcServers,
			}),
		)
	})

	// Each advertised identity and endpoint is used by peers, and must
	// therefore be set.
	for name, clearOption := range map[string]func(*bb_scheduler.CoordinatorConfiguration){
		"self_id":                func(c *bb_scheduler.CoordinatorConfiguration) { c.SelfId = "" },
		"self_client_endpoint":   func(c *bb_scheduler.CoordinatorConfiguration) { c.SelfClientEndpoint = "" },
		"self_worker_endpoint":   func(c *bb_scheduler.CoordinatorConfiguration) { c.SelfWorkerEndpoint = "" },
		"self_state_endpoint":    func(c *bb_scheduler.CoordinatorConfiguration) { c.SelfStateEndpoint = "" },
		"self_handover_endpoint": func(c *bb_scheduler.CoordinatorConfiguration) { c.SelfHandoverEndpoint = "" },
	} {
		t.Run("Missing_"+name, func(t *testing.T) {
			coordinator := validCoordinator()
			clearOption(coordinator)
			testutil.RequireEqualStatus(
				t,
				status.Error(codes.InvalidArgument, "No coordinator "+name+" provided"),
				validateCoordinatorConfiguration(&bb_scheduler.ApplicationConfiguration{
					Coordinator:         coordinator,
					HandoverGrpcServers: handoverGrpcServers,
				}),
			)
		})
	}
}

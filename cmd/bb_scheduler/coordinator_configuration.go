package main

import (
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_scheduler"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// validateCoordinatorConfiguration checks that the options for
// coordinated handover are either absent or complete. A missing
// endpoint would otherwise only surface during a later rollout, when
// the current leader rejects this scheduler's takeover request, or
// when followers are unable to forward requests to it.
func validateCoordinatorConfiguration(configuration *bb_scheduler.ApplicationConfiguration) error {
	coordinatorConfiguration := configuration.Coordinator
	if (coordinatorConfiguration != nil) != (len(configuration.HandoverGrpcServers) > 0) {
		return status.Error(codes.InvalidArgument, "Coordinator and handover gRPC servers must be configured together")
	}
	if coordinatorConfiguration == nil {
		return nil
	}
	if coordinatorConfiguration.Client == nil {
		return status.Error(codes.InvalidArgument, "No coordinator client configuration provided")
	}
	for _, option := range []struct {
		name  string
		value string
	}{
		{"self_id", coordinatorConfiguration.SelfId},
		{"self_client_endpoint", coordinatorConfiguration.SelfClientEndpoint},
		{"self_worker_endpoint", coordinatorConfiguration.SelfWorkerEndpoint},
		{"self_state_endpoint", coordinatorConfiguration.SelfStateEndpoint},
		{"self_handover_endpoint", coordinatorConfiguration.SelfHandoverEndpoint},
	} {
		if option.value == "" {
			return status.Errorf(codes.InvalidArgument, "No coordinator %s provided", option.name)
		}
	}
	for _, durationOption := range []struct {
		name  string
		value *durationpb.Duration
	}{
		{"adoption_window", coordinatorConfiguration.AdoptionWindow},
		{"recovered_operation_grace_period", coordinatorConfiguration.RecoveredOperationGracePeriod},
		{"relay_drain_period", coordinatorConfiguration.RelayDrainPeriod},
	} {
		if durationOption.value == nil {
			continue
		}
		if err := durationOption.value.CheckValid(); err != nil {
			return util.StatusWrapf(err, "Invalid coordinator %s", durationOption.name)
		}
		if durationOption.value.AsDuration() < 0 {
			return status.Errorf(codes.InvalidArgument, "Coordinator %s must not be negative", durationOption.name)
		}
	}
	return nil
}

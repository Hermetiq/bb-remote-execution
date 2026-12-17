package builder_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	worker_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/worker"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// gatherPersistentWorkerMetrics returns the values of all metrics of
// persistent workers, keyed by the name of the metric and its label value.
func gatherPersistentWorkerMetrics(test *testing.T) map[string]float64 {
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(test, err)
	const prefix = "buildbarn_builder_persistent_worker_"
	values := map[string]float64{}
	for _, family := range families {
		if name := family.GetName(); len(name) > len(prefix) && name[:len(prefix)] == prefix {
			for _, metric := range family.Metric {
				key := name[len(prefix):]
				for _, label := range metric.Label {
					key += ":" + label.GetValue()
				}
				values[key] = metric.GetCounter().GetValue() + metric.GetGauge().GetValue()
			}
		}
	}
	return values
}

// expectPersistentWorkerMetrics checks which metrics changed since an
// earlier call to gatherPersistentWorkerMetrics().
func expectPersistentWorkerMetrics(test *testing.T, before, expected map[string]float64) {
	test.Helper()
	changes := map[string]float64{}
	for key, value := range gatherPersistentWorkerMetrics(test) {
		if change := value - before[key]; change != 0 {
			changes[key] = change
		}
	}
	require.Equal(test, expected, changes)
}

func getPersistentWorkerRequestsCount(test *testing.T, response *remoteexecution.ExecuteResponse) uint64 {
	for _, metadata := range response.Result.ExecutionMetadata.AuxiliaryMetadata {
		var usage resourceusage.PersistentWorkerResourceUsage
		if metadata.UnmarshalTo(&usage) == nil {
			return usage.RequestsCount
		}
	}
	return 0
}

func TestPersistentWorkerMetrics(test *testing.T) {
	fixture := newPersistentExecutorTestFixtureWithSessions(test, 2)
	before := gatherPersistentWorkerMetrics(test)
	execute := func(tool string) *remoteexecution.ExecuteResponse {
		response, _ := fixture.execute(context.Background(), fixture.request(tool, "source", nil))
		return response
	}

	// The first action starts a process, while the second one reuses it.
	fixture.expectCreateSession("first")
	for requestsCount := uint64(1); requestsCount <= 2; requestsCount++ {
		fixture.expectExecute("first")
		require.Equal(test, requestsCount, getPersistentWorkerRequestsCount(test, execute("first")))
	}
	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"actions_total:Started": 1, "actions_total:Reused": 1,
		"processes:Idle": 1,
	})

	// Replace a process that exited while idle.
	fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.NotFound, "Session exited"))
	fixture.expectCreateSession("first-restarted")
	fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(persistentExecutorTestResponse(test, &worker_pb.WorkResponse{}), nil)
	require.Equal(test, uint64(1), getPersistentWorkerRequestsCount(test, execute("first")))

	// Replace a process to make room for another tool.
	for _, tool := range []string{"second", "third"} {
		if tool == "third" {
			fixture.expectCloseSession("first-restarted")
		}
		fixture.expectCreateSession(tool)
		fixture.expectExecute(tool)
		execute(tool)
	}

	// Stop a process that crashes, and fail to start its replacement.
	fixture.runner.EXPECT().ExecuteInPersistentWorker(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "Compiler crashed"))
	fixture.expectCloseSession("third")
	require.Zero(test, getPersistentWorkerRequestsCount(test, execute("third")))
	creationError, err := status.New(codes.Internal, "No such file").WithDetails(&runner_pb.CreateSessionFailure{})
	require.NoError(test, err)
	fixture.runner.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(nil, creationError.Err())
	execute("third")

	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"actions_total:Started": 3, "actions_total:Reused": 2,
		"actions_total:Restarted": 1, "actions_total:FailedToStart": 1,
		"processes:Idle":                 1,
		"processes_stopped_total:Exited": 1, "processes_stopped_total:Evicted": 1,
		"processes_stopped_total:Failed": 1,
	})

	// No processes should be reported after shutting down.
	fixture.expectCloseSession("second")
	before = gatherPersistentWorkerMetrics(test)
	require.NoError(test, fixture.executor.Close(context.Background()))
	expectPersistentWorkerMetrics(test, before, map[string]float64{
		"processes:Idle":                   -1,
		"processes_stopped_total:Shutdown": 1,
	})
}

func TestPersistentWorkerMetricsFallback(test *testing.T) {
	for result, modify := range map[string]func(*remoteexecution.Action, *remoteexecution.Command, *remoteexecution.Directory){
		"UnsupportedProtocol": func(action *remoteexecution.Action, command *remoteexecution.Command, directory *remoteexecution.Directory) {
			action.Platform.Properties = append(action.Platform.Properties, &remoteexecution.Platform_Property{Name: "persistentWorkerProtocol", Value: "unknown"})
		},
		"TooManyInputFiles": func(action *remoteexecution.Action, command *remoteexecution.Command, directory *remoteexecution.Directory) {
			addPersistentExecutorTestFiles(directory, persistentExecutorTestMaximumInputFiles+1)
		},
		"NoToolInputs": func(action *remoteexecution.Action, command *remoteexecution.Command, directory *remoteexecution.Directory) {
			directory.Files[1].NodeProperties = nil
		},
		// Ordinary actions should not be counted.
		"": func(action *remoteexecution.Action, command *remoteexecution.Command, directory *remoteexecution.Directory) {
			action.Platform = nil
		},
	} {
		test.Run(result, func(test *testing.T) {
			fixture := newPersistentExecutorTestFixture(test)
			before := gatherPersistentWorkerMetrics(test)
			fixture.ordinary.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&remoteexecution.ExecuteResponse{})
			fixture.execute(context.Background(), fixture.request("tool", "source", modify))
			expected := map[string]float64{}
			if result != "" {
				expected["actions_total:"+result] = 1
			}
			expectPersistentWorkerMetrics(test, before, expected)
			require.NoError(test, fixture.executor.Close(context.Background()))
		})
	}
}

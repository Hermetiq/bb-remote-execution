package scheduler_test

import (
	"fmt"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// newBuildQueueForMetricsTest creates a build queue having a single
// queued task, using an instance name that no other test uses.
func newBuildQueueForMetricsTest(t *testing.T) (*scheduler.InMemoryBuildQueue, string) {
	t.Helper()
	instanceName := "metrics/" + uuid.NewString()
	bq := newHandoverTestQueue()
	require.NoError(t, bq.RegisterPredeclaredPlatformQueue(
		util.Must(digest.NewInstanceName(instanceName)), platformForTesting, nil, 0, 0, []uint32{1, 2},
	))
	snapshot := handoverTestSnapshot()
	pq := snapshot.PlatformQueues[0]
	pq.InstanceNamePrefix = instanceName
	pq.Platform = platformForTesting
	pq.SizeClassQueues[0].SizeClass = 2
	pq.SizeClassQueues[0].Tasks[0].InstanceName = instanceName
	require.NoError(t, bq.RestoreState(snapshot))
	return bq, instanceName
}

// gatherBuildQueueMetrics returns all exported time series of build
// queues, grouped by instance name prefix.
func gatherBuildQueueMetrics() (map[string][]string, error) {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return nil, err
	}
	series := map[string][]string{}
	for _, family := range families {
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "instance_name_prefix" {
					series[label.GetValue()] = append(series[label.GetValue()], family.GetName()+" "+metric.String())
				}
			}
		}
	}
	return series, nil
}

func TestLeaderGateMetrics(t *testing.T) {
	bq, instanceName := newBuildQueueForMetricsTest(t)
	require.Equal(t, restoredTaskMetricTotals{scheduled: 1}, taskMetricsForRestoreTest(t, instanceName, 2))
	// A scheduler without a coordinator uses its queue without a gate.
	_, otherInstanceName := newBuildQueueForMetricsTest(t)
	before, err := gatherBuildQueueMetrics()
	require.NoError(t, err)
	require.NotEmpty(t, before[instanceName])

	gate := scheduler.NewLeaderGate(bq, nil, scheduler.GateRoleLeader, handoverTestEndpoints("old"))

	// The leader still owns its tasks while a handover is in progress,
	// and after aborting it.
	require.NoError(t, gate.BeginHandover())
	duringHandover, err := gatherBuildQueueMetrics()
	require.NoError(t, err)
	require.Equal(t, before[instanceName], duringHandover[instanceName])
	gate.AbortHandover()
	afterAbort, err := gatherBuildQueueMetrics()
	require.NoError(t, err)
	require.Equal(t, before[instanceName], afterAbort[instanceName])

	// Once the new leader owns the tasks, none of the old leader's
	// size class queues may be exported. Other queues are unaffected.
	require.NoError(t, gate.BeginHandover())
	gate.CommitHandover(handoverTestEndpoints("new"))
	afterCommit, err := gatherBuildQueueMetrics()
	require.NoError(t, err)
	require.Empty(t, afterCommit[instanceName])
	require.Equal(t, before[otherInstanceName], afterCommit[otherInstanceName])
}

func TestInMemoryBuildQueueRemoveMetricsAtomically(t *testing.T) {
	// A scrape must observe either all or none of a queue's metrics. If
	// it only observed tasks being scheduled, all tasks ever scheduled
	// would appear to be outstanding.
	queues := map[string]*scheduler.InMemoryBuildQueue{}
	for i := 0; i < 100; i++ {
		bq, instanceName := newBuildQueueForMetricsTest(t)
		queues[instanceName] = bq
	}
	before, err := gatherBuildQueueMetrics()
	require.NoError(t, err)

	stop, result := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			current, err := gatherBuildQueueMetrics()
			if err != nil {
				result <- err
				return
			}
			for instanceName := range queues {
				if got, want := len(current[instanceName]), len(before[instanceName]); got != 0 && got != want {
					result <- fmt.Errorf("observed %d out of %d time series", got, want)
					return
				}
			}
			select {
			case <-stop:
				result <- nil
				return
			default:
			}
		}
	}()
	for _, bq := range queues {
		bq.RemoveMetrics()
	}
	close(stop)
	require.NoError(t, <-result)
}

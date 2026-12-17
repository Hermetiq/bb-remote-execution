package builder

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	persistentWorkerPrometheusMetrics sync.Once

	persistentWorkerActionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "builder",
			Name:      "persistent_worker_actions_total",
			Help:      "Number of actions for which the client permitted the use of a persistent worker, by how they were executed.",
		},
		[]string{"result"},
	)
	persistentWorkerActionsReused            = persistentWorkerActionsTotal.WithLabelValues("Reused")
	persistentWorkerActionsStarted           = persistentWorkerActionsTotal.WithLabelValues("Started")
	persistentWorkerActionsRestarted         = persistentWorkerActionsTotal.WithLabelValues("Restarted")
	persistentWorkerActionsFailedToStart     = persistentWorkerActionsTotal.WithLabelValues("FailedToStart")
	persistentWorkerActionsUnsupported       = persistentWorkerActionsTotal.WithLabelValues("UnsupportedProtocol")
	persistentWorkerActionsTooManyInputFiles = persistentWorkerActionsTotal.WithLabelValues("TooManyInputFiles")
	persistentWorkerActionsNoToolInputs      = persistentWorkerActionsTotal.WithLabelValues("NoToolInputs")

	persistentWorkerProcesses = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "builder",
			Name:      "persistent_worker_processes",
			Help:      "Number of persistent worker processes that exist, by whether they are executing an action.",
		},
		[]string{"state"},
	)
	persistentWorkerProcessesBusy = persistentWorkerProcesses.WithLabelValues("Busy")
	persistentWorkerProcessesIdle = persistentWorkerProcesses.WithLabelValues("Idle")

	persistentWorkerProcessesStoppedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "builder",
			Name:      "persistent_worker_processes_stopped_total",
			Help:      "Number of persistent worker processes that were stopped or exited, by reason.",
		},
		[]string{"reason"},
	)
)

// persistentWorkerStopReason is the reason for a persistent worker process
// no longer being available, as exposed through metrics.
type persistentWorkerStopReason string

const (
	// An action that needs a different process took its place.
	persistentWorkerStopReasonEvicted persistentWorkerStopReason = "Evicted"
	// The process exited while it was idle.
	persistentWorkerStopReasonExited persistentWorkerStopReason = "Exited"
	// The process, or the action that it was executing, failed in such a
	// way that the process can't be used again. This includes actions that
	// were canceled or timed out.
	persistentWorkerStopReasonFailed persistentWorkerStopReason = "Failed"
	// bb_worker is shutting down.
	persistentWorkerStopReasonShutdown persistentWorkerStopReason = "Shutdown"
)

func registerPersistentWorkerPrometheusMetrics() {
	persistentWorkerPrometheusMetrics.Do(func() {
		prometheus.MustRegister(persistentWorkerActionsTotal)
		prometheus.MustRegister(persistentWorkerProcesses)
		prometheus.MustRegister(persistentWorkerProcessesStoppedTotal)
		for _, reason := range []persistentWorkerStopReason{
			persistentWorkerStopReasonEvicted,
			persistentWorkerStopReasonExited,
			persistentWorkerStopReasonFailed,
			persistentWorkerStopReasonShutdown,
		} {
			persistentWorkerProcessesStoppedTotal.WithLabelValues(string(reason))
		}
	})
}

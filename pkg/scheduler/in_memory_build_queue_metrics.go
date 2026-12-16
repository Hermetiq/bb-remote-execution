package scheduler

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// inMemoryBuildQueueMetricVec is implemented by all Prometheus metric
// vectors that InMemoryBuildQueue keeps for every size class queue.
type inMemoryBuildQueueMetricVec interface {
	prometheus.Collector
	DeletePartialMatch(labels prometheus.Labels) int
}

// inMemoryBuildQueueMetricsCollector exports all metrics of size class
// queues through a single Prometheus collector.
//
// The number of queued and executing tasks and the number of workers
// are computed by subtracting one of these metrics from another.
// Letting a single collector own all of them makes it possible to stop
// exporting a size class queue at once. If every metric were registered
// separately, a scrape could observe tasks being scheduled, but not
// them being completed, which looks like a very large queue.
type inMemoryBuildQueueMetricsCollector struct {
	metrics []inMemoryBuildQueueMetricVec

	// Held for reading while collecting, and for writing while
	// removing size class queues.
	lock sync.RWMutex
}

var _ prometheus.Collector = (*inMemoryBuildQueueMetricsCollector)(nil)

func (c *inMemoryBuildQueueMetricsCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, metric := range c.metrics {
		metric.Describe(ch)
	}
}

func (c *inMemoryBuildQueueMetricsCollector) Collect(ch chan<- prometheus.Metric) {
	c.lock.RLock()
	defer c.lock.RUnlock()

	for _, metric := range c.metrics {
		metric.Collect(ch)
	}
}

// removeSizeClassQueues stops exporting the metrics of the size class
// queues having the provided labels.
func (c *inMemoryBuildQueueMetricsCollector) removeSizeClassQueues(sizeClassQueuesLabels []prometheus.Labels) {
	c.lock.Lock()
	defer c.lock.Unlock()

	for _, labels := range sizeClassQueuesLabels {
		for _, metric := range c.metrics {
			metric.DeletePartialMatch(labels)
		}
	}
}

// RemoveMetrics stops exporting the Prometheus metrics of all size
// class queues. It must be called after another scheduler has taken
// over the state of this build queue, at which point the build queue
// may no longer be used.
//
// The other scheduler counts all tasks and workers that it took over.
// This process may continue to run for a long time to relay responses
// to clients. If it kept on exporting its own metrics, those same tasks
// and workers would be counted twice, causing autoscalers to create too
// many workers.
func (bq *InMemoryBuildQueue) RemoveMetrics() {
	bq.lock.Lock()
	defer bq.lock.Unlock()

	var sizeClassQueuesLabels []prometheus.Labels
	for _, pq := range bq.platformQueues {
		for _, sizeClass := range pq.sizeClasses {
			sizeClassQueuesLabels = append(sizeClassQueuesLabels, pq.getSizeClassQueuePrometheusLabels(sizeClass))
		}
	}
	inMemoryBuildQueueMetrics.removeSizeClassQueues(sizeClassQueuesLabels)
}

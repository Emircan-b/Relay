package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds all Prometheus collectors for relay.
type Metrics struct {
	JobsEnqueued  *prometheus.CounterVec
	JobsCompleted *prometheus.CounterVec
	JobsFailed    *prometheus.CounterVec
	QueueDepth    *prometheus.GaugeVec
	JobDuration   *prometheus.HistogramVec
}

// NewMetrics creates and registers all relay Prometheus metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		JobsEnqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_jobs_enqueued_total",
			Help: "Total number of jobs enqueued.",
		}, []string{"queue"}),

		JobsCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_jobs_completed_total",
			Help: "Total number of jobs completed successfully.",
		}, []string{"queue"}),

		JobsFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_jobs_failed_total",
			Help: "Total number of jobs that failed (including dead).",
		}, []string{"queue"}),

		QueueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "relay_queue_depth",
			Help: "Current number of pending jobs per queue.",
		}, []string{"queue"}),

		JobDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relay_job_duration_seconds",
			Help:    "Duration of job execution in seconds.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 30, 60},
		}, []string{"queue"}),
	}

	reg.MustRegister(
		m.JobsEnqueued,
		m.JobsCompleted,
		m.JobsFailed,
		m.QueueDepth,
		m.JobDuration,
	)

	return m
}

// RecordEnqueue increments the enqueued counter for a queue.
func (m *Metrics) RecordEnqueue(queue string) {
	m.JobsEnqueued.WithLabelValues(queue).Inc()
}

// RecordCompleted increments the completed counter and observes duration.
func (m *Metrics) RecordCompleted(queue string, duration time.Duration) {
	m.JobsCompleted.WithLabelValues(queue).Inc()
	m.JobDuration.WithLabelValues(queue).Observe(duration.Seconds())
}

// RecordFailed increments the failed counter for a queue.
func (m *Metrics) RecordFailed(queue string) {
	m.JobsFailed.WithLabelValues(queue).Inc()
}

// SetQueueDepth sets the current pending count for a queue.
func (m *Metrics) SetQueueDepth(queue string, depth float64) {
	m.QueueDepth.WithLabelValues(queue).Set(depth)
}

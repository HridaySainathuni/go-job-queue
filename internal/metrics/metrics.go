// Package metrics holds the Prometheus metrics for the job queue.
//
// Each Metrics value owns a private registry, so a queue built for a
// test never collides with the registry of a running server. Counters
// count queue operations over the life of the process; the depth gauge
// reports the current number of jobs in each state.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Depth states reported by the queue depth gauge.
const (
	StateReady  = "ready"
	StateLeased = "leased"
	StateDead   = "dead"
)

// Metrics is the set of Prometheus metrics for one queue.
type Metrics struct {
	// Enqueued counts jobs added to the queue.
	Enqueued prometheus.Counter
	// Leased counts jobs handed out under a lease.
	Leased prometheus.Counter
	// Acked counts jobs removed by acknowledgement.
	Acked prometheus.Counter
	// Nacked counts jobs whose lease was nacked by a worker.
	Nacked prometheus.Counter
	// DeadLettered counts jobs moved to the dead-letter queue.
	DeadLettered prometheus.Counter
	// LeaseExpirations counts leases that expired before the worker
	// acked or nacked the job.
	LeaseExpirations prometheus.Counter
	// Depth reports how many jobs are in each state, labelled by
	// "state": ready, leased, or dead.
	Depth *prometheus.GaugeVec

	registry *prometheus.Registry
}

// New returns a Metrics value registered on a fresh private registry,
// with every depth label initialised to zero so the gauge is visible
// before the first job arrives.
func New() *Metrics {
	m := &Metrics{
		Enqueued: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "jobs_enqueued_total",
			Help:      "Total number of jobs enqueued.",
		}),
		Leased: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "jobs_leased_total",
			Help:      "Total number of jobs handed out under a lease.",
		}),
		Acked: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "jobs_acked_total",
			Help:      "Total number of jobs removed by acknowledgement.",
		}),
		Nacked: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "jobs_nacked_total",
			Help:      "Total number of jobs nacked by a worker.",
		}),
		DeadLettered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "jobs_dead_lettered_total",
			Help:      "Total number of jobs moved to the dead-letter queue.",
		}),
		LeaseExpirations: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jobqueue",
			Name:      "lease_expirations_total",
			Help:      "Total number of leases that expired before ack or nack.",
		}),
		Depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "jobqueue",
			Name:      "queue_depth",
			Help:      "Number of jobs in the queue, by state.",
		}, []string{"state"}),
		registry: prometheus.NewRegistry(),
	}
	m.registry.MustRegister(
		m.Enqueued,
		m.Leased,
		m.Acked,
		m.Nacked,
		m.DeadLettered,
		m.LeaseExpirations,
		m.Depth,
	)
	m.Depth.WithLabelValues(StateReady).Set(0)
	m.Depth.WithLabelValues(StateLeased).Set(0)
	m.Depth.WithLabelValues(StateDead).Set(0)
	return m
}

// Registry returns the registry this Metrics value is registered on.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns an HTTP handler serving the metrics in Prometheus
// text format, for mounting on /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// SetDepth sets the queue depth gauge from the current job counts.
func (m *Metrics) SetDepth(ready, leased, dead int) {
	m.Depth.WithLabelValues(StateReady).Set(float64(ready))
	m.Depth.WithLabelValues(StateLeased).Set(float64(leased))
	m.Depth.WithLabelValues(StateDead).Set(float64(dead))
}

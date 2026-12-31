package main

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Job results, the values of the "result" label.
const (
	resultOK      = "ok"
	resultError   = "error"
	resultSkipped = "skipped"
	resultStopped = "stopped"
)

// Metrics are the analytics service's Prometheus metrics.
type Metrics struct {
	runs         *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	lastSuccess  *prometheus.GaugeVec
	rollupBehind prometheus.Gauge

	pruneRequests *prometheus.CounterVec
	pruneDeleted  prometheus.Counter
}

// NewMetrics creates the metrics and registers them on reg.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	m := &Metrics{
		runs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "corescope_analytics_job_runs_total",
			Help: "Job runs by task and result: ok, error, skipped (another runner held the lock) or stopped (shutdown).",
		}, []string{"task", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "corescope_analytics_job_duration_seconds",
			Help:    "How long a job run took. Skipped runs are not counted.",
			Buckets: []float64{0.1, 0.5, 1, 5, 15, 30, 60, 120, 300, 600, 1800},
		}, []string{"task"}),
		lastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "corescope_analytics_job_last_success_timestamp_seconds",
			Help: "Unix time of the job's last successful run. Alert when it is older than a few intervals.",
		}, []string{"task"}),
		rollupBehind: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "corescope_analytics_rollup_behind_seconds",
			Help: "How far the rollup watermark trails the present. It normally sits near the rollup window; growth beyond that is a stall.",
		}),
		pruneRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "corescope_analytics_prune_requests_total",
			Help: "Geo-prune requests from the server by result: ok or error.",
		}, []string{"result"}),
		pruneDeleted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "corescope_analytics_prune_nodes_deleted_total",
			Help: "Nodes deleted by geo-prune requests.",
		}),
	}
	reg.MustRegister(m.runs, m.duration, m.lastSuccess, m.rollupBehind, m.pruneRequests, m.pruneDeleted)
	return m
}

// record notes one finished run of job that began at start and ended at end.
func (m *Metrics) record(job, result string, start, end time.Time) {
	m.runs.WithLabelValues(job, result).Inc()
	if result == resultSkipped {
		return
	}
	m.duration.WithLabelValues(job).Observe(end.Sub(start).Seconds())
	if result == resultOK {
		m.lastSuccess.WithLabelValues(job).Set(float64(end.Unix()))
	}
}

// recordPrune notes one finished geo-prune request.
func (m *Metrics) recordPrune(deleted int64, err error) {
	if err != nil {
		m.pruneRequests.WithLabelValues(resultError).Inc()
		return
	}
	m.pruneRequests.WithLabelValues(resultOK).Inc()
	m.pruneDeleted.Add(float64(deleted))
}

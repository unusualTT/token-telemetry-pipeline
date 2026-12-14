// Package metrics defines the service's Prometheus instruments.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics groups all instruments. Labels are kept low-cardinality: tenant is
// intentionally absent (per-tenant usage belongs in ClickHouse).
type Metrics struct {
	EventsReceived prometheus.Counter
	EventsAccepted prometheus.Counter
	EventsRejected *prometheus.CounterVec // reason
	EventsDropped  prometheus.Counter     // rejected due to backpressure
	Tokens         *prometheus.CounterVec // model, kind
	Flushes        *prometheus.CounterVec // result
	FlushRows      prometheus.Histogram
	FlushDuration  prometheus.Histogram
	SinkRetries    prometheus.Counter
	Alerts         *prometheus.CounterVec // signal
}

// New creates and registers all instruments on reg.
func New(reg prometheus.Registerer) *Metrics {
	const ns = "ttp"
	m := &Metrics{
		EventsReceived: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "events_received_total",
			Help: "Events decoded from ingest requests."}),
		EventsAccepted: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "events_accepted_total",
			Help: "Events that passed validation and were queued."}),
		EventsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "events_rejected_total",
			Help: "Events rejected by validation, by reason."}, []string{"reason"}),
		EventsDropped: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "events_backpressured_total",
			Help: "Valid events refused because the batch queue was full."}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "tokens_total",
			Help: "Tokens accepted, by model and kind (prompt, completion, cached)."}, []string{"model", "kind"}),
		Flushes: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "batch_flushes_total",
			Help: "Batch flushes to the sink, by result."}, []string{"result"}),
		FlushRows: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "batch_rows",
			Help: "Rows per flushed batch.", Buckets: prometheus.ExponentialBuckets(10, 4, 8)}),
		FlushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "batch_flush_seconds",
			Help: "Time to write a batch to the sink, including retries.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 8)}),
		SinkRetries: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "sink_retries_total",
			Help: "Sink write retries after transient failures."}),
		Alerts: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "anomaly_alerts_total",
			Help: "Anomaly alerts emitted, by signal."}, []string{"signal"}),
	}
	reg.MustRegister(m.EventsReceived, m.EventsAccepted, m.EventsRejected, m.EventsDropped, m.Tokens,
		m.Flushes, m.FlushRows, m.FlushDuration, m.SinkRetries, m.Alerts)
	return m
}

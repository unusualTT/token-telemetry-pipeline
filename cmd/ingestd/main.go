// Command ingestd receives token usage events over HTTP, batches them into a
// sink (ClickHouse, file, stdout or null) and runs streaming anomaly detection.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/unusualTT/token-telemetry-pipeline/internal/batcher"
	"github.com/unusualTT/token-telemetry-pipeline/internal/detect"
	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
	"github.com/unusualTT/token-telemetry-pipeline/internal/metrics"
	"github.com/unusualTT/token-telemetry-pipeline/internal/server"
	"github.com/unusualTT/token-telemetry-pipeline/internal/sink"
	"github.com/unusualTT/token-telemetry-pipeline/internal/usage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("ingestd failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		addr      = flag.String("addr", ":8080", "listen address")
		sinkKind  = flag.String("sink", "stdout", "sink: clickhouse | file | stdout | null")
		filePath  = flag.String("file", "events.ndjson", "output path for -sink=file")
		chURL     = flag.String("clickhouse-url", "http://localhost:8123", "ClickHouse HTTP endpoint")
		chDB      = flag.String("clickhouse-db", "telemetry", "ClickHouse database")
		chTable   = flag.String("clickhouse-table", "token_events", "ClickHouse table")
		chUser    = flag.String("clickhouse-user", "default", "ClickHouse user (password from CLICKHOUSE_PASSWORD)")
		maxRows   = flag.Int("batch-rows", 10_000, "max rows per batch")
		flushIvl  = flag.Duration("flush-interval", time.Second, "max time a row waits before flush")
		queueSize = flag.Int("queue-size", 100_000, "bounded ingest queue capacity")
		threshold = flag.Float64("z-threshold", detect.DefaultConfig().Threshold, "EWMA z-score alert threshold")
		maxErr    = flag.Float64("max-error-rate", detect.DefaultConfig().MaxErrorRate, "windowed error-rate alert threshold")
		usageWin  = flag.Duration("usage-window", 15*time.Minute, "rolling window for /v1/usage")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(reg)

	var out sink.Sink
	switch *sinkKind {
	case "clickhouse":
		out = sink.NewClickHouse(sink.ClickHouseConfig{
			Endpoint: *chURL, Database: *chDB, Table: *chTable,
			User: *chUser, Password: os.Getenv("CLICKHOUSE_PASSWORD"), MaxRetries: 5,
			OnRetry: func(attempt int, err error) {
				m.SinkRetries.Inc()
				log.Warn("clickhouse insert retry", "attempt", attempt, "err", err)
			},
		})
	case "file":
		f, err := os.OpenFile(*filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		out = sink.NewWriter(f)
	case "stdout":
		out = sink.NewWriter(os.Stdout)
	case "null":
		out = &sink.Null{}
	default:
		return fmt.Errorf("unknown sink %q", *sinkKind)
	}

	b := batcher.New(batcher.Config{
		MaxRows: *maxRows, FlushInterval: *flushIvl, QueueSize: *queueSize,
		OnFlush: func(rows int, took time.Duration, err error) {
			m.FlushRows.Observe(float64(rows))
			m.FlushDuration.Observe(took.Seconds())
			if err != nil {
				// At-most-once on sink failure: the batch is dropped after retries.
				m.Flushes.WithLabelValues("error").Inc()
				log.Error("batch flush failed; rows dropped", "rows", rows, "err", err)
				return
			}
			m.Flushes.WithLabelValues("ok").Inc()
		},
	}, out.Write)
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "ttp", Name: "queue_depth", Help: "Events waiting in the batch queue.",
	}, func() float64 { return float64(b.QueueDepth()) }))

	dcfg := detect.DefaultConfig()
	dcfg.Threshold, dcfg.MaxErrorRate = *threshold, *maxErr
	det := detect.New(dcfg, func(a detect.Alert) {
		m.Alerts.WithLabelValues(a.Signal).Inc()
		log.Warn("anomaly", "tenant", a.TenantID, "model", a.Model, "signal", a.Signal,
			"value", a.Value, "baseline", a.Baseline, "score", a.Score)
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go det.Run(ctx)

	srv := server.New(server.Deps{
		Validator: event.DefaultValidator(), Queue: b, Detector: det,
		Usage: usage.NewTracker(*usageWin), Metrics: m, Gatherer: reg,
	})
	httpSrv := &http.Server{Addr: *addr, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- httpSrv.ListenAndServe() }()
	log.Info("ingestd listening", "addr", *addr, "sink", *sinkKind, "batch_rows", *maxRows, "flush_interval", flushIvl.String())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down: draining HTTP, then batch queue")
	shutCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http shutdown", "err", err)
	}
	if err := b.Close(shutCtx); err != nil {
		log.Error("batcher drain incomplete", "err", err)
	}
	if n, ok := out.(*sink.Null); ok {
		log.Info("null sink totals", "rows", n.Rows())
	}
	return out.Close()
}

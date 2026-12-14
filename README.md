# token-telemetry-pipeline

An ingest service for token-level usage events from LLM serving nodes. It validates and batches events, writes them to ClickHouse, keeps rolling per-tenant usage aggregates, and runs a streaming anomaly detector that flags spikes in tokens/sec, error rate or latency within seconds.

```
 serving nodes ──POST /v1/events──▶ ingestd ──▶ validate ──▶ batcher ──▶ Sink (ClickHouse | file | stdout)
                                       │                       (size/time flush, bounded queue, backpressure)
                                       ├──▶ detector (EWMA z-score + windowed error rate) ──▶ /v1/alerts, logs
                                       ├──▶ usage aggregates ──▶ /v1/usage?tenant=
                                       └──▶ Prometheus ──▶ /metrics
```

## Features
- `POST /v1/events` accepts a JSON array or NDJSON. Invalid events (negative counts, missing ids, clock skew) are rejected with per-reason counters.
- Batcher flushes by row count or interval, applies backpressure (HTTP 429) when its bounded queue is full, and drains on shutdown.
- ClickHouse sink uses the HTTP interface (`INSERT ... FORMAT JSONEachRow`) with retries and exponential backoff; no driver dependency.
- Detector: per tenant/model EWMA mean and variance with z-score threshold, warm-up and cooldown, plus a windowed error-rate rule.
- `deploy/clickhouse/schema.sql`: MergeTree table partitioned by day with TTL, and a per-minute SummingMergeTree rollup via materialized view.

## Quickstart
```bash
make test
go run ./cmd/ingestd -sink stdout            # or -sink clickhouse -clickhouse-url http://localhost:8123
go run ./cmd/loadgen -url http://localhost:8080 -rate 5000 -duration 50s -spike tokens -spike-at 40s
docker compose up                            # ClickHouse + ingestd + loadgen + Prometheus
```

```bash
curl -X POST localhost:8080/v1/events -d '[{"timestamp":"2026-01-01T00:00:00Z","request_id":"r1","tenant_id":"acme","model":"m","region":"eu-west","prompt_tokens":512,"completion_tokens":128,"cached_tokens":256,"ttft_ms":180,"latency_ms":2100,"status":"ok"}]'
curl localhost:8080/v1/alerts
curl 'localhost:8080/v1/usage?tenant=acme'
```

## Results
Measured on a shared 4-vCPU cloud VM; indicative only.

Go benchmarks (`go test -bench .`):

| benchmark | events/s |
|---|---|
| decode + validate | 341,303 |
| HTTP ingest handler | 336,267 |

End-to-end `loadgen` against `ingestd` (file sink, unthrottled, 10 s): 3,172,200 events accepted (317,174 events/s), 0 rejected, request latency p50 1.7 ms, p99 6.3 ms (200 events per request).

Anomaly detection (`-rate 5000`, 4x token spike injected at 40 s on one tenant, after the 30 s warm-up): time-to-detect 1.0 s, alert score 12.4 sigma above baseline.

## Limitations
- The detector needs a warm-up (30 ticks by default) before it can alert on a new series.
- The ClickHouse sink was tested against a mock server in unit tests; use `docker compose up` for a real database.
- Single-process ingest; horizontal scaling would sit behind a load balancer with tenant-affine routing.

## License
MIT

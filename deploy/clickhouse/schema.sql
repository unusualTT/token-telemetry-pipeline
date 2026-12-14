-- Token usage events, one row per LLM request.
CREATE DATABASE IF NOT EXISTS telemetry;

CREATE TABLE IF NOT EXISTS telemetry.token_events
(
    timestamp         DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    request_id        String,
    tenant_id         LowCardinality(String),
    model             LowCardinality(String),
    region            LowCardinality(String),
    prompt_tokens     UInt32,
    completion_tokens UInt32,
    cached_tokens     UInt32,
    ttft_ms           Float32,
    latency_ms        Float32,
    status            LowCardinality(String),
    ingested_at       DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toDate(timestamp)
ORDER BY (tenant_id, model, timestamp)
TTL toDateTime(timestamp) + INTERVAL 30 DAY;

-- Per-minute rollup for billing and dashboards. SummingMergeTree collapses
-- rows with the same key during merges; always query with sum() + GROUP BY.
CREATE TABLE IF NOT EXISTS telemetry.token_usage_1m
(
    minute            DateTime('UTC'),
    tenant_id         LowCardinality(String),
    model             LowCardinality(String),
    requests          UInt64,
    errors            UInt64,
    prompt_tokens     UInt64,
    completion_tokens UInt64,
    cached_tokens     UInt64,
    latency_ms_sum    Float64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, model, minute)
TTL minute + INTERVAL 400 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS telemetry.token_usage_1m_mv
TO telemetry.token_usage_1m AS
SELECT
    toStartOfMinute(timestamp)               AS minute,
    tenant_id,
    model,
    count()                                  AS requests,
    countIf(status IN ('error', 'timeout'))  AS errors,
    sum(prompt_tokens)                       AS prompt_tokens,
    sum(completion_tokens)                   AS completion_tokens,
    sum(cached_tokens)                       AS cached_tokens,
    sum(latency_ms)                          AS latency_ms_sum
FROM telemetry.token_events
GROUP BY minute, tenant_id, model;

package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

// ClickHouseConfig configures the ClickHouse HTTP-interface sink.
type ClickHouseConfig struct {
	Endpoint    string // e.g. http://localhost:8123
	Database    string
	Table       string
	User        string
	Password    string
	MaxRetries  int           // retries after the first attempt
	BaseBackoff time.Duration // first retry delay; doubles each attempt
	MaxBackoff  time.Duration
	Timeout     time.Duration // per-attempt HTTP timeout
	// OnRetry, if set, is called before each retry with the failed attempt's error.
	OnRetry func(attempt int, err error)
}

// ClickHouse inserts batches with `INSERT ... FORMAT JSONEachRow` over HTTP.
type ClickHouse struct {
	cfg    ClickHouseConfig
	client *http.Client
	url    string
}

// row is the wire representation; the timestamp uses ClickHouse's native
// DateTime64 text format so no input-format settings are required.
type row struct {
	Timestamp        string  `json:"timestamp"`
	RequestID        string  `json:"request_id"`
	TenantID         string  `json:"tenant_id"`
	Model            string  `json:"model"`
	Region           string  `json:"region"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	TTFTMs           float64 `json:"ttft_ms"`
	LatencyMs        float64 `json:"latency_ms"`
	Status           string  `json:"status"`
}

// NewClickHouse builds a sink. Zero-valued retry settings get sane defaults.
func NewClickHouse(cfg ClickHouseConfig) *ClickHouse {
	if cfg.Database == "" {
		cfg.Database = "telemetry"
	}
	if cfg.Table == "" {
		cfg.Table = "token_events"
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	q := url.Values{}
	q.Set("query", InsertQuery(cfg.Database, cfg.Table))
	return &ClickHouse{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.Timeout},
		url:    cfg.Endpoint + "/?" + q.Encode(),
	}
}

// InsertQuery returns the INSERT statement used for a table.
func InsertQuery(db, table string) string {
	return fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", db, table)
}

func encodeRows(batch []event.Event) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(len(batch) * 256)
	enc := json.NewEncoder(&buf)
	for i := range batch {
		e := &batch[i]
		if err := enc.Encode(row{
			Timestamp: e.Timestamp.UTC().Format("2006-01-02 15:04:05.000"),
			RequestID: e.RequestID, TenantID: e.TenantID, Model: e.Model, Region: e.Region,
			PromptTokens: e.PromptTokens, CompletionTokens: e.CompletionTokens, CachedTokens: e.CachedTokens,
			TTFTMs: e.TTFTMs, LatencyMs: e.LatencyMs, Status: e.Status,
		}); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// retryableError marks failures worth retrying (network errors, 5xx, 429).
type retryableError struct{ err error }

func (r retryableError) Error() string { return r.err.Error() }
func (r retryableError) Unwrap() error { return r.err }

func (c *ClickHouse) Write(ctx context.Context, batch []event.Event) error {
	if len(batch) == 0 {
		return nil
	}
	body, err := encodeRows(batch)
	if err != nil {
		return err
	}
	backoff := c.cfg.BaseBackoff
	for attempt := 0; ; attempt++ {
		err = c.post(ctx, body)
		if err == nil {
			return nil
		}
		if _, ok := err.(retryableError); !ok || attempt >= c.cfg.MaxRetries {
			return fmt.Errorf("clickhouse insert of %d rows failed after %d attempt(s): %w", len(batch), attempt+1, err)
		}
		if c.cfg.OnRetry != nil {
			c.cfg.OnRetry(attempt+1, err)
		}
		// Full jitter in [backoff/2, backoff) avoids synchronized retries.
		sleep := backoff/2 + time.Duration(rand.Int64N(int64(backoff/2)+1))
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return fmt.Errorf("clickhouse insert aborted: %w (last error: %v)", ctx.Err(), err)
		}
		backoff = min(backoff*2, c.cfg.MaxBackoff)
	}
}

func (c *ClickHouse) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if c.cfg.User != "" {
		req.Header.Set("X-ClickHouse-User", c.cfg.User)
		req.Header.Set("X-ClickHouse-Key", c.cfg.Password)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		return retryableError{err}
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	err = fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
		return retryableError{err}
	}
	return err
}

func (c *ClickHouse) Close() error {
	c.client.CloseIdleConnections()
	return nil
}

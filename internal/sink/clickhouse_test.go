package sink

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

func sampleBatch() []event.Event {
	ts := time.Date(2026, 6, 1, 12, 0, 0, 123_000_000, time.UTC)
	return []event.Event{
		{Timestamp: ts, RequestID: "a", TenantID: "acme", Model: "m1", Region: "eu", PromptTokens: 10, CompletionTokens: 5, TTFTMs: 12.5, LatencyMs: 40, Status: "ok"},
		{Timestamp: ts, RequestID: "b", TenantID: "acme", Model: "m1", Region: "eu", PromptTokens: 7, CompletionTokens: 0, LatencyMs: 3, Status: "error"},
	}
}

func fastConfig(endpoint string) ClickHouseConfig {
	return ClickHouseConfig{
		Endpoint: endpoint, Database: "telemetry", Table: "token_events",
		User: "ingest", Password: "secret",
		MaxRetries: 3, BaseBackoff: time.Millisecond, MaxBackoff: 4 * time.Millisecond,
	}
}

func TestClickHouseInsertAndRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if got := r.URL.Query().Get("query"); got != "INSERT INTO telemetry.token_events FORMAT JSONEachRow" {
			t.Errorf("query = %q", got)
		}
		if r.Method != http.MethodPost || r.Header.Get("X-ClickHouse-User") != "ingest" || r.Header.Get("X-ClickHouse-Key") != "secret" {
			t.Errorf("unexpected method/auth: %s %v", r.Method, r.Header)
		}
		body, _ := io.ReadAll(r.Body)
		var rows []map[string]any
		sc := bufio.NewScanner(bytes.NewReader(body))
		for sc.Scan() {
			var m map[string]any
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
				t.Errorf("body line is not JSON: %q", sc.Text())
			}
			rows = append(rows, m)
		}
		if len(rows) != 2 {
			t.Errorf("got %d rows, want 2", len(rows))
		} else {
			if rows[0]["timestamp"] != "2026-06-01 12:00:00.123" || rows[0]["tenant_id"] != "acme" || rows[0]["prompt_tokens"] != 10.0 {
				t.Errorf("unexpected first row: %v", rows[0])
			}
			if rows[1]["status"] != "error" {
				t.Errorf("unexpected second row: %v", rows[1])
			}
		}
		if n <= 2 { // two transient failures, then success
			http.Error(w, "Code: 202. DB::Exception: Too many simultaneous queries", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var retries atomic.Int32
	cfg := fastConfig(srv.URL)
	cfg.OnRetry = func(int, error) { retries.Add(1) }
	ch := NewClickHouse(cfg)
	if err := ch.Write(context.Background(), sampleBatch()); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if calls.Load() != 3 || retries.Load() != 2 {
		t.Fatalf("calls=%d retries=%d, want 3 and 2", calls.Load(), retries.Load())
	}
}

func TestClickHouseGivesUp(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	err := NewClickHouse(fastConfig(srv.URL)).Write(context.Background(), sampleBatch())
	if err == nil || calls.Load() != 4 {
		t.Fatalf("err=%v calls=%d, want error after 4 attempts", err, calls.Load())
	}
}

func TestClickHouseNoRetryOn4xx(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "Code: 60. DB::Exception: Unknown table", http.StatusNotFound)
	}))
	defer srv.Close()
	err := NewClickHouse(fastConfig(srv.URL)).Write(context.Background(), sampleBatch())
	if err == nil || !strings.Contains(err.Error(), "Unknown table") || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d, want single non-retried failure", err, calls.Load())
	}
}

func TestWriterSink(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	if err := w.Write(context.Background(), sampleBatch()); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "\n"); n != 2 {
		t.Fatalf("wrote %d lines, want 2", n)
	}
}

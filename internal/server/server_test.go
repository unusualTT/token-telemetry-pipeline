package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/unusualTT/token-telemetry-pipeline/internal/batcher"
	"github.com/unusualTT/token-telemetry-pipeline/internal/detect"
	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
	"github.com/unusualTT/token-telemetry-pipeline/internal/metrics"
	"github.com/unusualTT/token-telemetry-pipeline/internal/sink"
	"github.com/unusualTT/token-telemetry-pipeline/internal/usage"
)

var now = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

type harness struct {
	srv  http.Handler
	det  *detect.Detector
	sink *sink.Memory
	b    *batcher.Batcher
}

func newHarness(t testing.TB, q Enqueuer) *harness {
	reg := prometheus.NewRegistry()
	v := event.DefaultValidator()
	v.Now = func() time.Time { return now }
	h := &harness{det: detect.New(detect.DefaultConfig(), nil), sink: &sink.Memory{}}
	if q == nil {
		h.b = batcher.New(batcher.Config{MaxRows: 100, FlushInterval: 10 * time.Millisecond}, h.sink.Write)
		t.Cleanup(func() { h.b.Close(context.Background()) })
		q = h.b
	}
	h.srv = New(Deps{
		Validator: v, Queue: q, Detector: h.det, Usage: usage.NewTracker(5 * time.Minute),
		Metrics: metrics.New(reg), Gatherer: reg, EnqueueTimeout: 20 * time.Millisecond,
		Now: func() time.Time { return now },
	}).Handler()
	return h
}

func (h *harness) do(method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func line(id, tenant string, prompt int) string {
	return fmt.Sprintf(`{"timestamp":"2026-06-01T11:59:58Z","request_id":"%s","tenant_id":"%s","model":"m1","region":"eu","prompt_tokens":%d,"completion_tokens":10,"ttft_ms":5,"latency_ms":50,"status":"ok"}`, id, tenant, prompt)
}

func TestIngestNDJSONAndArray(t *testing.T) {
	h := newHarness(t, nil)
	body := line("a", "acme", 100) + "\n" + line("b", "acme", -1) + "\nnot json\n" + line("c", "beta", 7)
	rec := h.do("POST", "/v1/events", body)
	var resp IngestResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if rec.Code != http.StatusAccepted || resp.Accepted != 2 || resp.Rejected != 2 ||
		resp.Reasons[event.ReasonNegative] != 1 || resp.Reasons[event.ReasonMalformed] != 1 {
		t.Fatalf("code=%d resp=%+v", rec.Code, resp)
	}

	rec = h.do("POST", "/v1/events", "["+line("d", "acme", 1)+"]")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("array ingest: %d %s", rec.Code, rec.Body)
	}
	h.b.Close(context.Background())
	if n := len(h.sink.Events()); n != 3 {
		t.Fatalf("sink has %d events, want 3", n)
	}

	rec = h.do("GET", "/metrics", "")
	for _, want := range []string{
		`ttp_events_rejected_total{reason="negative_value"} 1`,
		`ttp_events_accepted_total 3`,
		`ttp_tokens_total{kind="prompt",model="m1"} 108`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func TestIngestBadArray(t *testing.T) {
	h := newHarness(t, nil)
	if rec := h.do("POST", "/v1/events", `[{"tenant_id":`); rec.Code != http.StatusBadRequest {
		t.Fatalf("code = %d, want 400", rec.Code)
	}
}

type fullQueue struct{ room int }

func (f *fullQueue) Add(ctx context.Context, _ event.Event) error {
	if f.room > 0 {
		f.room--
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestIngestBackpressure(t *testing.T) {
	h := newHarness(t, &fullQueue{room: 1})
	rec := h.do("POST", "/v1/events", line("a", "acme", 1)+"\n"+line("b", "acme", 1)+"\n"+line("c", "acme", 1))
	var resp IngestResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if rec.Code != http.StatusServiceUnavailable || resp.Accepted != 1 || resp.Backpressured != 2 || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("code=%d resp=%+v", rec.Code, resp)
	}
}

func TestUsageAndAlerts(t *testing.T) {
	h := newHarness(t, nil)
	h.do("POST", "/v1/events", line("a", "acme", 100)+"\n"+line("b", "acme", 50))
	rec := h.do("GET", "/v1/usage?tenant=acme", "")
	var u usage.Summary
	json.Unmarshal(rec.Body.Bytes(), &u)
	if rec.Code != 200 || u.Total.Requests != 2 || u.Total.PromptTokens != 150 || len(u.ByModel) != 1 || u.Total.AvgLatencyMs != 50 {
		t.Fatalf("usage: %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", "/v1/usage", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("usage without tenant: %d", rec.Code)
	}

	// Drive the detector directly: warm up, then spike acme's token rate.
	for i := 0; i < 40; i++ {
		ts := now.Add(time.Duration(i) * time.Second)
		h.det.Observe(ts, []event.Event{{TenantID: "acme", Model: "m1", PromptTokens: 100, Status: "ok"}})
		h.det.Tick(ts)
	}
	h.det.Observe(now.Add(40*time.Second), []event.Event{{TenantID: "acme", Model: "m1", PromptTokens: 5000, Status: "ok"}})
	h.det.Tick(now.Add(40 * time.Second))

	rec = h.do("GET", "/v1/alerts?tenant=acme&limit=5", "")
	var out struct{ Alerts []detect.Alert }
	json.Unmarshal(rec.Body.Bytes(), &out)
	if len(out.Alerts) != 1 || out.Alerts[0].Signal != detect.SignalTokensPerSec {
		t.Fatalf("alerts: %s", rec.Body)
	}
	if rec := h.do("GET", "/healthz", ""); rec.Code != 200 {
		t.Fatalf("healthz: %d", rec.Code)
	}
}

// BenchmarkIngestHandler measures the full in-process ingest path:
// HTTP handler, NDJSON decode, validation, detector/usage updates and batching
// into a discarding sink. 1000 events per request.
func BenchmarkIngestHandler(b *testing.B) {
	var sb strings.Builder
	for i := 0; i < 1000; i++ {
		sb.WriteString(line(fmt.Sprint("req-", i), fmt.Sprint("tenant-", i%8), 100+i%50))
		sb.WriteByte('\n')
	}
	body := sb.String()
	null := &sink.Null{}
	q := batcher.New(batcher.Config{MaxRows: 5000, FlushInterval: 100 * time.Millisecond, QueueSize: 50_000}, null.Write)
	h := newHarness(b, q)
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.srv.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/events", strings.NewReader(body)))
		if rec.Code != http.StatusAccepted {
			b.Fatalf("code %d: %s", rec.Code, rec.Body)
		}
	}
	b.StopTimer()
	q.Close(context.Background())
	b.ReportMetric(float64(b.N*1000)/b.Elapsed().Seconds(), "events/s")
}

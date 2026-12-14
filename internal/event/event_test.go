package event

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

var fixedNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

func validEvent() Event {
	return Event{
		Timestamp: fixedNow.Add(-time.Second), RequestID: "req-1", TenantID: "acme",
		Model: "llama-70b", Region: "us-east-1", PromptTokens: 512, CompletionTokens: 128,
		CachedTokens: 256, TTFTMs: 80, LatencyMs: 900, Status: StatusOK,
	}
}

func TestValidate(t *testing.T) {
	v := DefaultValidator()
	v.Now = func() time.Time { return fixedNow }
	cases := []struct {
		name   string
		mutate func(*Event)
		reason string
	}{
		{"valid", func(*Event) {}, ""},
		{"missing tenant", func(e *Event) { e.TenantID = "" }, ReasonMissingField},
		{"missing timestamp", func(e *Event) { e.Timestamp = time.Time{} }, ReasonMissingField},
		{"long model", func(e *Event) { e.Model = strings.Repeat("m", 200) }, ReasonFieldTooLong},
		{"negative prompt", func(e *Event) { e.PromptTokens = -1 }, ReasonNegative},
		{"negative latency", func(e *Event) { e.LatencyMs = -5 }, ReasonNegative},
		{"huge completion", func(e *Event) { e.CompletionTokens = 1 << 40 }, ReasonTooLarge},
		{"cached > prompt", func(e *Event) { e.CachedTokens = 1000 }, ReasonInconsistent},
		{"ttft > latency", func(e *Event) { e.TTFTMs = 1000 }, ReasonInconsistent},
		{"bad status", func(e *Event) { e.Status = "weird" }, ReasonInvalidStatus},
		{"future skew", func(e *Event) { e.Timestamp = fixedNow.Add(time.Minute) }, ReasonFutureSkew},
		{"small skew ok", func(e *Event) { e.Timestamp = fixedNow.Add(5 * time.Second) }, ""},
		{"stale", func(e *Event) { e.Timestamp = fixedNow.Add(-48 * time.Hour) }, ReasonTooOld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := validEvent()
			tc.mutate(&e)
			err := v.Validate(&e)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Reason != tc.reason {
				t.Fatalf("got %v, want reason %s", err, tc.reason)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	line := `{"timestamp":"2026-06-01T12:00:00Z","request_id":"r","tenant_id":"t","model":"m","region":"x","status":"ok"}`
	cases := []struct {
		name    string
		body    string
		n, malf int
		wantErr bool
	}{
		{"array", "[" + line + "," + line + "]", 2, 0, false},
		{"ndjson", line + "\n" + line + "\n", 2, 0, false},
		{"ndjson no trailing newline", line + "\n\n" + line, 2, 0, false},
		{"ndjson with bad line", line + "\n{oops\n" + line, 2, 1, false},
		{"bad array", "[" + line + ",{", 0, 0, true},
		{"empty", "  \n", 0, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := 0
			malf, err := Decode(strings.NewReader(tc.body), func(*Event) { n++ })
			if (err != nil) != tc.wantErr || n != tc.n || malf != tc.malf {
				t.Fatalf("n=%d malformed=%d err=%v; want n=%d malformed=%d err=%v", n, malf, err, tc.n, tc.malf, tc.wantErr)
			}
		})
	}
}

func BenchmarkDecodeValidate(b *testing.B) {
	var sb strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&sb, `{"timestamp":"2026-06-01T11:59:59Z","request_id":"req-%d","tenant_id":"acme","model":"llama-70b","region":"us-east-1","prompt_tokens":512,"completion_tokens":128,"cached_tokens":64,"ttft_ms":80,"latency_ms":900,"status":"ok"}`+"\n", i)
	}
	body := sb.String()
	v := DefaultValidator()
	v.Now = func() time.Time { return fixedNow }
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = Decode(strings.NewReader(body), func(e *Event) {
			if err := v.Validate(e); err != nil {
				b.Fatal(err)
			}
		})
	}
	b.ReportMetric(float64(b.N*1000)/b.Elapsed().Seconds(), "events/s")
}

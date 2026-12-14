// Package usage keeps rolling per-tenant, per-model usage aggregates in
// one-minute buckets for a bounded window.
package usage

import (
	"sort"
	"sync"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

// Totals is an aggregate over a set of events.
type Totals struct {
	Model            string  `json:"model,omitempty"`
	Requests         int64   `json:"requests"`
	Errors           int64   `json:"errors"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	AvgLatencyMs     float64 `json:"avg_latency_ms"`
	latencySum       float64
}

func (t *Totals) add(o *Totals) {
	t.Requests += o.Requests
	t.Errors += o.Errors
	t.PromptTokens += o.PromptTokens
	t.CompletionTokens += o.CompletionTokens
	t.CachedTokens += o.CachedTokens
	t.latencySum += o.latencySum
}

type bucketKey struct {
	tenant, model string
	minute        int64
}

// Tracker aggregates by event timestamp. It is safe for concurrent use.
type Tracker struct {
	window time.Duration
	mu     sync.Mutex
	b      map[bucketKey]*Totals
	pruned int64
}

// NewTracker keeps aggregates for the given trailing window.
func NewTracker(window time.Duration) *Tracker {
	return &Tracker{window: window, b: map[bucketKey]*Totals{}}
}

// Add records events, pruning expired buckets at most once per minute.
func (t *Tracker) Add(now time.Time, evs []event.Event) {
	cutoff := now.Add(-t.window).Unix() / 60
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range evs {
		e := &evs[i]
		m := e.Timestamp.Unix() / 60
		if m < cutoff {
			continue
		}
		k := bucketKey{e.TenantID, e.Model, m}
		b := t.b[k]
		if b == nil {
			b = &Totals{}
			t.b[k] = b
		}
		b.Requests++
		if e.IsError() {
			b.Errors++
		}
		b.PromptTokens += e.PromptTokens
		b.CompletionTokens += e.CompletionTokens
		b.CachedTokens += e.CachedTokens
		b.latencySum += e.LatencyMs
	}
	if cutoff > t.pruned {
		for k := range t.b {
			if k.minute < cutoff {
				delete(t.b, k)
			}
		}
		t.pruned = cutoff
	}
}

// Summary is the response for one tenant.
type Summary struct {
	TenantID      string   `json:"tenant_id"`
	WindowSeconds int      `json:"window_seconds"`
	Total         Totals   `json:"total"`
	ByModel       []Totals `json:"by_model"`
}

// Tenant returns the rolling aggregate for a tenant, broken down by model.
func (t *Tracker) Tenant(now time.Time, tenant string) Summary {
	cutoff := now.Add(-t.window).Unix() / 60
	byModel := map[string]*Totals{}
	t.mu.Lock()
	for k, b := range t.b {
		if k.tenant != tenant || k.minute < cutoff {
			continue
		}
		m := byModel[k.model]
		if m == nil {
			m = &Totals{Model: k.model}
			byModel[k.model] = m
		}
		m.add(b)
	}
	t.mu.Unlock()
	s := Summary{TenantID: tenant, WindowSeconds: int(t.window.Seconds()), ByModel: []Totals{}}
	for _, m := range byModel {
		m.finish()
		s.Total.add(m)
		s.ByModel = append(s.ByModel, *m)
	}
	s.Total.finish()
	sort.Slice(s.ByModel, func(i, j int) bool { return s.ByModel[i].Model < s.ByModel[j].Model })
	return s
}

func (t *Totals) finish() {
	if t.Requests > 0 {
		t.AvgLatencyMs = t.latencySum / float64(t.Requests)
	}
}

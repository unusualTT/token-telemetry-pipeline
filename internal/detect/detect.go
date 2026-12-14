// Package detect implements streaming anomaly detection over token usage
// events, per (tenant, model) series.
//
// Events are aggregated into fixed processing-time ticks (1s by default).
// At each tick, two detectors run:
//
//   - an EWMA z-score detector on tokens/sec and mean latency, which keeps an
//     exponentially weighted mean and variance and fires when a new value is
//     more than Threshold standard deviations above the mean;
//   - a rolling-window rate detector on error rate, which fires when the
//     error fraction over the last N ticks exceeds a fixed ceiling.
//
// Both respect a warm-up period and a per-signal cooldown.
package detect

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

// Signal names.
const (
	SignalTokensPerSec = "tokens_per_sec"
	SignalLatency      = "latency_ms"
	SignalErrorRate    = "error_rate"
)

// Alert describes a detected anomaly.
type Alert struct {
	Time     time.Time `json:"time"`
	TenantID string    `json:"tenant_id"`
	Model    string    `json:"model"`
	Signal   string    `json:"signal"`
	Detector string    `json:"detector"` // "ewma_zscore" or "window_rate"
	Value    float64   `json:"value"`
	Baseline float64   `json:"baseline"`
	Score    float64   `json:"score"` // z-score, or observed/threshold ratio
	Message  string    `json:"message"`
}

// EWMA tracks an exponentially weighted mean and variance.
type EWMA struct {
	Alpha    float64
	mean     float64
	variance float64
	n        int
}

// Mean returns the current mean estimate.
func (w *EWMA) Mean() float64 { return w.mean }

// Score returns how many standard deviations x lies above the mean. The
// standard deviation is floored at minStdFrac*|mean| so near-constant series
// do not produce huge scores on tiny fluctuations.
func (w *EWMA) Score(x, minStdFrac float64) float64 {
	std := math.Max(math.Sqrt(w.variance), minStdFrac*math.Abs(w.mean))
	if std < 1e-9 {
		std = 1e-9
	}
	return (x - w.mean) / std
}

// Update folds x into the estimates (West's incremental EWMA variance).
func (w *EWMA) Update(x float64) {
	if w.n == 0 {
		w.mean, w.n = x, 1
		return
	}
	diff := x - w.mean
	incr := w.Alpha * diff
	w.mean += incr
	w.variance = (1 - w.Alpha) * (w.variance + diff*incr)
	w.n++
}

// Config controls detector sensitivity.
type Config struct {
	Tick              time.Duration // aggregation interval
	Alpha             float64       // EWMA smoothing factor
	Threshold         float64       // z-score that triggers an alert
	MinStdFrac        float64       // std floor as a fraction of the mean
	Warmup            int           // ticks before a series may alert
	Cooldown          time.Duration // minimum time between alerts per series+signal
	ErrorWindow       int           // ticks in the error-rate window
	MaxErrorRate      float64       // error fraction that triggers an alert
	MinWindowRequests int           // minimum requests in window to judge error rate
	IdleEvict         time.Duration // drop series with no events for this long
	MaxAlerts         int           // recent alerts retained for the API
}

// DefaultConfig returns settings tuned for ~1s detection latency.
func DefaultConfig() Config {
	return Config{
		Tick: time.Second, Alpha: 0.05, Threshold: 5, MinStdFrac: 0.05, Warmup: 30,
		Cooldown: 30 * time.Second, ErrorWindow: 5, MaxErrorRate: 0.2, MinWindowRequests: 20,
		IdleEvict: 10 * time.Minute, MaxAlerts: 256,
	}
}

type key struct{ tenant, model string }

type counts struct{ requests, errors int }

type series struct {
	cur       counts
	tokens    int64
	latSum    float64
	tokRate   EWMA
	latency   EWMA
	ticks     int
	window    []counts
	lastSeen  time.Time
	lastAlert map[string]time.Time
}

// Detector is safe for concurrent use.
type Detector struct {
	cfg     Config
	onAlert func(Alert)

	mu     sync.Mutex
	series map[key]*series
	recent []Alert // ring buffer
	next   int
}

// New creates a Detector. onAlert, if non-nil, is called for every alert
// (outside the detector's lock).
func New(cfg Config, onAlert func(Alert)) *Detector {
	return &Detector{cfg: cfg, onAlert: onAlert, series: map[key]*series{}}
}

// Observe adds events to the current tick's buckets.
func (d *Detector) Observe(now time.Time, evs []event.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range evs {
		e := &evs[i]
		k := key{e.TenantID, e.Model}
		s := d.series[k]
		if s == nil {
			s = &series{
				tokRate: EWMA{Alpha: d.cfg.Alpha}, latency: EWMA{Alpha: d.cfg.Alpha},
				window: make([]counts, d.cfg.ErrorWindow), lastAlert: map[string]time.Time{},
			}
			d.series[k] = s
		}
		s.cur.requests++
		if e.IsError() {
			s.cur.errors++
		}
		s.tokens += e.TotalTokens()
		s.latSum += e.LatencyMs
		s.lastSeen = now
	}
}

// Tick closes the current bucket for every series and evaluates detectors.
func (d *Detector) Tick(now time.Time) []Alert {
	d.mu.Lock()
	var alerts []Alert
	for k, s := range d.series {
		if now.Sub(s.lastSeen) > d.cfg.IdleEvict {
			delete(d.series, k)
			continue
		}
		alerts = d.evaluate(now, k, s, alerts)
	}
	for _, a := range alerts {
		d.record(a)
	}
	d.mu.Unlock()
	if d.onAlert != nil {
		for _, a := range alerts {
			d.onAlert(a)
		}
	}
	return alerts
}

func (d *Detector) evaluate(now time.Time, k key, s *series, out []Alert) []Alert {
	cfg := d.cfg
	warm := s.ticks >= cfg.Warmup
	fire := func(signal, det string, value, baseline, score float64, msg string) {
		if now.Sub(s.lastAlert[signal]) < cfg.Cooldown {
			return
		}
		s.lastAlert[signal] = now
		out = append(out, Alert{Time: now, TenantID: k.tenant, Model: k.model, Signal: signal,
			Detector: det, Value: value, Baseline: baseline, Score: score, Message: msg})
	}
	zscore := func(w *EWMA, signal string, x float64) {
		if z := w.Score(x, cfg.MinStdFrac); warm && z > cfg.Threshold {
			fire(signal, "ewma_zscore", x, w.Mean(), z,
				fmt.Sprintf("%s %.1f is %.1f sigma above baseline %.1f", signal, x, z, w.Mean()))
		}
		w.Update(x)
	}

	zscore(&s.tokRate, SignalTokensPerSec, float64(s.tokens)/cfg.Tick.Seconds())
	if s.cur.requests > 0 {
		zscore(&s.latency, SignalLatency, s.latSum/float64(s.cur.requests))
	}

	if len(s.window) > 0 {
		s.window[s.ticks%len(s.window)] = s.cur
		var tot counts
		for _, c := range s.window {
			tot.requests += c.requests
			tot.errors += c.errors
		}
		if tot.requests >= cfg.MinWindowRequests {
			rate := float64(tot.errors) / float64(tot.requests)
			if rate > cfg.MaxErrorRate {
				fire(SignalErrorRate, "window_rate", rate, cfg.MaxErrorRate, rate/cfg.MaxErrorRate,
					fmt.Sprintf("error rate %.1f%% over last %d ticks exceeds %.1f%%",
						100*rate, len(s.window), 100*cfg.MaxErrorRate))
			}
		}
	}

	s.cur, s.tokens, s.latSum = counts{}, 0, 0
	s.ticks++
	return out
}

func (d *Detector) record(a Alert) {
	if d.cfg.MaxAlerts <= 0 {
		return
	}
	if len(d.recent) < d.cfg.MaxAlerts {
		d.recent = append(d.recent, a)
		return
	}
	d.recent[d.next] = a
	d.next = (d.next + 1) % d.cfg.MaxAlerts
}

// Recent returns retained alerts, newest first.
func (d *Detector) Recent() []Alert {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Alert, 0, len(d.recent))
	for i := len(d.recent) - 1; i >= 0; i-- {
		out = append(out, d.recent[(d.next+i)%len(d.recent)])
	}
	return out
}

// Run calls Tick every cfg.Tick until ctx is cancelled.
func (d *Detector) Run(ctx context.Context) {
	t := time.NewTicker(d.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			d.Tick(now)
		}
	}
}

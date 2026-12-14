package detect

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

var t0 = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

// feed sends one tick of synthetic traffic: n requests each with the given
// tokens and latency, of which errs fail.
func feed(d *Detector, tick int, n int, tokens int64, latency float64, errs int) []Alert {
	now := t0.Add(time.Duration(tick) * time.Second)
	evs := make([]event.Event, n)
	for i := range evs {
		evs[i] = event.Event{TenantID: "acme", Model: "m", CompletionTokens: tokens, LatencyMs: latency, Status: event.StatusOK}
		if i < errs {
			evs[i].Status = event.StatusError
		}
	}
	d.Observe(now, evs)
	return d.Tick(now)
}

func noisy(r *rand.Rand, mean, sd float64) float64 { return mean + r.NormFloat64()*sd }

func TestNoAlertOnSteadyNoise(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	d := New(DefaultConfig(), nil)
	for tick := 0; tick < 2000; tick++ {
		n := int(noisy(r, 100, 10))
		errs := r.IntN(6) // ~2.5% error rate
		if a := feed(d, tick, n, int64(noisy(r, 200, 20)), noisy(r, 800, 40), errs); len(a) > 0 {
			t.Fatalf("tick %d: unexpected alert %+v", tick, a[0])
		}
	}
}

func TestDetectsSpikes(t *testing.T) {
	cases := []struct {
		name, signal    string
		tokens, latency float64
		errs            int
	}{
		{"token spike", SignalTokensPerSec, 600, 800, 2},
		{"latency spike", SignalLatency, 200, 2400, 2},
		{"error burst", SignalErrorRate, 200, 800, 60},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := rand.New(rand.NewPCG(3, 4))
			d := New(DefaultConfig(), nil)
			tick := 0
			for ; tick < 120; tick++ {
				feed(d, tick, int(noisy(r, 100, 10)), int64(noisy(r, 200, 20)), noisy(r, 800, 40), r.IntN(4))
			}
			for i := 0; i < 3; i++ { // must fire within 3 ticks of spike onset
				alerts := feed(d, tick, 100, int64(tc.tokens), tc.latency, tc.errs)
				tick++
				for _, a := range alerts {
					if a.Signal == tc.signal && a.TenantID == "acme" {
						return
					}
				}
			}
			t.Fatalf("no %s alert within 3 ticks", tc.signal)
		})
	}
}

func TestWarmupSuppressesAlerts(t *testing.T) {
	d := New(DefaultConfig(), nil)
	for tick := 0; tick < 10; tick++ {
		feed(d, tick, 100, 200, 800, 0)
	}
	if a := feed(d, 10, 100, 5000, 800, 0); len(a) != 0 {
		t.Fatalf("alert during warm-up: %+v", a)
	}
}

func TestCooldown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Cooldown = 20 * time.Second
	var got []Alert
	d := New(cfg, func(a Alert) { got = append(got, a) })
	r := rand.New(rand.NewPCG(5, 6))
	tick := 0
	for ; tick < 60; tick++ {
		feed(d, tick, 100, int64(noisy(r, 200, 20)), 800, 0)
	}
	// Two separate spikes 5s apart: the second falls within the cooldown.
	feed(d, tick, 100, 2000, 800, 0)
	for i := 0; i < 4; i++ {
		feed(d, tick+1+i, 100, 200, 800, 0)
	}
	feed(d, tick+5, 100, 4000, 800, 0)
	if len(got) != 1 {
		t.Fatalf("got %d alerts, want 1 (second suppressed by cooldown)", len(got))
	}
	// After the cooldown expires a new spike alerts again.
	for i := 6; i < 30; i++ {
		feed(d, tick+i, 100, 200, 800, 0)
	}
	feed(d, tick+30, 100, 6000, 800, 0)
	if len(got) != 2 {
		t.Fatalf("got %d alerts, want 2 after cooldown", len(got))
	}
	if rec := d.Recent(); len(rec) != 2 || !rec[0].Time.After(rec[1].Time) {
		t.Fatalf("Recent not newest-first: %+v", rec)
	}
}

func TestIdleSeriesEvicted(t *testing.T) {
	d := New(DefaultConfig(), nil)
	feed(d, 0, 10, 1, 1, 0)
	d.Tick(t0.Add(time.Hour))
	if len(d.series) != 0 {
		t.Fatalf("series not evicted")
	}
}

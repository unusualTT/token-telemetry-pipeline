// Command loadgen sends synthetic token usage events to ingestd and can inject
// an anomaly for one tenant to measure time-to-detect.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/detect"
	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

type config struct {
	url                     string
	rate                    float64
	duration                time.Duration
	batch, workers, tenants int
	spike, spikeTenant      string
	spikeAt, spikeFor       time.Duration
	spikeFactor             float64
}

var models = []string{"llama-3-70b", "mixtral-8x22b", "qwen-2-72b"}
var regions = []string{"us-east-1", "eu-west-1", "ap-south-1"}

func main() {
	var c config
	flag.StringVar(&c.url, "url", "http://localhost:8080", "ingestd base URL")
	flag.Float64Var(&c.rate, "rate", 5000, "target events/sec across all workers (0 = unthrottled)")
	flag.DurationVar(&c.duration, "duration", 30*time.Second, "test duration")
	flag.IntVar(&c.batch, "batch", 200, "events per HTTP request")
	flag.IntVar(&c.workers, "workers", 4, "concurrent senders")
	flag.IntVar(&c.tenants, "tenants", 4, "number of synthetic tenants")
	flag.StringVar(&c.spike, "spike", "none", "anomaly to inject: none | tokens | latency | errors")
	flag.StringVar(&c.spikeTenant, "spike-tenant", "tenant-0", "tenant that receives the anomaly")
	flag.DurationVar(&c.spikeAt, "spike-at", 20*time.Second, "offset from start at which the anomaly begins")
	flag.DurationVar(&c.spikeFor, "spike-for", 5*time.Second, "anomaly duration")
	flag.Float64Var(&c.spikeFactor, "spike-factor", 4, "multiplier applied to tokens or latency during the anomaly")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, c.duration)
	defer cancel()

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: c.workers}}
	start := time.Now()
	spikeStart := start.Add(c.spikeAt)

	var ttd chan time.Duration
	if c.spike != "none" {
		ttd = make(chan time.Duration, 1)
		go watchAlerts(ctx, client, c, spikeStart, ttd)
	}

	var sent, accepted, rejected, throttled, failed atomic.Int64
	var latMu sync.Mutex
	var lats []time.Duration
	var wg sync.WaitGroup
	for w := 0; w < c.workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), uint64(start.UnixNano())))
			var tick <-chan time.Time
			if c.rate > 0 {
				t := time.NewTicker(time.Duration(float64(time.Second) * float64(c.batch*c.workers) / c.rate))
				defer t.Stop()
				tick = t.C
			}
			var buf bytes.Buffer
			for seq := 0; ; seq++ {
				if tick != nil {
					select {
					case <-ctx.Done():
						return
					case <-tick:
					}
				} else if ctx.Err() != nil {
					return
				}
				buf.Reset()
				enc := json.NewEncoder(&buf)
				now := time.Now()
				for i := 0; i < c.batch; i++ {
					e := genEvent(r, c, now, fmt.Sprintf("w%d-%d-%d", w, seq, i), spikeStart)
					_ = enc.Encode(&e)
				}
				t0 := time.Now()
				resp, err := post(ctx, client, c.url+"/v1/events", buf.Bytes())
				if err != nil {
					if ctx.Err() == nil {
						failed.Add(1)
					}
					continue
				}
				latMu.Lock()
				lats = append(lats, time.Since(t0))
				latMu.Unlock()
				sent.Add(int64(c.batch))
				accepted.Add(int64(resp.Accepted))
				rejected.Add(int64(resp.Rejected))
				throttled.Add(int64(resp.Backpressured))
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	slices.Sort(lats)
	pct := func(p float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(math.Min(float64(len(lats)-1), p*float64(len(lats))))]
	}
	fmt.Printf("duration        %.1fs\n", elapsed.Seconds())
	fmt.Printf("events sent     %d (%.0f events/s)\n", sent.Load(), float64(sent.Load())/elapsed.Seconds())
	fmt.Printf("accepted        %d (%.0f events/s)\n", accepted.Load(), float64(accepted.Load())/elapsed.Seconds())
	fmt.Printf("rejected        %d, backpressured %d, failed requests %d\n", rejected.Load(), throttled.Load(), failed.Load())
	fmt.Printf("request latency p50=%s p99=%s (batch=%d, n=%d)\n", pct(0.5), pct(0.99), c.batch, len(lats))
	if ttd != nil {
		select {
		case d := <-ttd:
			fmt.Printf("time-to-detect  %s (%s spike on %s)\n", d.Round(time.Millisecond), c.spike, c.spikeTenant)
		default:
			fmt.Printf("time-to-detect  not detected (%s spike on %s)\n", c.spike, c.spikeTenant)
		}
	}
}

func genEvent(r *rand.Rand, c config, now time.Time, id string, spikeStart time.Time) event.Event {
	prompt := int64(200 + r.ExpFloat64()*600)
	completion := int64(50 + r.ExpFloat64()*250)
	ttft := 40 + r.ExpFloat64()*60
	e := event.Event{
		Timestamp: now, RequestID: id,
		TenantID: fmt.Sprintf("tenant-%d", r.IntN(c.tenants)),
		Model:    models[r.IntN(len(models))], Region: regions[r.IntN(len(regions))],
		PromptTokens: prompt, CompletionTokens: completion, CachedTokens: prompt * int64(r.IntN(3)) / 4,
		TTFTMs: ttft, LatencyMs: ttft + float64(completion)*(8+r.Float64()*4), Status: event.StatusOK,
	}
	if r.Float64() < 0.01 {
		e.Status = event.StatusError
	}
	inSpike := !now.Before(spikeStart) && now.Before(spikeStart.Add(c.spikeFor))
	if inSpike && e.TenantID == c.spikeTenant {
		switch c.spike {
		case "tokens":
			e.CompletionTokens = int64(float64(e.CompletionTokens) * c.spikeFactor)
		case "latency":
			e.TTFTMs *= c.spikeFactor
			e.LatencyMs *= c.spikeFactor
		case "errors":
			if r.Float64() < 0.5 {
				e.Status = event.StatusError
			}
		}
	}
	return e
}

type ingestResp struct {
	Accepted, Rejected, Backpressured int
}

func post(ctx context.Context, client *http.Client, url string, body []byte) (ingestResp, error) {
	var out ingestResp
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

// watchAlerts polls /v1/alerts until an alert for the spiked tenant appears
// with a timestamp at or after spike onset, and reports the detection delay
// using the server's alert timestamp.
func watchAlerts(ctx context.Context, client *http.Client, c config, spikeStart time.Time, out chan<- time.Duration) {
	want := map[string]string{"tokens": detect.SignalTokensPerSec, "latency": detect.SignalLatency, "errors": detect.SignalErrorRate}[c.spike]
	select {
	case <-time.After(time.Until(spikeStart)):
	case <-ctx.Done():
		return
	}
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		resp, err := client.Get(c.url + "/v1/alerts?tenant=" + c.spikeTenant)
		if err != nil {
			continue
		}
		var body struct{ Alerts []detect.Alert }
		err = json.NewDecoder(resp.Body).Decode(&body)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil {
			log.Printf("alerts: %v", err)
			continue
		}
		for _, a := range body.Alerts {
			if a.Signal == want && !a.Time.Before(spikeStart) {
				out <- a.Time.Sub(spikeStart)
				return
			}
		}
	}
}

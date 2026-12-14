// Package server exposes the ingest and query HTTP API.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/unusualTT/token-telemetry-pipeline/internal/detect"
	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
	"github.com/unusualTT/token-telemetry-pipeline/internal/metrics"
	"github.com/unusualTT/token-telemetry-pipeline/internal/usage"
)

// Enqueuer accepts validated events for batching (implemented by *batcher.Batcher).
type Enqueuer interface {
	Add(ctx context.Context, e event.Event) error
}

// Deps are the server's collaborators.
type Deps struct {
	Validator *event.Validator
	Queue     Enqueuer
	Detector  *detect.Detector
	Usage     *usage.Tracker
	Metrics   *metrics.Metrics
	Gatherer  prometheus.Gatherer
	// EnqueueTimeout bounds how long a request waits on a full queue before
	// the remainder of its events is refused with 503.
	EnqueueTimeout time.Duration
	MaxBodyBytes   int64
	Now            func() time.Time
}

// Server implements the HTTP API.
type Server struct{ d Deps }

// New returns a Server with defaults applied.
func New(d Deps) *Server {
	if d.EnqueueTimeout <= 0 {
		d.EnqueueTimeout = 2 * time.Second
	}
	if d.MaxBodyBytes <= 0 {
		d.MaxBodyBytes = 16 << 20
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	return &Server{d: d}
}

// Handler returns the routed http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", s.ingest)
	mux.HandleFunc("GET /v1/alerts", s.alerts)
	mux.HandleFunc("GET /v1/usage", s.usage)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.d.Gatherer, promhttp.HandlerOpts{}))
	return mux
}

// IngestResponse summarises the outcome of a POST /v1/events request.
type IngestResponse struct {
	Accepted      int            `json:"accepted"`
	Rejected      int            `json:"rejected"`
	Reasons       map[string]int `json:"rejected_by_reason,omitempty"`
	Backpressured int            `json:"backpressured,omitempty"`
	Error         string         `json:"error,omitempty"`
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	m := s.d.Metrics
	var resp IngestResponse
	reject := func(reason string, n int) {
		if resp.Reasons == nil {
			resp.Reasons = map[string]int{}
		}
		resp.Reasons[reason] += n
		resp.Rejected += n
		m.EventsRejected.WithLabelValues(reason).Add(float64(n))
	}

	var valid []event.Event
	malformed, err := event.Decode(http.MaxBytesReader(w, r.Body, s.d.MaxBodyBytes), func(e *event.Event) {
		m.EventsReceived.Inc()
		if verr := s.d.Validator.Validate(e); verr != nil {
			var ve *event.ValidationError
			if errors.As(verr, &ve) {
				reject(ve.Reason, 1)
			}
			return
		}
		valid = append(valid, *e)
	})
	if malformed > 0 {
		m.EventsReceived.Add(float64(malformed))
		reject(event.ReasonMalformed, malformed)
	}
	if err != nil {
		status := http.StatusBadRequest
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			status = http.StatusRequestEntityTooLarge
		}
		resp.Error = err.Error()
		writeJSON(w, status, resp)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.d.EnqueueTimeout)
	defer cancel()
	for i := range valid {
		if err := s.d.Queue.Add(ctx, valid[i]); err != nil {
			resp.Backpressured = len(valid) - i
			resp.Error = "ingest queue full: " + err.Error()
			valid = valid[:i]
			break
		}
	}
	resp.Accepted = len(valid)
	s.observe(valid)

	status := http.StatusAccepted
	if resp.Backpressured > 0 {
		m.EventsDropped.Add(float64(resp.Backpressured))
		w.Header().Set("Retry-After", "1")
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, resp)
}

// observe feeds accepted events to the detector, usage tracker and counters.
func (s *Server) observe(evs []event.Event) {
	if len(evs) == 0 {
		return
	}
	now := s.d.Now()
	s.d.Detector.Observe(now, evs)
	s.d.Usage.Add(now, evs)
	type sums struct{ prompt, completion, cached int64 }
	byModel := map[string]*sums{}
	for i := range evs {
		e := &evs[i]
		t := byModel[e.Model]
		if t == nil {
			t = &sums{}
			byModel[e.Model] = t
		}
		t.prompt += e.PromptTokens
		t.completion += e.CompletionTokens
		t.cached += e.CachedTokens
	}
	for model, t := range byModel {
		s.d.Metrics.Tokens.WithLabelValues(model, "prompt").Add(float64(t.prompt))
		s.d.Metrics.Tokens.WithLabelValues(model, "completion").Add(float64(t.completion))
		s.d.Metrics.Tokens.WithLabelValues(model, "cached").Add(float64(t.cached))
	}
	s.d.Metrics.EventsAccepted.Add(float64(len(evs)))
}

func (s *Server) alerts(w http.ResponseWriter, r *http.Request) {
	alerts := s.d.Detector.Recent()
	if tenant := r.URL.Query().Get("tenant"); tenant != "" {
		filtered := alerts[:0:0]
		for _, a := range alerts {
			if a.TenantID == tenant {
				filtered = append(filtered, a)
			}
		}
		alerts = filtered
	}
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n >= 0 && n < len(alerts) {
		alerts = alerts[:n]
	}
	writeJSON(w, http.StatusOK, map[string]any{"alerts": alerts})
}

func (s *Server) usage(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	if tenant == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tenant query parameter is required"})
		return
	}
	writeJSON(w, http.StatusOK, s.d.Usage.Tenant(s.d.Now(), tenant))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

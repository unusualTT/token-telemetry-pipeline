// Package event defines the token usage event schema, decoding and validation.
package event

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// Event is a single LLM request's token usage record, emitted by a serving node.
type Event struct {
	Timestamp        time.Time `json:"timestamp"`
	RequestID        string    `json:"request_id"`
	TenantID         string    `json:"tenant_id"`
	Model            string    `json:"model"`
	Region           string    `json:"region"`
	PromptTokens     int64     `json:"prompt_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	CachedTokens     int64     `json:"cached_tokens"`
	TTFTMs           float64   `json:"ttft_ms"`
	LatencyMs        float64   `json:"latency_ms"`
	Status           string    `json:"status"`
}

// Status values accepted by the validator.
const (
	StatusOK        = "ok"
	StatusError     = "error"
	StatusTimeout   = "timeout"
	StatusCancelled = "cancelled"
)

// TotalTokens returns prompt + completion tokens.
func (e *Event) TotalTokens() int64 { return e.PromptTokens + e.CompletionTokens }

// IsError reports whether the request failed server-side.
func (e *Event) IsError() bool { return e.Status == StatusError || e.Status == StatusTimeout }

// Rejection reasons, used as metric label values.
const (
	ReasonMalformed     = "malformed_json"
	ReasonMissingField  = "missing_field"
	ReasonFieldTooLong  = "field_too_long"
	ReasonNegative      = "negative_value"
	ReasonTooLarge      = "value_too_large"
	ReasonInconsistent  = "inconsistent_values"
	ReasonInvalidStatus = "invalid_status"
	ReasonFutureSkew    = "future_timestamp"
	ReasonTooOld        = "stale_timestamp"
)

// ValidationError carries a stable machine-readable reason.
type ValidationError struct {
	Reason string
	Detail string
}

func (e *ValidationError) Error() string { return e.Reason + ": " + e.Detail }

func invalid(reason, format string, args ...any) error {
	return &ValidationError{Reason: reason, Detail: fmt.Sprintf(format, args...)}
}

// Validator checks events against schema and sanity limits.
type Validator struct {
	MaxFutureSkew time.Duration // reject timestamps further than this ahead of now
	MaxAge        time.Duration // reject timestamps older than this
	MaxTokens     int64         // per-field upper bound
	MaxFieldLen   int           // max length of string fields
	Now           func() time.Time
}

// DefaultValidator returns a Validator with conservative defaults.
func DefaultValidator() *Validator {
	return &Validator{
		MaxFutureSkew: 30 * time.Second,
		MaxAge:        24 * time.Hour,
		MaxTokens:     10_000_000,
		MaxFieldLen:   128,
		Now:           time.Now,
	}
}

// Validate returns nil or a *ValidationError.
func (v *Validator) Validate(e *Event) error {
	for _, f := range [...]struct{ name, val string }{
		{"request_id", e.RequestID}, {"tenant_id", e.TenantID},
		{"model", e.Model}, {"region", e.Region}, {"status", e.Status},
	} {
		if f.val == "" {
			return invalid(ReasonMissingField, "%s is required", f.name)
		}
		if len(f.val) > v.MaxFieldLen {
			return invalid(ReasonFieldTooLong, "%s exceeds %d bytes", f.name, v.MaxFieldLen)
		}
	}
	if e.Timestamp.IsZero() {
		return invalid(ReasonMissingField, "timestamp is required")
	}
	for _, f := range [...]struct {
		name string
		val  float64
	}{
		{"prompt_tokens", float64(e.PromptTokens)}, {"completion_tokens", float64(e.CompletionTokens)},
		{"cached_tokens", float64(e.CachedTokens)}, {"ttft_ms", e.TTFTMs}, {"latency_ms", e.LatencyMs},
	} {
		if f.val < 0 {
			return invalid(ReasonNegative, "%s is negative", f.name)
		}
	}
	if e.PromptTokens > v.MaxTokens || e.CompletionTokens > v.MaxTokens {
		return invalid(ReasonTooLarge, "token count exceeds %d", v.MaxTokens)
	}
	if e.CachedTokens > e.PromptTokens {
		return invalid(ReasonInconsistent, "cached_tokens > prompt_tokens")
	}
	if e.TTFTMs > e.LatencyMs {
		return invalid(ReasonInconsistent, "ttft_ms > latency_ms")
	}
	switch e.Status {
	case StatusOK, StatusError, StatusTimeout, StatusCancelled:
	default:
		return invalid(ReasonInvalidStatus, "unknown status %q", e.Status)
	}
	now := v.Now()
	if e.Timestamp.After(now.Add(v.MaxFutureSkew)) {
		return invalid(ReasonFutureSkew, "timestamp %s ahead of server clock", e.Timestamp.Sub(now))
	}
	if e.Timestamp.Before(now.Add(-v.MaxAge)) {
		return invalid(ReasonTooOld, "timestamp older than %s", v.MaxAge)
	}
	return nil
}

// ErrBadArray is returned when a JSON array body cannot be parsed.
var ErrBadArray = errors.New("malformed JSON array")

// Decode parses either a JSON array of events or newline-delimited JSON.
// For NDJSON, malformed lines are skipped and counted; a malformed array
// fails as a whole because its boundaries cannot be recovered.
func Decode(r io.Reader, fn func(*Event)) (malformed int, err error) {
	br := bufio.NewReaderSize(r, 64<<10)
	first, err := peekNonSpace(br)
	if err == io.EOF {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if first == '[' {
		var evs []Event
		if err := json.NewDecoder(br).Decode(&evs); err != nil {
			return 0, fmt.Errorf("%w: %v", ErrBadArray, err)
		}
		for i := range evs {
			fn(&evs[i])
		}
		return 0, nil
	}
	for {
		line, rerr := br.ReadSlice('\n')
		if rerr == bufio.ErrBufferFull {
			// Line longer than the buffer: treat as malformed and skip the rest of it.
			malformed++
			for rerr == bufio.ErrBufferFull {
				_, rerr = br.ReadSlice('\n')
			}
			line = nil
		}
		if line = bytes.TrimSpace(line); len(line) > 0 {
			var e Event
			if json.Unmarshal(line, &e) != nil {
				malformed++
			} else {
				fn(&e)
			}
		}
		if rerr == io.EOF {
			return malformed, nil
		}
		if rerr != nil {
			return malformed, rerr
		}
	}
}

func peekNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		}
		return b, br.UnreadByte()
	}
}

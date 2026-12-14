// Package sink defines batch destinations for token usage events.
package sink

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"sync"
	"sync/atomic"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

// Sink persists batches of events. Implementations must be safe for
// concurrent use and must not retain the batch slice after Write returns.
type Sink interface {
	Write(ctx context.Context, batch []event.Event) error
	Close() error
}

// Writer writes events as NDJSON to an io.Writer (stdout or a file).
type Writer struct {
	mu sync.Mutex
	w  *bufio.Writer
	c  io.Closer
}

// NewWriter wraps w. If w is an io.Closer it is closed by Close.
func NewWriter(w io.Writer) *Writer {
	s := &Writer{w: bufio.NewWriterSize(w, 256<<10)}
	if c, ok := w.(io.Closer); ok {
		s.c = c
	}
	return s
}

func (s *Writer) Write(_ context.Context, batch []event.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	enc := json.NewEncoder(s.w)
	for i := range batch {
		if err := enc.Encode(&batch[i]); err != nil {
			return err
		}
	}
	return s.w.Flush()
}

func (s *Writer) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.w.Flush()
	if s.c != nil {
		if cerr := s.c.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// Memory keeps every written event in memory. Intended for tests.
type Memory struct {
	mu     sync.Mutex
	events []event.Event
}

func (m *Memory) Write(_ context.Context, batch []event.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, batch...)
	return nil
}

func (m *Memory) Close() error { return nil }

// Events returns a copy of everything written so far.
func (m *Memory) Events() []event.Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]event.Event(nil), m.events...)
}

// Null discards events but counts them. Useful for load testing the ingest path.
type Null struct{ rows atomic.Int64 }

func (n *Null) Write(_ context.Context, batch []event.Event) error {
	n.rows.Add(int64(len(batch)))
	return nil
}

func (n *Null) Close() error { return nil }

// Rows returns the number of events written.
func (n *Null) Rows() int64 { return n.rows.Load() }

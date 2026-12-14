// Package batcher accumulates events into size- or time-bounded batches and
// hands them to a flush function. A bounded queue provides backpressure.
package batcher

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

// ErrClosed is returned by Add after Close has been called.
var ErrClosed = errors.New("batcher closed")

// FlushFunc writes a batch. The batcher does not reuse the slice afterwards.
type FlushFunc func(ctx context.Context, batch []event.Event) error

// Config controls batching behaviour.
type Config struct {
	MaxRows       int           // flush when this many rows are buffered
	FlushInterval time.Duration // flush a non-empty batch at least this often
	QueueSize     int           // capacity of the bounded input queue
	// OnFlush, if set, is called after every flush attempt.
	OnFlush func(rows int, took time.Duration, err error)
}

// Batcher is safe for concurrent use by multiple producers.
type Batcher struct {
	cfg    Config
	flush  FlushFunc
	in     chan event.Event
	mu     sync.RWMutex // guards closed against concurrent sends on in
	closed bool
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// New creates and starts a Batcher.
func New(cfg Config, flush FlushFunc) *Batcher {
	if cfg.MaxRows <= 0 {
		cfg.MaxRows = 10_000
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4 * cfg.MaxRows
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Batcher{
		cfg: cfg, flush: flush, in: make(chan event.Event, cfg.QueueSize),
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	go b.run()
	return b
}

// Add enqueues an event, blocking while the queue is full until ctx is done.
// Callers bound the wait with a context deadline to apply backpressure upstream.
func (b *Batcher) Add(ctx context.Context, e event.Event) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	select {
	case b.in <- e:
		return nil
	default:
	}
	select {
	case b.in <- e:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// QueueDepth returns the number of events waiting to be batched.
func (b *Batcher) QueueDepth() int { return len(b.in) }

// Close stops accepting events, drains the queue and flushes what remains.
// If ctx expires first, in-flight flushes are cancelled and ctx.Err() is returned.
func (b *Batcher) Close(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.in)
	}
	b.mu.Unlock()
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		b.cancel()
		<-b.done
		return ctx.Err()
	}
}

func (b *Batcher) run() {
	defer close(b.done)
	defer b.cancel()
	batch := make([]event.Event, 0, b.cfg.MaxRows)
	ticker := time.NewTicker(b.cfg.FlushInterval)
	defer ticker.Stop()

	doFlush := func() {
		if len(batch) == 0 {
			return
		}
		start := time.Now()
		err := b.flush(b.ctx, batch)
		if b.cfg.OnFlush != nil {
			b.cfg.OnFlush(len(batch), time.Since(start), err)
		}
		batch = make([]event.Event, 0, b.cfg.MaxRows)
	}

	for {
		select {
		case e, ok := <-b.in:
			if !ok {
				doFlush()
				return
			}
			batch = append(batch, e)
			if len(batch) >= b.cfg.MaxRows {
				doFlush()
				ticker.Reset(b.cfg.FlushInterval)
			}
		case <-ticker.C:
			doFlush()
		}
	}
}

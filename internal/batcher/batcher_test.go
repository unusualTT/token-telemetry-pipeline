package batcher

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/unusualTT/token-telemetry-pipeline/internal/event"
)

type recorder struct {
	mu      sync.Mutex
	batches [][]event.Event
}

func (r *recorder) flush(_ context.Context, b []event.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, b)
	return nil
}

func (r *recorder) sizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]int, len(r.batches))
	for i, b := range r.batches {
		out[i] = len(b)
	}
	return out
}

func addN(t *testing.T, b *Batcher, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := b.Add(context.Background(), event.Event{RequestID: "r"}); err != nil {
			t.Fatal(err)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before deadline")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFlushBySize(t *testing.T) {
	r := &recorder{}
	b := New(Config{MaxRows: 10, FlushInterval: time.Hour}, r.flush)
	addN(t, b, 25)
	waitFor(t, func() bool { return len(r.sizes()) == 2 })
	if got := r.sizes(); got[0] != 10 || got[1] != 10 {
		t.Fatalf("sizes = %v", got)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := r.sizes(); len(got) != 3 || got[2] != 5 {
		t.Fatalf("after close sizes = %v, want trailing batch of 5", got)
	}
}

func TestFlushByTime(t *testing.T) {
	r := &recorder{}
	b := New(Config{MaxRows: 1000, FlushInterval: 20 * time.Millisecond}, r.flush)
	defer b.Close(context.Background())
	addN(t, b, 3)
	waitFor(t, func() bool { s := r.sizes(); return len(s) == 1 && s[0] == 3 })
}

func TestDrainOnClose(t *testing.T) {
	r := &recorder{}
	b := New(Config{MaxRows: 100, FlushInterval: time.Hour, QueueSize: 1000}, r.flush)
	addN(t, b, 250)
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, s := range r.sizes() {
		total += s
	}
	if total != 250 {
		t.Fatalf("flushed %d rows, want 250", total)
	}
	if err := b.Add(context.Background(), event.Event{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close = %v, want ErrClosed", err)
	}
}

func TestBackpressure(t *testing.T) {
	release := make(chan struct{})
	var flushed sync.WaitGroup
	flushed.Add(1)
	var once sync.Once
	slow := func(ctx context.Context, _ []event.Event) error {
		once.Do(flushed.Done)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	b := New(Config{MaxRows: 1, FlushInterval: time.Hour, QueueSize: 4}, slow)
	addN(t, b, 1)
	flushed.Wait() // the run loop is now blocked inside flush
	addN(t, b, 4)  // fills the queue exactly

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := b.Add(ctx, event.Event{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Add on full queue = %v, want deadline exceeded", err)
	}
	if time.Since(start) < 25*time.Millisecond {
		t.Fatal("Add returned before its deadline; expected it to block")
	}
	if d := b.QueueDepth(); d != 4 {
		t.Fatalf("queue depth = %d, want 4", d)
	}
	close(release)
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCloseDeadlineCancelsFlush(t *testing.T) {
	stuck := func(ctx context.Context, _ []event.Event) error { <-ctx.Done(); return ctx.Err() }
	b := New(Config{MaxRows: 1, FlushInterval: time.Hour}, stuck)
	addN(t, b, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want deadline exceeded", err)
	}
}

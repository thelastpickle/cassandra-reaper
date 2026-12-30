package cassandra

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestInParallel(t *testing.T) {
	var running, most, calls atomic.Int32
	seen := make([]bool, 100)
	if err := inParallel(context.Background(), len(seen), func(_ context.Context, i int) error {
		now := running.Add(1)
		defer running.Add(-1)
		for m := most.Load(); now > m && !most.CompareAndSwap(m, now); m = most.Load() {
		}
		calls.Add(1)
		seen[i] = true
		time.Sleep(5 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, ok := range seen {
		if !ok {
			t.Errorf("not called for %d", i)
		}
	}
	if calls.Load() != 100 || most.Load() > maxParallel || most.Load() < 2 {
		t.Errorf("%d calls, at most %d at a time; want 100, in parallel, at most %d", calls.Load(), most.Load(), maxParallel)
	}
	if err := inParallel(context.Background(), 0, nil); err != nil {
		t.Errorf("no calls: %v", err)
	}
}

func TestInParallel_firstErrorStops(t *testing.T) {
	first := errors.New("first")
	var calls atomic.Int32
	err := inParallel(context.Background(), 1000, func(ctx context.Context, i int) error {
		calls.Add(1)
		if i == 3 {
			return first
		}
		<-ctx.Done() // as a statement that is still waiting for Cassandra
		return ctx.Err()
	})
	if !errors.Is(err, first) || calls.Load() > maxParallel {
		t.Errorf("err = %v after %d calls, want the first error", err, calls.Load())
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := inParallel(cancelled, 5, func(context.Context, int) error { t.Error("called"); return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: err = %v", err)
	}
}

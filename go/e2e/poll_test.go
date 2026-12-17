package e2e

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPoll_succeeds(t *testing.T) {
	calls := 0
	err := Poll(context.Background(), "three calls", time.Millisecond, time.Second, func() (bool, error) {
		calls++
		return calls == 3, nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("Poll = %v after %d calls, want nil after 3", err, calls)
	}
}

func TestPoll_fatalError(t *testing.T) {
	boom := errors.New("boom")
	err := Poll(context.Background(), "x", time.Millisecond, time.Second, func() (bool, error) { return false, boom })
	if !errors.Is(err, boom) {
		t.Fatalf("Poll = %v, want boom", err)
	}
}

func TestPoll_timesOut(t *testing.T) {
	err := Poll(context.Background(), "the run to be DONE", time.Millisecond, 20*time.Millisecond, func() (bool, error) { return false, nil })
	if err == nil || !strings.Contains(err.Error(), "the run to be DONE") || !strings.Contains(err.Error(), "20ms") {
		t.Fatalf("Poll = %v, want a timeout naming what was awaited", err)
	}
}

func TestPoll_contextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Poll(ctx, "x", time.Hour, time.Hour, func() (bool, error) { return false, nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Poll = %v, want context.Canceled", err)
	}
}

package service

import (
	"context"
	"testing"
	"time"
)

// A condition that is already set, or a wait that is not allowed to block, answers at once and
// never reports the cancellation of the context, whichever way a select would break the tie.
func TestSimpleCondition_awaitDoesNotBlockGoExtra(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 200 {
		c := newSimpleCondition()
		c.Lock()
		c.signalAll()
		got, err := c.await(ctx, time.Hour)
		c.Unlock()
		if err != nil || !got {
			t.Fatalf("await on a set condition = %v, %v; want true, nil", got, err)
		}

		c = newSimpleCondition()
		c.Lock()
		got, err = c.await(ctx, 0)
		c.Unlock()
		if err != nil || got {
			t.Fatalf("await with no timeout = %v, %v; want false, nil", got, err)
		}
	}
}

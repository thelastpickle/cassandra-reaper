package e2e

import (
	"context"
	"fmt"
	"time"
)

// Poll calls cond every interval until it answers true, returns an error, ctx ends or limit
// passes. what names the awaited condition in the timeout error.
func Poll(ctx context.Context, what string, interval, limit time.Duration, cond func() (bool, error)) error {
	deadline := time.Now().Add(limit)
	for {
		done, err := cond()
		if err != nil {
			return fmt.Errorf("waiting for %s: %w", what, err)
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: not reached within %s", what, limit)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: %w", what, ctx.Err())
		case <-time.After(interval):
		}
	}
}

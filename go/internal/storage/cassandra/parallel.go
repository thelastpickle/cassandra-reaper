package cassandra

import (
	"context"
	"sync"
)

// maxParallel is how many statements one DAO call has in flight at most.
const maxParallel = 32

// inParallel calls f for 0 to n-1, at most maxParallel at a time, and waits for the calls. The
// first error stops it and is returned.
//
// Java sends such statements all at once (CqlSession.executeAsync).
func inParallel(ctx context.Context, n int, f func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	slots := make(chan struct{}, maxParallel)
	for i := range n {
		slots <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := f(ctx, i); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

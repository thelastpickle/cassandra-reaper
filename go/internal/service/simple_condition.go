package service

// Java member                        | Go member                    | Notes
// (the object monitor)               | simpleCondition.mu, Lock, Unlock | Java callers write synchronized (condition); Go callers Lock/Unlock. Not reentrant.
// set                                | set                          |
// await()                            | (none)                       | Unused by Java's SegmentRunner.
// await(time, unit)                  | await(ctx, timeout)          | ctx cancellation stands in for InterruptedException.
// reset                              | reset                        |
// signal                             | (none)                       | Java throws UnsupportedOperationException.
// signalAll                          | signalAll                    | Closes ch, waking every waiter.
// isSignaled                         | isSignaled                   |
// awaitUninterruptibly, awaitNanos,  | (none)                       | Java throws UnsupportedOperationException.
//   awaitUntil                       |                              |

import (
	"context"
	"sync"
	"time"
)

// simpleCondition is a condition without spurious wakeups or lost signals: await called after
// signalAll returns at once. It is its own monitor, as the Java class is: every method below
// except Lock and Unlock must be called with c locked, as every Java call site is inside
// synchronized (condition). await releases the lock while it waits, as Object.wait does.
//
// Java: SimpleCondition
type simpleCondition struct {
	mu  sync.Mutex
	set bool
	ch  chan struct{} // closed by signalAll; replaced by reset
}

func newSimpleCondition() *simpleCondition {
	return &simpleCondition{ch: make(chan struct{})}
}

// Lock enters the monitor: synchronized (condition) {.
func (c *simpleCondition) Lock() { c.mu.Lock() }

// Unlock leaves the monitor.
func (c *simpleCondition) Unlock() { c.mu.Unlock() }

// await waits until signalAll is called or timeout elapses, releasing the lock meanwhile, and
// returns whether the condition is set. A cancelled ctx ends the wait with ctx's error (Java's
// InterruptedException). c must be locked; it is locked again on return.
//
// Java: SimpleCondition.await(long, TimeUnit)
func (c *simpleCondition) await(ctx context.Context, timeout time.Duration) (bool, error) {
	if c.set || timeout <= 0 {
		return c.set, nil
	}
	ch := c.ch
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	c.mu.Unlock()
	var err error
	select {
	case <-ch:
	case <-timer.C:
	case <-ctx.Done():
		err = ctx.Err()
	}
	c.mu.Lock()
	if err != nil {
		return false, err
	}
	return c.set, nil
}

// reset clears the condition. c must be locked.
//
// Java: SimpleCondition.reset
func (c *simpleCondition) reset() {
	if c.set {
		c.set = false
		c.ch = make(chan struct{})
	}
}

// signalAll sets the condition and wakes every waiter. c must be locked.
//
// Java: SimpleCondition.signalAll
func (c *simpleCondition) signalAll() {
	if !c.set {
		c.set = true
		close(c.ch)
	}
}

// isSignaled reports whether the condition is set. c must be locked.
//
// Java: SimpleCondition.isSignaled
func (c *simpleCondition) isSignaled() bool { return c.set }

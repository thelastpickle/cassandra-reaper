package service

import (
	"context"
	"errors"
	"testing"
	"time"
)

func awaitLocked(c *simpleCondition, ctx context.Context, d time.Duration) (bool, error) {
	c.Lock()
	defer c.Unlock()
	return c.await(ctx, d)
}

func TestSimpleCondition_signalBeforeAwait(t *testing.T) {
	c := newSimpleCondition()
	c.Lock()
	c.signalAll()
	c.Unlock()
	start := time.Now()
	set, err := awaitLocked(c, context.Background(), time.Minute)
	if err != nil || !set {
		t.Fatalf("await = %v, %v; want true, nil", set, err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("await waited %v after an earlier signal", time.Since(start))
	}
}

func TestSimpleCondition_awaitTimesOut(t *testing.T) {
	c := newSimpleCondition()
	start := time.Now()
	set, err := awaitLocked(c, context.Background(), 50*time.Millisecond)
	if err != nil || set {
		t.Fatalf("await = %v, %v; want false, nil", set, err)
	}
	if el := time.Since(start); el < 50*time.Millisecond {
		t.Fatalf("await returned after %v, before the 50ms timeout", el)
	}
}

func TestSimpleCondition_signalWakesWaiter(t *testing.T) {
	c := newSimpleCondition()
	done := make(chan bool)
	go func() {
		set, _ := awaitLocked(c, context.Background(), time.Minute)
		done <- set
	}()
	time.Sleep(20 * time.Millisecond)
	c.Lock()
	c.signalAll()
	c.Unlock()
	select {
	case set := <-done:
		if !set {
			t.Fatal("await returned false after signalAll")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter not woken by signalAll")
	}
}

func TestSimpleCondition_awaitReleasesLock(t *testing.T) {
	c := newSimpleCondition()
	waiting := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Lock()
		close(waiting)
		_, _ = c.await(context.Background(), time.Minute)
		if !c.isSignaled() {
			t.Error("await returned without the signal")
		}
		c.Unlock()
	}()
	<-waiting
	// Lock is acquired only once the waiter has released it inside await.
	c.Lock()
	c.signalAll()
	c.Unlock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not return")
	}
}

func TestSimpleCondition_contextCancel(t *testing.T) {
	c := newSimpleCondition()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		_, err := awaitLocked(c, ctx, time.Minute)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("await error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("await not interrupted by cancel")
	}
}

func TestSimpleCondition_reset(t *testing.T) {
	c := newSimpleCondition()
	c.Lock()
	defer c.Unlock()
	c.signalAll()
	if !c.isSignaled() {
		t.Fatal("isSignaled false after signalAll")
	}
	c.reset()
	if c.isSignaled() {
		t.Fatal("isSignaled true after reset")
	}
	set, err := c.await(context.Background(), 10*time.Millisecond)
	if err != nil || set {
		t.Fatalf("await after reset = %v, %v; want false, nil", set, err)
	}
	c.signalAll()
	if set, _ := c.await(context.Background(), time.Minute); !set {
		t.Fatal("await after reset and signal = false")
	}
}

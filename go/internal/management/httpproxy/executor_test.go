package httpproxy

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSerialExecutor_order(t *testing.T) {
	e := newSerialExecutor()
	defer e.shutdown()
	const n = 1000
	var got []int // only the executor goroutine appends
	done := make(chan struct{})
	for i := range n {
		if err := e.submit(func() {
			got = append(got, i)
			if i == n-1 {
				close(done)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("tasks did not run")
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("task %d ran at position %d", v, i)
		}
	}
}

func TestSerialExecutor_shutdownDrains(t *testing.T) {
	e := newSerialExecutor()
	release := make(chan struct{})
	var mu sync.Mutex
	ran := 0
	if err := e.submit(func() { <-release }); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if err := e.submit(func() { mu.Lock(); ran++; mu.Unlock() }); err != nil {
			t.Fatal(err)
		}
	}
	e.shutdown()
	if err := e.submit(func() { t.Error("task submitted after shutdown ran") }); !errors.Is(err, errRejected) {
		t.Fatalf("submit after shutdown = %v, want errRejected", err)
	}
	e.shutdown() // no-op
	close(release)
	select {
	case <-e.done:
	case <-time.After(5 * time.Second):
		t.Fatal("executor goroutine did not exit")
	}
	if ran != 10 {
		t.Errorf("ran %d queued tasks after shutdown, want 10", ran)
	}
}

func TestSerialExecutor_survivesPanic(t *testing.T) {
	e := newSerialExecutor()
	defer e.shutdown()
	done := make(chan struct{})
	if err := e.submit(func() { panic("boom") }); err != nil {
		t.Fatal(err)
	}
	if err := e.submit(func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("task after a panicking task did not run")
	}
}

func TestSerialExecutor_submitNeverBlocks(t *testing.T) {
	e := newSerialExecutor()
	release := make(chan struct{})
	if err := e.submit(func() { <-release }); err != nil {
		t.Fatal(err)
	}
	submitted := make(chan struct{})
	go func() {
		for range 10000 {
			_ = e.submit(func() {})
		}
		close(submitted)
	}()
	select {
	case <-submitted:
	case <-time.After(5 * time.Second):
		t.Fatal("submit blocked while the running task blocks")
	}
	close(release)
	e.shutdown()
	select {
	case <-e.done:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not drain")
	}
}

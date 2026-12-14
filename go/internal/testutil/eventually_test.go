package testutil

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// recordingTB records Fatalf instead of stopping the test, so Eventually's failure path can be
// observed. Methods it doesn't override panic through the nil embedded TB.
type recordingTB struct {
	testing.TB
	failed bool
	msg    string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.failed = true
	r.msg = fmt.Sprintf(format, args...)
}

func TestEventually_passesWhenConditionTurnsTrue(t *testing.T) {
	var n atomic.Int32
	go func() {
		time.Sleep(30 * time.Millisecond)
		n.Store(1)
	}()
	rec := &recordingTB{}
	Eventually(rec, func() bool { return n.Load() == 1 }, 2*time.Second)
	if rec.failed {
		t.Fatalf("Eventually failed: %s", rec.msg)
	}
}

func TestEventually_passesAtOnceWhenAlreadyTrue(t *testing.T) {
	calls := 0
	rec := &recordingTB{}
	Eventually(rec, func() bool { calls++; return true }, time.Second)
	if rec.failed || calls != 1 {
		t.Fatalf("failed = %v, calls = %d; want false, 1", rec.failed, calls)
	}
}

func TestEventually_failsOnTimeout(t *testing.T) {
	rec := &recordingTB{}
	start := time.Now()
	Eventually(rec, func() bool { return false }, 50*time.Millisecond)
	if !rec.failed {
		t.Fatal("Eventually did not fail on timeout")
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("Eventually gave up after %v, before the 50ms timeout", elapsed)
	}
	if !strings.Contains(rec.msg, "50ms") {
		t.Fatalf("message %q does not name the timeout", rec.msg)
	}
}

func TestEventually_failureMessageIncludesCallerMessage(t *testing.T) {
	rec := &recordingTB{}
	Eventually(rec, func() bool { return false }, 20*time.Millisecond, "segment %d not done", 3)
	if !strings.Contains(rec.msg, "segment 3 not done") {
		t.Fatalf("message %q lacks the caller's message", rec.msg)
	}
}

func TestEventually_nonStringMessageIsPrinted(t *testing.T) {
	rec := &recordingTB{}
	Eventually(rec, func() bool { return false }, 20*time.Millisecond, 42)
	if !strings.Contains(rec.msg, "42") {
		t.Fatalf("message %q lacks the caller's value", rec.msg)
	}
}

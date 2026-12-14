package management

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

func TestTTLCache_HitWithinTTL(t *testing.T) {
	clock := testutil.NewFakeClock(time.Unix(1000, 0))
	c := newTTLCache[string, int](60*time.Second, clock)
	calls := 0
	load := func() (int, error) { calls++; return calls, nil }

	for i := 0; i < 2; i++ {
		v, err := c.get("k", load)
		if err != nil || v != 1 {
			t.Fatalf("get #%d = %d, %v; want 1, nil", i, v, err)
		}
	}
	clock.Advance(59 * time.Second)
	if v, _ := c.get("k", load); v != 1 || calls != 1 {
		t.Fatalf("at 59s: v=%d calls=%d; want 1, 1", v, calls)
	}
}

func TestTTLCache_ExpiresAfterTTL(t *testing.T) {
	clock := testutil.NewFakeClock(time.Unix(1000, 0))
	c := newTTLCache[string, int](60*time.Second, clock)
	calls := 0
	load := func() (int, error) { calls++; return calls, nil }

	_, _ = c.get("k", load)
	clock.Advance(60 * time.Second)
	if v, _ := c.get("k", load); v != 2 || calls != 2 {
		t.Fatalf("after 60s: v=%d calls=%d; want 2, 2", v, calls)
	}
}

func TestTTLCache_InvalidateAllForcesReload(t *testing.T) {
	c := newTTLCache[string, int](60*time.Second, testutil.NewFakeClock(time.Unix(1000, 0)))
	calls := 0
	load := func() (int, error) { calls++; return calls, nil }
	_, _ = c.get("k", load)
	c.invalidateAll()
	if v, _ := c.get("k", load); v != 2 {
		t.Fatalf("after invalidateAll: v=%d; want 2", v)
	}
}

func TestTTLCache_ErrorNotCached(t *testing.T) {
	c := newTTLCache[string, int](60*time.Second, testutil.NewFakeClock(time.Unix(1000, 0)))
	boom := errors.New("boom")
	if _, err := c.get("k", func() (int, error) { return 0, boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
	v, err := c.get("k", func() (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("after error: %d, %v; want 7, nil", v, err)
	}
}

func TestTTLCache_PutAndGetIfPresent(t *testing.T) {
	clock := testutil.NewFakeClock(time.Unix(1000, 0))
	c := newTTLCache[string, string](60*time.Second, clock)
	if _, ok := c.getIfPresent("k"); ok {
		t.Fatal("empty cache reported a hit")
	}
	c.put("k", "v")
	if v, ok := c.getIfPresent("k"); !ok || v != "v" {
		t.Fatalf("getIfPresent = %q, %v; want v, true", v, ok)
	}
	clock.Advance(60 * time.Second)
	if _, ok := c.getIfPresent("k"); ok {
		t.Fatal("expired entry reported a hit")
	}
}

func TestTTLCache_ZeroTTLNeverExpires(t *testing.T) {
	clock := testutil.NewFakeClock(time.Unix(1000, 0))
	c := newTTLCache[string, int](0, clock)
	calls := 0
	_, _ = c.get("k", func() (int, error) { calls++; return 1, nil })
	clock.Advance(1000 * time.Hour)
	_, _ = c.get("k", func() (int, error) { calls++; return 2, nil })
	if calls != 1 {
		t.Fatalf("calls = %d; want 1", calls)
	}
}

func TestTTLCache_ConcurrentColdGetsLoadOnce(t *testing.T) {
	c := newTTLCache[string, int](60*time.Second, testutil.NewFakeClock(time.Unix(1000, 0)))
	var calls atomic.Int32
	release := make(chan struct{})
	load := func() (int, error) {
		calls.Add(1)
		<-release
		return 5, nil
	}
	var wg sync.WaitGroup
	results := make([]int, 20)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _ = c.get("k", load)
		}()
	}
	// Let every goroutine reach get before the loader returns.
	for c.waiters("k") < 19 {
		time.Sleep(time.Millisecond)
	}
	close(release)
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("loader ran %d times; want 1", n)
	}
	for i, v := range results {
		if v != 5 {
			t.Fatalf("results[%d] = %d; want 5", i, v)
		}
	}
}

func TestTTLCache_NilClockUsesWallClock(t *testing.T) {
	c := newTTLCache[string, int](time.Hour, nil)
	v, err := c.get("k", func() (int, error) { return 3, nil })
	if err != nil || v != 3 {
		t.Fatalf("get = %d, %v", v, err)
	}
}

// waiters returns how many gets wait on the in-flight load of key.
func (c *ttlCache[K, V]) waiters(key K) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l, ok := c.inflight[key]; ok {
		return l.waiting
	}
	return 0
}

func TestTTLCache_PanickingLoaderCachesNothing(t *testing.T) {
	c := newTTLCache[string, int](60*time.Second, testutil.NewFakeClock(time.Unix(1000, 0)))
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("loader panic was swallowed")
			}
		}()
		_, _ = c.get("k", func() (int, error) { panic("boom") })
	}()
	v, err := c.get("k", func() (int, error) { return 9, nil })
	if err != nil || v != 9 {
		t.Fatalf("after panic: %d, %v; want 9, nil", v, err)
	}
}

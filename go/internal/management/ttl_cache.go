package management

import (
	"errors"
	"sync"
	"time"
)

var errLoaderPanicked = errors.New("cache loader panicked")

// Java: Guava CacheBuilder.newBuilder().expireAfterWrite(ttl).build(), limited to what
// ClusterFacade and EndpointSnitchInfoProxy use: get(key, loader), getIfPresent, put and
// invalidateAll. No maximum size, as in Java.

// ttlCache is an expire-after-write cache. A ttl of 0 never expires. Concurrent gets of a missing
// key run the loader once and share its result; errors are not cached.
type ttlCache[K comparable, V any] struct {
	ttl   time.Duration
	clock Clock

	mu       sync.Mutex
	entries  map[K]ttlEntry[V]
	inflight map[K]*ttlLoad[V]
}

type ttlEntry[V any] struct {
	value   V
	written time.Time
}

type ttlLoad[V any] struct {
	done    chan struct{}
	waiting int
	value   V
	err     error
}

// newTTLCache returns an empty cache. A nil clock is the wall clock.
func newTTLCache[K comparable, V any](ttl time.Duration, clock Clock) *ttlCache[K, V] {
	if clock == nil {
		clock = wallClock{}
	}
	return &ttlCache[K, V]{
		ttl:      ttl,
		clock:    clock,
		entries:  map[K]ttlEntry[V]{},
		inflight: map[K]*ttlLoad[V]{},
	}
}

// lookup returns the live entry of key. The caller holds mu.
func (c *ttlCache[K, V]) lookup(key K) (V, bool) {
	e, ok := c.entries[key]
	if !ok {
		var zero V
		return zero, false
	}
	if c.ttl > 0 && !c.clock.Now().Before(e.written.Add(c.ttl)) {
		delete(c.entries, key)
		var zero V
		return zero, false
	}
	return e.value, true
}

// getIfPresent returns the live value of key.
func (c *ttlCache[K, V]) getIfPresent(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lookup(key)
}

// put stores value under key, written now.
func (c *ttlCache[K, V]) put(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = ttlEntry[V]{value: value, written: c.clock.Now()}
}

// get returns the live value of key, or loads, stores and returns it.
func (c *ttlCache[K, V]) get(key K, load func() (V, error)) (V, error) {
	c.mu.Lock()
	if v, ok := c.lookup(key); ok {
		c.mu.Unlock()
		return v, nil
	}
	if l, ok := c.inflight[key]; ok {
		l.waiting++
		c.mu.Unlock()
		<-l.done
		return l.value, l.err
	}
	l := &ttlLoad[V]{done: make(chan struct{})}
	c.inflight[key] = l
	c.mu.Unlock()

	loaded := false
	defer func() {
		c.mu.Lock()
		if !loaded {
			// The loader panicked: waiters get an error, nothing is cached, the panic goes on.
			l.err = errLoaderPanicked
		}
		if l.err == nil {
			c.entries[key] = ttlEntry[V]{value: l.value, written: c.clock.Now()}
		}
		delete(c.inflight, key)
		c.mu.Unlock()
		close(l.done)
	}()
	l.value, l.err = load()
	loaded = true
	return l.value, l.err
}

// invalidateAll removes every entry. In-flight loads still store their result, as in Guava.
func (c *ttlCache[K, V]) invalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.entries)
}

// Clock tells the current time. testutil.FakeClock satisfies it in tests.
type Clock interface {
	Now() time.Time
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

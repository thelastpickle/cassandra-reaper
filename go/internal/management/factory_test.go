package management

import (
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

// recordingRegistry records counter values by name.
type recordingRegistry struct {
	metrics.Registry // no-op Timer and Histogram, which the factory doesn't use
	mu               sync.Mutex
	counters         map[string]*recordingCounter
}

type recordingCounter struct {
	mu sync.Mutex
	n  int
}

func (c *recordingCounter) Inc() { c.mu.Lock(); c.n++; c.mu.Unlock() }
func (c *recordingCounter) Dec() { c.mu.Lock(); c.n--; c.mu.Unlock() }
func (c *recordingCounter) value() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func newRecordingRegistry() *recordingRegistry {
	return &recordingRegistry{Registry: metrics.NewNoop(), counters: map[string]*recordingCounter{}}
}

func (r *recordingRegistry) Counter(name string) metrics.Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counters[name]
	if !ok {
		c = &recordingCounter{}
		r.counters[name] = c
	}
	return c
}

func (r *recordingRegistry) Gauge(string, func() float64) error { return nil }

func (r *recordingRegistry) value(name string) (int, bool) {
	r.mu.Lock()
	c, ok := r.counters[name]
	r.mu.Unlock()
	if !ok {
		return 0, false
	}
	return c.value(), true
}

const connectionsPrefix = "io.cassandrareaper.management.ICassandraManagementProxy.connections."

func TestHostConnectionCounters_newHost(t *testing.T) {
	c := NewHostConnectionCounters(newRecordingRegistry())
	if got := c.GetSuccessfulConnections("a"); got != 0 {
		t.Fatalf("unknown host = %d, want 0", got)
	}
	c.IncrementSuccessfulConnections("a")
	if got := c.GetSuccessfulConnections("a"); got != 1 {
		t.Fatalf("after one increment = %d, want 1", got)
	}
	c.DecrementSuccessfulConnections("b")
	if got := c.GetSuccessfulConnections("b"); got != -1 {
		t.Fatalf("after one decrement = %d, want -1", got)
	}
	c.DecrementSuccessfulConnections("a")
	if got := c.GetSuccessfulConnections("a"); got != 0 {
		t.Fatalf("after +1 -1 = %d, want 0", got)
	}
}

func TestHostConnectionCounters_caps(t *testing.T) {
	reg := newRecordingRegistry()
	c := NewHostConnectionCounters(reg)
	for range 25 {
		c.IncrementSuccessfulConnections("up")
	}
	if got := c.GetSuccessfulConnections("up"); got != 21 {
		t.Errorf("25 increments = %d, want 21", got)
	}
	if got, _ := reg.value(connectionsPrefix + "up"); got != 25 {
		t.Errorf("metric after 25 increments = %d, want 25", got)
	}
	for range 10 {
		c.DecrementSuccessfulConnections("down")
	}
	if got := c.GetSuccessfulConnections("down"); got != -6 {
		t.Errorf("10 decrements = %d, want -6", got)
	}
	if got, _ := reg.value(connectionsPrefix + "down"); got != -10 {
		t.Errorf("metric after 10 decrements = %d, want -10", got)
	}
}

func TestHostConnectionCounters_metricName(t *testing.T) {
	for _, tc := range []struct{ host, suffix string }{
		{"10.0.0.1", "10x0x0x1"},
		{"host-a.example", "hostaxexample"},
		{"::1", "1"},
	} {
		reg := newRecordingRegistry()
		c := NewHostConnectionCounters(reg)
		c.IncrementSuccessfulConnections(tc.host)
		if got, ok := reg.value(connectionsPrefix + tc.suffix); !ok || got != 1 {
			t.Errorf("%s: counter %q = %d (present %v), want 1", tc.host, connectionsPrefix+tc.suffix, got, ok)
		}
	}
}

func TestHostConnectionCounters_nilRegistry(t *testing.T) {
	c := NewHostConnectionCounters(nil)
	c.IncrementSuccessfulConnections("a")
	c.DecrementSuccessfulConnections("a")
	c.DecrementSuccessfulConnections("a")
	if got := c.GetSuccessfulConnections("a"); got != -1 {
		t.Fatalf("got %d, want -1", got)
	}
}

func TestHostConnectionCounters_concurrent(t *testing.T) {
	reg := newRecordingRegistry()
	c := NewHostConnectionCounters(reg)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for range 100 {
				c.IncrementSuccessfulConnections("h")
				c.DecrementSuccessfulConnections("h")
				_ = c.GetSuccessfulConnections("h")
			}
		})
	}
	wg.Wait()
	if got, _ := reg.value(connectionsPrefix + "h"); got != 0 {
		t.Errorf("metric = %d, want 0", got)
	}
	if got := c.GetSuccessfulConnections("h"); got < -6 || got > 21 {
		t.Errorf("counter %d outside [-6, 21]", got)
	}
}

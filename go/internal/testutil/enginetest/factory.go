package enginetest

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// FakeConnectionFactory is a management.ConnectionFactory that hands out one FakeProxy per host.
// Unlike the HTTP factory it does not shuffle: ConnectAny tries nodes in the given order, so tests
// are deterministic. It is safe for concurrent use.
type FakeConnectionFactory struct {
	// AccessibleDatacenters answers GetAccessibleDatacenters (sorted copy). Set it before use.
	AccessibleDatacenters []string

	counters *management.HostConnectionCounters

	mu      sync.Mutex
	proxies map[string]*FakeProxy
	failed  map[string]bool
	calls   []Call
}

var _ management.ConnectionFactory = (*FakeConnectionFactory)(nil)

// NewFakeConnectionFactory returns a factory that reaches every host, with real connection
// counters and no metric registry.
func NewFakeConnectionFactory() *FakeConnectionFactory {
	return &FakeConnectionFactory{
		counters: management.NewHostConnectionCounters(nil),
		proxies:  map[string]*FakeProxy{},
		failed:   map[string]bool{},
	}
}

// Proxy returns host's proxy, creating it on first use, so a test can configure it before the
// engine connects.
func (f *FakeConnectionFactory) Proxy(host string) *FakeProxy {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.proxyLocked(host)
}

func (f *FakeConnectionFactory) proxyLocked(host string) *FakeProxy {
	p, ok := f.proxies[host]
	if !ok {
		p = NewFakeProxy(host)
		f.proxies[host] = p
	}
	return p
}

// Fail makes hosts unreachable until Heal.
func (f *FakeConnectionFactory) Fail(hosts ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, h := range hosts {
		f.failed[h] = true
	}
}

// Heal makes hosts reachable again.
func (f *FakeConnectionFactory) Heal(hosts ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, h := range hosts {
		delete(f.failed, h)
	}
}

// Calls returns the recorded calls of method ("ConnectAny", whose one arg is the []core.Node).
func (f *FakeConnectionFactory) Calls(method string) []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return callsOf(f.calls, method)
}

// CallCount returns how many times method was called.
func (f *FakeConnectionFactory) CallCount(method string) int { return len(f.Calls(method)) }

// ConnectAny returns the proxy of the first node, in order, that is not failed. It counts
// successes and failures in the connection counters as the HTTP factory does, and errors like it
// when no node is given or none is reachable.
func (f *FakeConnectionFactory) ConnectAny(ctx context.Context, nodes []core.Node) (management.CassandraManagementProxy, error) {
	f.mu.Lock()
	f.calls = append(f.calls, Call{Method: "ConnectAny", Args: []any{slices.Clone(nodes)}})
	f.mu.Unlock()
	if len(nodes) == 0 {
		return nil, errors.New("no hosts provided to connectAny")
	}
	for _, n := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f.mu.Lock()
		failed := f.failed[n.Hostname]
		var p *FakeProxy
		if !failed {
			p = f.proxyLocked(n.Hostname)
		}
		f.mu.Unlock()
		if failed {
			f.counters.DecrementSuccessfulConnections(n.Hostname)
			continue
		}
		f.counters.IncrementSuccessfulConnections(n.Hostname)
		return p, nil
	}
	return nil, errors.New("no host could be reached through HTTP")
}

// GetAccessibleDatacenters returns a sorted copy of AccessibleDatacenters.
func (f *FakeConnectionFactory) GetAccessibleDatacenters() []string {
	out := slices.Clone(f.AccessibleDatacenters)
	slices.Sort(out)
	return out
}

// GetHostConnectionCounters returns the factory's counters.
func (f *FakeConnectionFactory) GetHostConnectionCounters() *management.HostConnectionCounters {
	return f.counters
}

package management

// Parity: ConnectionFactory is IManagementConnectionFactory and HostConnectionCounters is
// HostConnectionCounters. The HTTP implementation is httpproxy.Factory.
//
// Deviation: GetAccessibleDatacenters returns a sorted copy where Java returns its live HashSet;
// callers only test membership and iterate.

import (
	"context"
	"regexp"
	"strings"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

// hostConnectionCountersLogger is the Java logger name of the code ported from HostConnectionCounters.
const hostConnectionCountersLogger = "io.cassandrareaper.management.HostConnectionCounters"

// ConnectionFactory picks and builds Management API connections.
//
// Java: IManagementConnectionFactory
type ConnectionFactory interface {
	// ConnectAny connects to one of nodes, preferring the ones that connected before.
	ConnectAny(ctx context.Context, nodes []core.Node) (CassandraManagementProxy, error)
	// GetAccessibleDatacenters returns the datacenters of the nodes connected so far, sorted.
	GetAccessibleDatacenters() []string
	GetHostConnectionCounters() *HostConnectionCounters
}

// MetricsProxyProvider is implemented by proxies that can read their node's metrics. ClusterFacade
// type-asserts a connected proxy to it, as Java's MetricsProxy.create checks instanceof.
//
// Java: MetricsProxy.create(proxy, node)
type MetricsProxyProvider interface {
	MetricsProxy(node core.Node) MetricsProxy
}

const (
	maxSuccessfulConnections = 20 // incremented only while <= this: max 21
	minSuccessfulConnections = -5 // decremented only while >= this: min -6
	connectionsMetricPrefix  = "io.cassandrareaper.management.ICassandraManagementProxy.connections."
)

var nonAlnum = regexp.MustCompile(`[^A-Za-z0-9]`)

// HostConnectionCounters counts, per host, recent successful connections minus failed ones,
// bounded to [-6, 21].
type HostConnectionCounters struct {
	reg metrics.Registry

	mu                    sync.Mutex
	successfulConnections map[string]int
}

// NewHostConnectionCounters returns empty counters. A nil reg skips the per-host metric.
//
// Java: HostConnectionCounters constructor
func NewHostConnectionCounters(reg metrics.Registry) *HostConnectionCounters {
	return &HostConnectionCounters{reg: reg, successfulConnections: map[string]int{}}
}

// IncrementSuccessfulConnections records a successful connection to host.
//
// Java: HostConnectionCounters.incrementSuccessfulConnections
func (c *HostConnectionCounters) IncrementSuccessfulConnections(host string) {
	c.mu.Lock()
	successes, ok := c.successfulConnections[host]
	switch {
	case !ok:
		successes = 1
	case successes <= maxSuccessfulConnections:
		successes++
	}
	c.successfulConnections[host] = successes
	c.mu.Unlock()
	logging.For(hostConnectionCountersLogger).Debug("Host has successful connections", "host", host, "successfulConnections", successes)
	c.moveMetric(host, "increment", metrics.Counter.Inc)
}

// DecrementSuccessfulConnections records a failed connection to host.
//
// Java: HostConnectionCounters.decrementSuccessfulConnections
func (c *HostConnectionCounters) DecrementSuccessfulConnections(host string) {
	c.mu.Lock()
	successes, ok := c.successfulConnections[host]
	switch {
	case !ok:
		successes = -1
	case successes >= minSuccessfulConnections:
		successes--
	}
	c.successfulConnections[host] = successes
	c.mu.Unlock()
	logging.For(hostConnectionCountersLogger).Debug("Host has successful remote management connections", "host", host, "successfulConnections", successes)
	c.moveMetric(host, "decrement", metrics.Counter.Dec)
}

// GetSuccessfulConnections returns host's counter, 0 for an unknown host.
//
// Java: HostConnectionCounters.getSuccessfulConnections
func (c *HostConnectionCounters) GetSuccessfulConnections(host string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.successfulConnections[host]
}

// moveMetric moves the Dropwizard counter of host on every call, capped or not. A panic in the
// registry is logged, as Java catches RuntimeException.
func (c *HostConnectionCounters) moveMetric(host, verb string, move func(metrics.Counter)) {
	if c.reg == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			logging.For(hostConnectionCountersLogger).Warn("Could not "+verb+" successful remote management connections counter for host",
				"host", host, "error", r)
		}
	}()
	move(c.reg.Counter(ConnectionsMetricName(host)))
}

// ConnectionsMetricName is the Dropwizard name of host's connection counter: host with '.'→'x',
// then every non-alphanumeric character removed.
func ConnectionsMetricName(host string) string {
	return connectionsMetricPrefix + nonAlnum.ReplaceAllString(strings.ReplaceAll(host, ".", "x"), "")
}

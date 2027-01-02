package httpproxy

// Factory is HttpManagementConnectionFactory without its TLS store code (tlsstore, RGO-14).
//
// Deviations from Java:
//   - The proxy cache belongs to the factory; Java's is a static map. One factory per process
//     makes them the same.
//   - Each host's *http.Client has OkHttp's 10 s connect timeout, plus 10 s for the TLS handshake
//     and for the response headers. OkHttp's 10 s read and write timeouts are per-I/O idle
//     timeouts; net/http has no equivalent for reading a body, so a body that stalls after the
//     headers is not timed out. No HTTP proxy is used: OkHttp does not read HTTP_PROXY, so
//     neither does this client.
//   - The base URL joins host and port with net.JoinHostPort, so an IPv6 literal works; Java's
//     host + ":" + port does not.
//   - Java wraps the job-status poller executor in an InstrumentedScheduledExecutorService per
//     proxy, registering auto-numbered instrumented-scheduled-executor-service-N.* meters. Not
//     ported: no dashboard can query auto-numbered names.
//   - The job pollers stop when the factory's context ends; Java never stops them.
//   - A connection counts as successful once the node has given its datacenter (decision
//     2026-12-31). Java counts it before any request, as its getPid is a stub, and asks for the
//     datacenter only while the counter is positive: the counter of an unreachable node goes back
//     to 0 after each failure, and connectAny may return such a node as connected.
//   - A context done during ConnectAny returns ctx.Err() (Java's InterruptedException path,
//     which neither counts the node as failed nor connects).

import (
	"context"
	"crypto/tls"
	"errors"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

// httpManagementConnectionFactoryLogger is the Java logger name of the code ported from HttpManagementConnectionFactory.
const httpManagementConnectionFactoryLogger = "io.cassandrareaper.management.http.HttpManagementConnectionFactory"

const (
	openConnectionsGauge = "io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections"
	// jobStatusPollerThreads is ReaperApplication's JobStatusPoller pool size.
	jobStatusPollerThreads = 2
	// OkHttp's default connect, read and write timeouts.
	okHTTPTimeout = 10 * time.Second
	// rootPath is Java's hard-coded base path ("TODO - get this from the config").
	rootPath = ""
)

// Factory builds and caches one Proxy per host and picks a coordinator for a set of nodes.
type Factory struct {
	ctx          context.Context // the factory's lifetime: TLS watcher and job pollers
	cfg          config.HTTPManagement
	settings     tlsstore.Settings
	reg          metrics.Registry
	counters     *management.HostConnectionCounters
	watcher      *tlsstore.Watcher // nil when no store is configured
	pollerSem    chan struct{}
	pollInterval time.Duration

	// shuffle and connect are fields so tests can fix the order and fake the connection.
	shuffle func([]core.Node)
	connect func(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error)

	mu          sync.Mutex // guards connections; held while a proxy is built (computeIfAbsent)
	connections map[string]*Proxy

	dcMu                  sync.Mutex
	accessibleDatacenters map[string]struct{}
}

var _ management.ConnectionFactory = (*Factory)(nil)

// NewFactory returns a factory for cfg registering its metrics in reg (nil: none). ctx bounds
// the TLS store watcher and the job poller of every proxy the factory builds.
//
// Java: HttpManagementConnectionFactory constructor
func NewFactory(ctx context.Context, cfg config.HTTPManagement, reg metrics.Registry) *Factory {
	if reg == nil {
		reg = metrics.NewNoop() // Java: new MetricRegistry() when the context has none
	}
	f := &Factory{
		ctx: ctx,
		cfg: cfg,
		settings: tlsstore.Settings{
			Keystore:       cfg.Keystore,
			Truststore:     cfg.Truststore,
			TruststoresDir: cfg.TruststoresDir,
		},
		reg:                   reg,
		counters:              management.NewHostConnectionCounters(reg),
		pollerSem:             make(chan struct{}, jobStatusPollerThreads),
		pollInterval:          DefaultPollInterval,
		shuffle:               shuffleNodes,
		connections:           map[string]*Proxy{},
		accessibleDatacenters: map[string]struct{}{},
	}
	f.connect = func(_ context.Context, node core.Node) (management.CassandraManagementProxy, error) {
		p, err := f.connectImpl(node)
		if err != nil {
			return nil, err // not a typed nil in the interface
		}
		return p, nil
	}
	f.registerConnectionsGauge()

	watchTruststoreDir := false
	if cfg.TruststoresDir != "" {
		if fi, err := os.Stat(cfg.TruststoresDir); err == nil && fi.IsDir() {
			watchTruststoreDir = true
		}
	}
	if cfg.Keystore != "" || cfg.Truststore != "" || watchTruststoreDir {
		f.watcher = tlsstore.NewWatcher(f.settings, 0)
		f.watcher.OnChange(f.clearHTTPConnections)
		go f.watcher.Run(ctx)
	} else {
		logging.For(httpManagementConnectionFactoryLogger).Debug("Not setting up any SSL watchers")
	}
	return f
}

func shuffleNodes(nodes []core.Node) {
	rand.Shuffle(len(nodes), func(i, j int) { nodes[i], nodes[j] = nodes[j], nodes[i] })
}

// ConnectAny shuffles nodes and connects to the first one that answers: in a first pass only
// nodes whose counter is >= 0, then all of them.
//
// Java: HttpManagementConnectionFactory.connectAny
func (f *Factory) ConnectAny(ctx context.Context, nodes []core.Node) (management.CassandraManagementProxy, error) {
	if len(nodes) == 0 {
		return nil, errors.New("no hosts provided to connectAny")
	}
	nodeList := slices.Clone(nodes)
	f.shuffle(nodeList)
	for i := 0; i < 2; i++ {
		for _, node := range nodeList {
			// First loop, we try the most accessible nodes, then second loop we try all nodes
			if f.counters.GetSuccessfulConnections(node.Hostname) >= 0 || i == 1 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				logging.For(httpManagementConnectionFactoryLogger).Debug("Trying to connect to node", "host", node.Hostname,
					"successfulConnections", f.counters.GetSuccessfulConnections(node.Hostname), "i", i)
				proxy, err := f.tryConnect(ctx, node)
				if err == nil {
					return proxy, nil
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				f.counters.DecrementSuccessfulConnections(node.Hostname)
				logging.For(httpManagementConnectionFactoryLogger).Info("Unreachable host", "host", node.Hostname, "error", err)
			}
		}
	}
	return nil, errors.New("no host could be reached through HTTP")
}

// tryConnect connects to node, asks it for its datacenter, and only then counts the success and
// records the datacenter (see the deviations at the top of the file).
func (f *Factory) tryConnect(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error) {
	proxy, err := f.connect(ctx, node)
	if err != nil {
		return nil, err
	}
	host, err := proxy.GetUntranslatedHost(ctx)
	if err != nil {
		return nil, err
	}
	dc, err := proxy.GetDatacenter(ctx, host)
	if err != nil {
		return nil, err
	}
	f.counters.IncrementSuccessfulConnections(node.Hostname)
	f.dcMu.Lock()
	f.accessibleDatacenters[dc] = struct{}{} // "" as Java adds null
	f.dcMu.Unlock()
	return proxy, nil
}

// GetHostConnectionCounters returns the per-host connection counters.
//
// Java: HttpManagementConnectionFactory.getHostConnectionCounters
func (f *Factory) GetHostConnectionCounters() *management.HostConnectionCounters {
	return f.counters
}

// GetAccessibleDatacenters returns, sorted, the datacenters of the nodes ConnectAny connected to.
//
// Java: HttpManagementConnectionFactory.getAccessibleDatacenters
func (f *Factory) GetAccessibleDatacenters() []string {
	f.dcMu.Lock()
	defer f.dcMu.Unlock()
	return slices.Sorted(maps.Keys(f.accessibleDatacenters))
}

// Java: HttpManagementConnectionFactory.registerConnectionsGauge
func (f *Factory) registerConnectionsGauge() {
	err := f.reg.Gauge(openConnectionsGauge, func() float64 {
		f.mu.Lock()
		defer f.mu.Unlock()
		return float64(len(f.connections))
	})
	if err != nil {
		logging.For(httpManagementConnectionFactoryLogger).Warn("Cannot create openHttpManagementConnections metric gauge", "error", err)
	}
}

// connectImpl returns the cached proxy for node's host, building it on first use.
//
// Java: HttpManagementConnectionFactory.connectImpl
func (f *Factory) connectImpl(node core.Node) (*Proxy, error) {
	// dropped: Java's getPid is a TODO stub that always succeeds
	f.mu.Lock()
	defer f.mu.Unlock()
	if p, ok := f.connections[node.Hostname]; ok {
		return p, nil
	}
	p, err := f.newProxy(node)
	if err != nil {
		return nil, err
	}
	f.connections[node.Hostname] = p
	return p, nil
}

// newProxy is the computeIfAbsent function of Java's connectImpl.
func (f *Factory) newProxy(node core.Node) (*Proxy, error) {
	protocol := "http"
	tlsCfg, err := tlsstore.ClientTLSConfig(f.settings, node.ClusterName)
	if err != nil {
		logging.For(httpManagementConnectionFactoryLogger).Error("Failed to create SSLContext: "+err.Error(), "error", err)
		return nil, err
	}
	if f.settings.UseTLS() {
		logging.For(httpManagementConnectionFactoryLogger).Debug("Using TLS connection to " + node.Hostname)
		protocol = "https"
	}
	client := newHTTPClient(tlsCfg)

	baseURL := protocol + "://" + net.JoinHostPort(node.Hostname, strconv.Itoa(f.cfg.ManagementAPIPort)) + rootPath
	api, err := mgmtapi.NewClient(baseURL, client)
	if err != nil {
		return nil, err
	}

	metricsClient := newHTTPClient(nil)
	if f.cfg.MetricsTLSEnabled {
		logging.For(httpManagementConnectionFactoryLogger).Debug("Using metrics TLS connection to " + node.Hostname)
		metricsClient = client
	}
	metricsCfg := MetricsConfig{Port: f.cfg.MgmtAPIMetricsPort, TLSEnabled: f.cfg.MetricsTLSEnabled, Client: metricsClient}

	p := New(node.Hostname, api, NewMetricsProxy(node.Hostname, node, metricsCfg))
	p.metricsCfg = metricsCfg
	p.StartJobPoller(f.ctx, f.pollInterval, f.pollerSem)
	return p, nil
}

// newHTTPClient is an OkHttpClient with its default timeouts and the given TLS config (nil:
// none).
func newHTTPClient(tlsCfg *tls.Config) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: okHTTPTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       tlsCfg,
		TLSHandshakeTimeout:   okHTTPTimeout,
		ResponseHeaderTimeout: okHTTPTimeout,
		IdleConnTimeout:       5 * time.Minute, // OkHttp's connection pool keep-alive
	}}
}

// clearHTTPConnections drops every cached proxy so the next connect builds one with the stores
// loaded again. Proxies already handed out keep working, and their pollers keep running until
// the factory's context ends, as in Java.
//
// Java: HttpManagementConnectionFactory.clearHttpConnections
func (f *Factory) clearHTTPConnections() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.connections)
}

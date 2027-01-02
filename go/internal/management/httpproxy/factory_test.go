package httpproxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

const (
	gaugeName       = "io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections"
	tlsTestdataDir  = "../tlsstore/testdata"
	unreachableText = "no host could be reached through HTTP"
)

// ---- recording registry ----

type factoryRegistry struct {
	metrics.Registry // no-op Timer and Histogram, which the factory doesn't use
	mu               sync.Mutex
	counters         map[string]int
	gauges           map[string]func() float64
}

type factoryCounter struct {
	r    *factoryRegistry
	name string
}

func (c factoryCounter) Inc() { c.r.mu.Lock(); c.r.counters[c.name]++; c.r.mu.Unlock() }
func (c factoryCounter) Dec() { c.r.mu.Lock(); c.r.counters[c.name]--; c.r.mu.Unlock() }

func newFactoryRegistry() *factoryRegistry {
	return &factoryRegistry{Registry: metrics.NewNoop(), counters: map[string]int{}, gauges: map[string]func() float64{}}
}

func (r *factoryRegistry) Counter(name string) metrics.Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.counters[name]; !ok {
		r.counters[name] = 0
	}
	return factoryCounter{r, name}
}

func (r *factoryRegistry) Gauge(name string, f func() float64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.gauges[name]; ok {
		return errors.New("taken")
	}
	r.gauges[name] = f
	return nil
}

func (r *factoryRegistry) counter(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counters[name]
}

func (r *factoryRegistry) gauge(t *testing.T, name string) float64 {
	t.Helper()
	r.mu.Lock()
	f, ok := r.gauges[name]
	r.mu.Unlock()
	if !ok {
		t.Fatalf("gauge %q not registered", name)
	}
	return f()
}

// ---- ConnectAny with a substituted connect ----

// fakeConn is a connected proxy whose datacenter lookup can fail.
type fakeConn struct {
	management.CassandraManagementProxy
	host  string
	dc    string
	dcErr error
}

func (c *fakeConn) GetHost() string { return c.host }
func (c *fakeConn) GetUntranslatedHost(context.Context) (string, error) {
	return c.host, nil
}
func (c *fakeConn) GetDatacenter(_ context.Context, host string) (string, error) {
	if host != c.host {
		return "", errors.New("wrong host " + host)
	}
	return c.dc, c.dcErr
}

// inOrder is a shuffle that puts nodes in the order of hosts.
func inOrder(hosts ...string) func([]core.Node) {
	return func(nodes []core.Node) {
		slices.SortFunc(nodes, func(a, b core.Node) int {
			return slices.Index(hosts, a.Hostname) - slices.Index(hosts, b.Hostname)
		})
	}
}

func nodes(hosts ...string) []core.Node {
	ns := make([]core.Node, 0, len(hosts))
	for _, h := range hosts {
		ns = append(ns, core.Node{ClusterName: "test", Hostname: h})
	}
	return ns
}

func TestConnectAny(t *testing.T) {
	type host struct {
		name    string
		initial int  // counter value before the call
		down    bool // connect fails
		dcErr   bool // datacenter lookup fails
	}
	for _, tc := range []struct {
		name      string
		hosts     []host
		order     []string
		wantCalls []string
		wantHost  string // "" means an error
		wantErr   string
		wantCount map[string]int
		wantDCs   []string
	}{
		{
			name:      "all reachable: first in shuffle order wins",
			hosts:     []host{{name: "a"}, {name: "b"}, {name: "c"}},
			order:     []string{"b", "c", "a"},
			wantCalls: []string{"b"},
			wantHost:  "b",
			wantCount: map[string]int{"a": 0, "b": 1, "c": 0},
			wantDCs:   []string{"dc-b"},
		},
		{
			name:      "unreachable first",
			hosts:     []host{{name: "a", down: true}, {name: "b"}},
			order:     []string{"a", "b"},
			wantCalls: []string{"a", "b"},
			wantHost:  "b",
			wantCount: map[string]int{"a": -1, "b": 1},
			wantDCs:   []string{"dc-b"},
		},
		{
			// Review focus 1: A is skipped in the first pass and only tried in the second.
			name:      "counter state decides the pick",
			hosts:     []host{{name: "a", initial: -3}, {name: "b", down: true}, {name: "c", initial: 2, down: true}},
			order:     []string{"a", "b", "c"},
			wantCalls: []string{"b", "c", "a"},
			wantHost:  "a",
			wantCount: map[string]int{"a": -2, "b": -1, "c": 1},
			wantDCs:   []string{"dc-a"},
		},
		{
			name:      "all unreachable",
			hosts:     []host{{name: "a", down: true}, {name: "b", down: true}},
			order:     []string{"a", "b"},
			wantCalls: []string{"a", "b", "a", "b"},
			wantErr:   unreachableText,
			wantCount: map[string]int{"a": -2, "b": -2},
			wantDCs:   []string{},
		},
		{
			name:      "datacenter lookup failure counts as unreachable",
			hosts:     []host{{name: "a", dcErr: true}, {name: "b"}},
			order:     []string{"a", "b"},
			wantCalls: []string{"a", "b"},
			wantHost:  "b",
			wantCount: map[string]int{"a": -1, "b": 1},
			wantDCs:   []string{"dc-b"},
		},
		{
			// Java returns such a node without a request while its counter is negative.
			name:      "datacenter lookup of a node with failed connections",
			hosts:     []host{{name: "a", initial: -1, dcErr: true}},
			order:     []string{"a"},
			wantCalls: []string{"a"},
			wantErr:   unreachableText,
			wantCount: map[string]int{"a": -2},
			wantDCs:   []string{},
		},
		{
			name:      "datacenter lookup always fails",
			hosts:     []host{{name: "a", dcErr: true}},
			order:     []string{"a"},
			wantCalls: []string{"a", "a"},
			wantErr:   unreachableText,
			wantCount: map[string]int{"a": -2},
			wantDCs:   []string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := newFactoryRegistry()
			f := NewFactory(t.Context(), config.HTTPManagement{}, reg)
			f.shuffle = inOrder(tc.order...)
			byName := map[string]host{}
			var names []string
			for _, h := range tc.hosts {
				byName[h.name] = h
				names = append(names, h.name)
				for range h.initial {
					f.counters.IncrementSuccessfulConnections(h.name)
				}
				for range -h.initial {
					f.counters.DecrementSuccessfulConnections(h.name)
				}
			}
			before := map[string]int{}
			for _, n := range names {
				before[n] = reg.counter(management.ConnectionsMetricName(n))
			}
			var calls []string
			f.connect = func(_ context.Context, node core.Node) (management.CassandraManagementProxy, error) {
				calls = append(calls, node.Hostname)
				h := byName[node.Hostname]
				if h.down {
					return nil, errors.New("connection refused")
				}
				c := &fakeConn{host: h.name, dc: "dc-" + h.name}
				if h.dcErr {
					c.dcErr = errors.New("no endpoint states")
				}
				return c, nil
			}

			got, err := f.ConnectAny(t.Context(), nodes(names...))

			if !slices.Equal(calls, tc.wantCalls) {
				t.Errorf("calls = %v, want %v", calls, tc.wantCalls)
			}
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Errorf("err = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil || got.GetHost() != tc.wantHost {
				t.Errorf("got %v, %v; want host %s", got, err, tc.wantHost)
			}
			for n, want := range tc.wantCount {
				if c := f.GetHostConnectionCounters().GetSuccessfulConnections(n); c != want {
					t.Errorf("counter %s = %d, want %d", n, c, want)
				}
				// The Dropwizard counter moves once per attempt, capped or not.
				wantMoves := 0
				for _, c := range calls {
					switch h := byName[n]; {
					case c != n:
					case h.down, h.dcErr:
						wantMoves--
					default:
						wantMoves++
					}
				}
				if d := reg.counter(management.ConnectionsMetricName(n)) - before[n]; d != wantMoves {
					t.Errorf("metric %s moved %d, want %d", n, d, wantMoves)
				}
			}
			if dcs := f.GetAccessibleDatacenters(); !slices.Equal(dcs, tc.wantDCs) {
				t.Errorf("datacenters = %v, want %v", dcs, tc.wantDCs)
			}
		})
	}
}

// The shuffle is seeded in tests; the default is random.
func TestConnectAny_seededShuffle(t *testing.T) {
	order := func() []string {
		f := NewFactory(t.Context(), config.HTTPManagement{}, nil)
		rng := rand.New(rand.NewPCG(1, 2))
		f.shuffle = func(ns []core.Node) { rng.Shuffle(len(ns), func(i, j int) { ns[i], ns[j] = ns[j], ns[i] }) }
		var calls []string
		f.connect = func(_ context.Context, node core.Node) (management.CassandraManagementProxy, error) {
			calls = append(calls, node.Hostname)
			return nil, errors.New("down")
		}
		_, _ = f.ConnectAny(t.Context(), nodes("a", "b", "c", "d", "e"))
		return calls
	}
	first := order()
	if len(first) != 10 {
		t.Fatalf("calls = %v, want 10", first)
	}
	if !slices.Equal(first[:5], first[5:]) {
		t.Errorf("second pass order %v differs from the first %v", first[5:], first[:5])
	}
	if again := order(); !slices.Equal(first, again) {
		t.Errorf("same seed gave %v then %v", first, again)
	}
}

func TestConnectAny_emptyInput(t *testing.T) {
	f := NewFactory(t.Context(), config.HTTPManagement{}, nil)
	if _, err := f.ConnectAny(t.Context(), nil); err == nil || err.Error() != "no hosts provided to connectAny" {
		t.Errorf("err = %v", err)
	}
}

func TestConnectAny_cancelledContext(t *testing.T) {
	f := NewFactory(t.Context(), config.HTTPManagement{}, nil)
	called := false
	f.connect = func(context.Context, core.Node) (management.CassandraManagementProxy, error) {
		called = true
		return nil, errors.New("down")
	}
	c, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.ConnectAny(c, nodes("a")); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if called {
		t.Error("connect was called with a done context")
	}
	if n := f.GetHostConnectionCounters().GetSuccessfulConnections("a"); n != 0 {
		t.Errorf("counter = %d, want 0", n)
	}
}

// A context cancelled while a node is being tried stops the loop without counting a failure,
// as Java's InterruptedException branch.
func TestConnectAny_cancelledDuringConnect(t *testing.T) {
	f := NewFactory(t.Context(), config.HTTPManagement{}, nil)
	f.shuffle = inOrder("a", "b")
	c, cancel := context.WithCancel(t.Context())
	var calls []string
	f.connect = func(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error) {
		calls = append(calls, node.Hostname)
		cancel()
		return nil, ctx.Err()
	}
	if _, err := f.ConnectAny(c, nodes("a", "b")); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if !slices.Equal(calls, []string{"a"}) {
		t.Errorf("calls = %v, want [a]", calls)
	}
	if n := f.GetHostConnectionCounters().GetSuccessfulConnections("a"); n != 0 {
		t.Errorf("counter = %d, want 0", n)
	}
}

// ---- connectImpl against httptest servers ----

// nodeAPI answers GET /api/v0/metadata/endpoints with a local endpoint 127.0.0.1 in dc1 and
// records the client certificate CN of each request (TLS only).
type nodeAPI struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []string
}

func (a *nodeAPI) serve(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	cn := ""
	if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
		cn = r.TLS.PeerCertificates[0].Subject.CommonName
	}
	a.reqs = append(a.reqs, r.Method+" "+r.URL.Path+" "+cn)
	a.mu.Unlock()
	if r.URL.Path != "/api/v0/metadata/endpoints" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"entity": []map[string]string{
		{"ENDPOINT_IP": "127.0.0.1", "IS_LOCAL": "true", "DC": "dc1"},
	}})
}

func (a *nodeAPI) requests() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.reqs)
}

func (a *nodeAPI) port(t *testing.T) int {
	t.Helper()
	return a.srv.Listener.Addr().(*net.TCPAddr).Port
}

func newNodeAPI(t *testing.T) *nodeAPI {
	t.Helper()
	a := &nodeAPI{}
	a.srv = httptest.NewServer(http.HandlerFunc(a.serve))
	t.Cleanup(a.srv.Close)
	return a
}

// newMTLSNodeAPI requires a client certificate signed by the RGO-14 test CA and serves the
// testdata "server" certificate (127.0.0.1, signed by the same CA).
func newMTLSNodeAPI(t *testing.T) *nodeAPI {
	t.Helper()
	a := &nodeAPI{}
	a.srv = httptest.NewUnstartedServer(http.HandlerFunc(a.serve))
	caPEM, err := os.ReadFile(filepath.Join(tlsTestdataDir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("bad ca.pem")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(tlsTestdataDir, "server.pem"), filepath.Join(tlsTestdataDir, "server-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	a.srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, Certificates: []tls.Certificate{pair}}
	a.srv.Config.ErrorLog = loggingtest.ServerErrorLog()
	a.srv.StartTLS()
	t.Cleanup(a.srv.Close)
	return a
}

func copyTLSFixture(t *testing.T, name, to string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(tlsTestdataDir, name))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestConnectImpl_plainHTTP(t *testing.T) {
	api := newNodeAPI(t)
	reg := newFactoryRegistry()
	f := NewFactory(t.Context(), config.HTTPManagement{ManagementAPIPort: api.port(t), MgmtAPIMetricsPort: 9000}, reg)

	got, err := f.ConnectAny(t.Context(), nodes("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	p := got.(*Proxy)
	if p.GetHost() != "127.0.0.1" {
		t.Errorf("host = %q", p.GetHost())
	}
	if want := "http://127.0.0.1:" + strconv.Itoa(api.port(t)); p.client.GetConfig().Servers[0].URL != want {
		t.Errorf("base URL = %q, want %q", p.client.GetConfig().Servers[0].URL, want)
	}
	if reqs := api.requests(); len(reqs) == 0 || !strings.HasPrefix(reqs[0], "GET /api/v0/metadata/endpoints") {
		t.Errorf("requests = %v", reqs)
	}
	if dcs := f.GetAccessibleDatacenters(); !slices.Equal(dcs, []string{"dc1"}) {
		t.Errorf("datacenters = %v", dcs)
	}
	if g := reg.gauge(t, gaugeName); g != 1 {
		t.Errorf("gauge = %v, want 1", g)
	}
	if p.metricsCfg.Port != 9000 || p.metricsCfg.TLSEnabled || p.metricsCfg.Client == nil {
		t.Errorf("metrics config = %+v", p.metricsCfg)
	}
}

func TestConnectImpl_cacheByHostname(t *testing.T) {
	api := newNodeAPI(t)
	reg := newFactoryRegistry()
	f := NewFactory(t.Context(), config.HTTPManagement{ManagementAPIPort: api.port(t)}, reg)

	p1, err := f.connectImpl(core.Node{ClusterName: "c1", Hostname: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	// Same host name, other cluster: Java keys the cache by host name only.
	p2, err := f.connectImpl(core.Node{ClusterName: "c2", Hostname: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	if p1 != p2 {
		t.Error("same host name built two proxies")
	}
	p3, err := f.connectImpl(core.Node{ClusterName: "c1", Hostname: "localhost"})
	if err != nil {
		t.Fatal(err)
	}
	if p3 == p1 {
		t.Error("other host name reused the proxy")
	}
	if g := reg.gauge(t, gaugeName); g != 2 {
		t.Errorf("gauge = %v, want 2", g)
	}
}

func TestConnectImpl_https(t *testing.T) {
	api := newMTLSNodeAPI(t)
	cfg := config.HTTPManagement{
		ManagementAPIPort: api.port(t),
		Keystore:          filepath.Join(tlsTestdataDir, "keystore.jks"),
		Truststore:        filepath.Join(tlsTestdataDir, "truststore.jks"),
	}
	f := NewFactory(t.Context(), cfg, nil)

	got, err := f.ConnectAny(t.Context(), nodes("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	p := got.(*Proxy)
	if want := "https://127.0.0.1:" + strconv.Itoa(api.port(t)); p.client.GetConfig().Servers[0].URL != want {
		t.Errorf("base URL = %q, want %q", p.client.GetConfig().Servers[0].URL, want)
	}
	if reqs := api.requests(); len(reqs) == 0 || reqs[0] != "GET /api/v0/metadata/endpoints reaper-client" {
		t.Errorf("requests = %v, want the client certificate presented", reqs)
	}
	// Metrics TLS off: the metrics client carries no TLS config.
	if tr := p.metricsCfg.Client.Transport.(*http.Transport); tr.TLSClientConfig != nil {
		t.Error("metrics client has the Management API TLS config with metrics TLS off")
	}
}

func TestConnectImpl_metricsClient(t *testing.T) {
	cfg := config.HTTPManagement{
		ManagementAPIPort:  8080,
		MgmtAPIMetricsPort: 9100,
		MetricsTLSEnabled:  true,
		Keystore:           filepath.Join(tlsTestdataDir, "keystore.jks"),
		Truststore:         filepath.Join(tlsTestdataDir, "truststore.jks"),
	}
	f := NewFactory(t.Context(), cfg, nil)
	p, err := f.connectImpl(core.Node{ClusterName: "c", Hostname: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	if p.metricsCfg.Port != 9100 || !p.metricsCfg.TLSEnabled {
		t.Errorf("metrics config = %+v", p.metricsCfg)
	}
	if p.metricsCfg.Client != p.client.GetConfig().HTTPClient {
		t.Error("metrics TLS on: the metrics client is not the Management API client")
	}
	mp, ok := any(p).(management.MetricsProxyProvider)
	if !ok {
		t.Fatal("*Proxy is not a MetricsProxyProvider")
	}
	m := mp.MetricsProxy(core.Node{ClusterName: "c", Hostname: "127.0.0.1"}).(*MetricsProxy)
	if m.host != "127.0.0.1" || m.cfg != p.metricsCfg {
		t.Errorf("metrics proxy = %+v", m)
	}
	if !strings.HasPrefix(m.metricsURL("x"), "https://127.0.0.1:9100/") {
		t.Errorf("metrics URL = %q", m.metricsURL("x"))
	}
}

// A proxy built with New has a zero metrics config and still serves MetricsProxy.
func TestProxy_MetricsProxyFromNew(t *testing.T) {
	p := New("h", nil, nil)
	m := p.MetricsProxy(core.Node{Hostname: "h"}).(*MetricsProxy)
	if m.host != "h" || m.cfg != (MetricsConfig{}) {
		t.Errorf("metrics proxy = %+v", m)
	}
}

// The factory starts the job poller of each proxy it builds: a tracked repair gets its
// notifications without the test calling the tracker.
func TestConnectImpl_pollerStarted(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-1")
	port := api.srv.Listener.Addr().(*net.TCPAddr).Port
	f := NewFactory(t.Context(), config.HTTPManagement{ManagementAPIPort: port}, nil)
	f.pollInterval = 10 * time.Millisecond
	p, err := f.connectImpl(core.Node{ClusterName: "c", Hostname: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	trigger(t, p, core.RepairTypeSubrangeFull, rec, nil)
	api.job("repair-1", statusJob("repair-1", "START", "COMPLETE"))

	deadline := time.Now().Add(waitTimeout)
	for len(rec.calls()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("notifications = %v, want 2", rec.calls())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Review focus 3: a TLS change clears the cache; a proxy handed out earlier keeps working; the
// next connect loads the stores again.
func TestFactory_tlsChange(t *testing.T) {
	api := newMTLSNodeAPI(t)
	dir := t.TempDir()
	ks, ts := filepath.Join(dir, "keystore.jks"), filepath.Join(dir, "truststore.jks")
	copyTLSFixture(t, "keystore.jks", ks)
	copyTLSFixture(t, "truststore.jks", ts)
	reg := newFactoryRegistry()
	f := NewFactory(t.Context(), config.HTTPManagement{ManagementAPIPort: api.port(t), Keystore: ks, Truststore: ts}, reg)
	if f.watcher == nil {
		t.Fatal("no TLS watcher")
	}

	old, err := f.ConnectAny(t.Context(), nodes("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	if g := reg.gauge(t, gaugeName); g != 1 {
		t.Fatalf("gauge = %v, want 1", g)
	}

	// A truststore that does not trust the server's CA.
	copyTLSFixture(t, "other-truststore.jks", ts)
	if !f.watcher.Poll() {
		t.Fatal("watcher saw no change")
	}
	if g := reg.gauge(t, gaugeName); g != 0 {
		t.Errorf("gauge after change = %v, want 0", g)
	}
	if _, err := f.ConnectAny(t.Context(), nodes("127.0.0.1")); err == nil {
		t.Error("connect with the new, untrusting truststore succeeded: stores not reloaded")
	}
	if g := reg.gauge(t, gaugeName); g != 1 {
		t.Errorf("gauge after reconnect = %v, want 1", g)
	}
	if _, err := old.GetLocalEndpoint(t.Context()); err != nil {
		t.Errorf("proxy handed out before the change stopped working: %v", err)
	}

	copyTLSFixture(t, "truststore.jks", ts)
	f.watcher.Poll()
	got, err := f.ConnectAny(t.Context(), nodes("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	if got == old {
		t.Error("cached proxy survived the TLS change")
	}
}

// Review focus 4: per-cluster stores from the truststores dir; a cluster with no usable store
// fails alone.
func TestFactory_perClusterTLS(t *testing.T) {
	api := newMTLSNodeAPI(t)
	dir := t.TempDir()
	copyTLSFixture(t, "keystore.jks", filepath.Join(dir, "prod-keystore.jks"))
	copyTLSFixture(t, "truststore.jks", filepath.Join(dir, "prod-truststore.jks"))
	copyTLSFixture(t, "keystore.jks", filepath.Join(dir, "other-keystore.jks"))
	copyTLSFixture(t, "other-truststore.jks", filepath.Join(dir, "other-truststore.jks"))
	// The global stores are unusable, so success proves the per-cluster files were used.
	cfg := config.HTTPManagement{
		ManagementAPIPort: api.port(t),
		Keystore:          "/nonexistent/ks.jks",
		Truststore:        "/nonexistent/ts.jks",
		TruststoresDir:    dir,
	}
	f := NewFactory(t.Context(), cfg, nil)
	counters := f.GetHostConnectionCounters()

	if _, err := f.ConnectAny(t.Context(), []core.Node{{ClusterName: "prod", Hostname: "127.0.0.1"}}); err != nil {
		t.Errorf("prod: %v", err)
	}
	if _, err := f.ConnectAny(t.Context(), []core.Node{{ClusterName: "other", Hostname: "localhost"}}); err == nil {
		t.Error("other: connected though its truststore does not trust the server")
	}
	if _, err := f.connectImpl(core.Node{ClusterName: "staging", Hostname: "staging.invalid"}); err == nil ||
		!strings.Contains(err.Error(), "staging-truststore.jks") {
		t.Errorf("staging: err = %v, want the missing per-cluster truststore", err)
	}
	if _, err := f.ConnectAny(t.Context(), []core.Node{{ClusterName: "staging", Hostname: "staging.invalid"}}); err == nil {
		t.Error("staging: connected without stores")
	}
	for host, want := range map[string]int{"127.0.0.1": 1, "localhost": -2, "staging.invalid": -2} {
		if n := counters.GetSuccessfulConnections(host); n != want {
			t.Errorf("counter %s = %d, want %d", host, n, want)
		}
	}
}

// Review focus 5: concurrent connects build one proxy (and so one poller) per host.
func TestFactory_concurrentConnectAny(t *testing.T) {
	api := newNodeAPI(t)
	reg := newFactoryRegistry()
	f := NewFactory(t.Context(), config.HTTPManagement{ManagementAPIPort: api.port(t)}, reg)
	var mu sync.Mutex
	seen := map[string]map[management.CassandraManagementProxy]bool{}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			p, err := f.ConnectAny(t.Context(), nodes("127.0.0.1", "localhost"))
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			if seen[p.GetHost()] == nil {
				seen[p.GetHost()] = map[management.CassandraManagementProxy]bool{}
			}
			seen[p.GetHost()][p] = true
			mu.Unlock()
		})
	}
	wg.Wait()
	for host, ps := range seen {
		if len(ps) != 1 {
			t.Errorf("%s: %d proxies, want 1", host, len(ps))
		}
	}
	if g := reg.gauge(t, gaugeName); g < 1 || g > 2 {
		t.Errorf("gauge = %v, want 1 or 2", g)
	}
}

func TestFactory_metricNames(t *testing.T) {
	reg := newFactoryRegistry()
	f := NewFactory(t.Context(), config.HTTPManagement{}, reg)
	f.connect = func(_ context.Context, node core.Node) (management.CassandraManagementProxy, error) {
		return &fakeConn{host: node.Hostname, dc: "dc1"}, nil
	}
	if _, err := f.ConnectAny(t.Context(), nodes("10.0.0.1")); err != nil {
		t.Fatal(err)
	}
	reg.mu.Lock()
	var names []string
	for n := range reg.counters {
		names = append(names, n)
	}
	for n := range reg.gauges {
		names = append(names, n)
	}
	reg.mu.Unlock()
	slices.Sort(names)
	want := []string{
		"io.cassandrareaper.management.ICassandraManagementProxy.connections.10x0x0x1",
		gaugeName,
	}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("metric names = %v, want %v", names, want)
	}

	// A second factory on the same registry logs instead of failing (Java registers only
	// when absent).
	_ = NewFactory(t.Context(), config.HTTPManagement{}, reg)
}

var _ management.ConnectionFactory = (*Factory)(nil)

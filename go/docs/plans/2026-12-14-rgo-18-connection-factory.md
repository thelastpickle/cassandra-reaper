# RGO-18 Connection Factory and Host Connection Counters Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Pick and build Management API connections the way Java's
`HttpManagementConnectionFactory` does: the same coordinator choice for the same counter state,
one cached proxy per host with the right scheme, TLS and timeouts, rebuilt when the stores change,
with the Java metric names.

**Architecture:**
- `internal/management/factory.go`: `ConnectionFactory` (Java `IManagementConnectionFactory`),
  `HostConnectionCounters`, `MetricsProxyProvider`.
- `internal/metrics/registry.go`: the small `Registry` interface the factory registers through
  (RGO-41's facade will implement it), plus `NewNoop()`.
- `internal/management/httpproxy/factory.go`: `Factory`, `NewFactory`, `ConnectAny`,
  `connectImpl`, the cache, TLS-change handling, poller start.

**Tech Stack:** Go 1.26 stdlib; `internal/management/tlsstore` (RGO-14), `httpproxy` (RGO-15–17),
`internal/config`.

**Spec:** `go/docs/tickets/RGO-18-connection-factory.md`; README porting rules 2 and 3. Also read
its "Note from RGO-16" and "Note from RGO-17" sections.

Java sources:
- `src/server/src/main/java/io/cassandrareaper/management/http/HttpManagementConnectionFactory.java`
  (all; the TLS parts are already ported in `tlsstore`)
- `src/server/src/main/java/io/cassandrareaper/management/HostConnectionCounters.java`
- `src/server/src/main/java/io/cassandrareaper/management/IManagementConnectionFactory.java`
- `src/server/src/main/java/io/cassandrareaper/management/MetricsProxy.java` (`create(proxy, node)`)
- `ReaperApplication.java` ~line 451 (`JobStatusPoller`, 2 threads)

Java tests: none exist for the factory or the counters. The ticket's tests are the spec.

Existing Go code (verify names in the merged code before starting; they come from RGO-14–17):
`tlsstore.Settings{Keystore, Truststore, TruststoresDir}` with `UseTLS()`,
`tlsstore.ClientTLSConfig(s, clusterName) (*tls.Config, error)` (nil, nil when not TLS),
`tlsstore.NewWatcher(s, interval)`, `(*Watcher).OnChange(func())`, `Run(ctx)`, `Poll()`;
`config.HTTPManagement{Enabled, ManagementAPIPort, MgmtAPIMetricsPort, Keystore, Truststore,
TruststoresDir, MetricsTLSEnabled}`; `mgmtapi.NewClient(baseURL, hc) (*APIClient, error)` (nil
`hc` is an error); `httpproxy.New(host, client, metrics)`, `(*Proxy).StartJobPoller(ctx,
interval, sem)`, `httpproxy.DefaultPollInterval` (RGO-16); `httpproxy.NewMetricsProxy(host, node,
MetricsConfig{Port, TLSEnabled, Client})`, `management.MetricsProxy` (RGO-17);
`core.Node{ClusterName, Hostname}`.

## Global Constraints

- **Branch.** `rgo-18-connection-factory`, already created from `go-rewrite`, with this plan
  committed. Commit per task: `go/management: ... (RGO-18)` (or `go/metrics:` for Task 1), each
  ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** `// Java: HttpManagementConnectionFactory.<method>` / `// Java:
  HostConnectionCounters.<method>` above each port.
- **Logging.** Java's texts and levels: Info `Unreachable host` (`"host"`, `"error"`), Debug
  `Trying to connect to node` (`"host"`, `"successfulConnections"`, `"i"`), Debug `Using TLS
  connection to`, Debug `Using metrics TLS connection to`, Warn `Could not increment successful
  remote management connections counter for host`.
- No new dependencies.

## Decisions (builder's calls)

1. **Interfaces** (`internal/management/factory.go`):

   ```go
   // Java: IManagementConnectionFactory
   type ConnectionFactory interface {
       ConnectAny(ctx context.Context, nodes []core.Node) (CassandraManagementProxy, error)
       GetAccessibleDatacenters() []string // a sorted copy of Java's Set
       GetHostConnectionCounters() *HostConnectionCounters
   }
   // Java: MetricsProxy.create(proxy, node) (its instanceof dispatch). ClusterFacade (RGO-19)
   // type-asserts a connected proxy to this, as Java checks instanceof.
   type MetricsProxyProvider interface {
       MetricsProxy(node core.Node) MetricsProxy
   }
   func NewHostConnectionCounters(reg metrics.Registry) *HostConnectionCounters
   func (c *HostConnectionCounters) IncrementSuccessfulConnections(host string)
   func (c *HostConnectionCounters) DecrementSuccessfulConnections(host string)
   func (c *HostConnectionCounters) GetSuccessfulConnections(host string) int
   ```

   Counters port exactly: a new host starts at 1 (increment) or -1 (decrement); an existing one
   increments only while `<= 20` (max 21) and decrements only while `>= -5` (min -6). The
   Dropwizard counter `io.cassandrareaper.management.ICassandraManagementProxy.connections.<h>`,
   `h` = host with `.`→`x` then every `[^A-Za-z0-9]` removed, is `Inc`/`Dec`'d on **every** call,
   capped or not. A nil registry skips it (Java's `null != metricRegistry`).
2. **Registry stub** (`internal/metrics/registry.go`):

   ```go
   type Counter interface{ Inc(); Dec() }
   type Registry interface {
       Counter(name string) Counter                 // get-or-create, Dropwizard dotted name
       Gauge(name string, f func() float64) error   // error if the name is taken
   }
   func NewNoop() Registry
   ```

   Add a "Note from RGO-18" to `go/docs/tickets/RGO-41-prometheus-metrics.md`: the facade must
   satisfy this interface (its `Counter` gains `Dec`), and the factory's two names must appear in
   the inventory.
3. **`Factory`** (`httpproxy/factory.go`):

   ```go
   func NewFactory(ctx context.Context, cfg config.HTTPManagement, reg metrics.Registry) *Factory
   var _ management.ConnectionFactory = (*Factory)(nil)
   func (f *Factory) clearHTTPConnections() // Java clearHttpConnections
   ```

   `ctx` is the factory's lifetime: the TLS watcher's `Run`, and every proxy's `StartJobPoller`
   (with `DefaultPollInterval` and one shared `make(chan struct{}, 2)`, Java's `JobStatusPoller`
   pool). When any of `Keystore`, `Truststore`, `TruststoresDir` is set, `NewFactory` builds a
   `tlsstore.NewWatcher(settings, 0)` (it applies Java's "dir only if it is a directory" rule
   itself), registers `OnChange(f.clearHTTPConnections)` and runs it in a goroutine; otherwise
   Debug `Not setting up any SSL watchers`. The gauge
   `io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections`
   reports the cache size; a registration error logs Warn `Cannot create
   openHttpManagementConnections metric gauge` (Java registers only when absent; with one factory
   per process a taken name is the only failure).
   - **Cache.** `map[string]*Proxy` keyed by `node.Hostname` only, as Java (one per process, not
     static: Java's static map only matters with several factories). Built under the lock
     (`computeIfAbsent`). `clearHTTPConnections` drops entries only: proxies already handed out
     keep working and their pollers keep running until `ctx` ends, as in Java, because a running
     `SegmentRunner` still waits on their notifications.
4. **`connectImpl(ctx, node) (*Proxy, error)`.** Java's `getPid` is a stub returning 200: omit it
   (comment `// dropped: Java's getPid is a TODO stub that always succeeds`). Then, for a new
   host:
   - `tlsCfg, err := tlsstore.ClientTLSConfig(settings, node.ClusterName)`; an error is returned
     (Java's `RuntimeException`, caught by `connectAny`). `protocol` is `https` when
     `settings.UseTLS()`.
   - One `*http.Client` per host with OkHttp's defaults: `net.Dialer{Timeout: 10s}`,
     `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 10s`, `TLSClientConfig: tlsCfg`, no
     overall `Timeout`. OkHttp's 10 s read/write timeouts are per-I/O idle timeouts with no
     `net/http` equivalent for the body; note it as a deviation.
   - Base URL `protocol + "://" + net.JoinHostPort(node.Hostname, strconv.Itoa(ManagementAPIPort))`
     (Java concatenates `host:port`, which breaks on an IPv6 literal; deviation).
   - Metrics: `MetricsConfig{Port: MgmtAPIMetricsPort, TLSEnabled: MetricsTLSEnabled, Client: c}`
     where `c` is the same client when `MetricsTLSEnabled`, else a plain client with the same
     timeouts (Java: `metricsClientBuilder = clientBuilder` only when metrics TLS is on). The proxy
     gets `NewMetricsProxy(node.Hostname, node, metricsCfg)` as its `MetricsSource`, and keeps
     `metricsCfg` so `(*Proxy).MetricsProxy(node core.Node) management.MetricsProxy` (add it,
     satisfying `MetricsProxyProvider`) returns `NewMetricsProxy(p.GetHost(), node, cfg)`.
     A `Proxy` built with `New` (tests) has a zero config; `MetricsProxy` still works against
     `http.DefaultClient`.
   - `StartJobPoller(f.ctx, DefaultPollInterval, f.pollerSem)`.
   - Java wraps the shared executor in an `InstrumentedScheduledExecutorService` per proxy, which
     registers `instrumented-scheduled-executor-service-N.*` meters. Not ported: auto-numbered
     names no dashboard can query. Say so in the header and in the RGO-41 note.
5. **`ConnectAny`** is Java's algorithm line for line: copy the slice; `f.shuffle(nodes)` (field,
   default `rand.Shuffle`; tests set a deterministic one); `for i := 0; i < 2; i++`, for each node
   try it when `GetSuccessfulConnections(host) >= 0 || i == 1`; on success increment, and **if the
   count is now > 0** add `GetDatacenter(ctx, GetUntranslatedHost(ctx))` to the set (an error from
   either counts as a connection failure, as Java's `ReaperException`/`UnknownHostException`
   catch; `""` from `GetDatacenter` is added as Java adds `null`). On failure decrement, Info
   `Unreachable host`, continue. Empty `nodes` → error `no hosts provided to connectAny` (Java
   `checkArgument`). Nothing reachable → error `no host could be reached through HTTP`. A done
   `ctx` returns `ctx.Err()` before trying the next node (Java's `InterruptedException` path).
   `connect` is a field (`func(ctx, core.Node) (management.CassandraManagementProxy, error)`,
   default `f.connectImpl` adapted) so tests substitute it.
6. **Accessible datacenters** are a mutex-guarded set; `GetAccessibleDatacenters` returns a sorted
   copy (Java returns the live `HashSet`; callers only test membership and iterate).

## Review Focus

1. **Counter state decides the pick:** with nodes A (-3), B (0), C (2) and a fixed shuffle, the
   first pass skips A; if B and C fail, A is tried only in the second pass; the counters and the
   `connections.*` counter values after the call match Java's arithmetic. (Task 3.)
2. **Caps:** 25 increments → 21; 10 decrements from new → -6; the Dropwizard counter still moves
   25 / 10 times. (Task 2.)
3. **TLS change while proxies are in use:** after `clearHTTPConnections` (or a watcher change), a
   proxy handed out earlier still answers and still delivers job notifications; the next
   `ConnectAny` builds a new proxy with a freshly loaded TLS config; the gauge drops to 0 then
   rises. (Task 3.)
4. **Per-cluster TLS:** two nodes of different clusters with a truststores dir get each their
   cluster's stores (use RGO-14's test fixtures/generators); a missing per-cluster store fails
   that connection only and decrements its host. (Task 3.)
5. **Concurrent `ConnectAny`** on the same hosts from 20 goroutines under `-race`: one cached
   proxy per host, one poller per proxy (count `GetJobStatus`-free starts via a test hook or the
   cache size). (Task 3.)

## File Structure

```
go/internal/metrics/registry.go, registry_test.go           create
go/internal/management/factory.go, factory_test.go          create: interfaces, HostConnectionCounters
go/internal/management/httpproxy/factory.go, factory_test.go create
go/internal/management/httpproxy/proxy.go                    modify: metricsCfg field, MetricsProxy(node)
go/docs/tickets/RGO-41-prometheus-metrics.md                 modify: "Note from RGO-18"
go/docs/tickets/RGO-19-cluster-facade.md                     modify: "Note from RGO-18"
go/docs/tickets/RGO-20-test-harness.md                       modify: "Note from RGO-18"
```

---

### Task 1: Registry stub

- [ ] **Step 1: Write the failing test** `TestNoopRegistry` (counter `Inc`/`Dec` and `Gauge` do
  not panic; `Gauge` returns nil).
- [ ] **Step 2: Run it.** `cd go && go test ./internal/metrics/` → build failure.
- [ ] **Step 3: Implement** decision 2. Add the RGO-41 note.
- [ ] **Step 4: Run it.** PASS.
- [ ] **Step 5: Commit.** `go/metrics: add the registry interface the connection factory uses (RGO-18)`.

### Task 2: `HostConnectionCounters` and the factory interfaces

**Interfaces:** Consumes Task 1. Produces decision 1.

- [ ] **Step 1: Write the failing tests** with a recording fake registry: new host +1/-1, caps
  (Review Focus 2), metric name for `10.0.0.1` → `…connections.10x0x0x1`, for `host-a.example`
  → `…connections.hostaxexample`, for `::1` → `…connections.1`; nil registry; concurrent
  increments/decrements under `-race`.
- [ ] **Step 2: Run them.** Build failure.
- [ ] **Step 3: Implement** `management/factory.go`.
- [ ] **Step 4: Run them.** PASS.
- [ ] **Step 5: Commit.** `go/management: add the connection factory interface and host connection counters (RGO-18)`.

### Task 3: HTTP connection factory

**Interfaces:** Consumes Tasks 1–2, RGO-14–17. Produces decision 3–6's `Factory`, `NewFactory`,
`(*Proxy).MetricsProxy`.

- [ ] **Step 1: Write the failing tests** (`httpproxy/factory_test.go`):
  - `TestConnectAny_*` table tests with a substituted `connect` and fixed shuffle: all reachable
    (first in shuffle order wins, counter 1, its DC added); unreachable-first (Review Focus 1);
    all unreachable (new nodes A, B in that shuffle order: calls A, B, A, B; counters end at
    -2 each; error `no host could be reached through HTTP`); empty input; datacenter lookup failure counts as unreachable;
    cancelled ctx.
  - `TestConnectImpl_*` against `httptest.Server`s: plain http base URL and port from config;
    cache reuse by hostname; https with RGO-14 fixtures (server requires the client cert);
    metrics client choice per `MetricsTLSEnabled`; poller started (a tracked repair on a
    returned proxy gets its notifications without the test calling the tracker).
  - `TestFactory_tlsChange`: rewrite the store files, `Poll()` the watcher (expose it to package
    tests), check the cache is cleared and the next connect loads the new stores (Review Focus 3).
  - `TestFactory_metricNames`: the gauge and counters are registered under the exact names.
  - Review Focus 4–5.
- [ ] **Step 2: Run them.** Build failure.
- [ ] **Step 3: Implement** `httpproxy/factory.go` and the `Proxy` additions.
- [ ] **Step 4: Run them.** `cd go && go test -race -count=3 ./internal/management/... -v`. PASS.
- [ ] **Step 5:** Notes: RGO-19 (`ClusterFacade` takes a `management.ConnectionFactory`;
  `collectPercentRepairedMetrics` asserts the proxy to `MetricsProxyProvider`); RGO-20 (the fake
  factory implements `ConnectionFactory`; fake proxies implement `MetricsProxyProvider` when a
  test needs metrics).
- [ ] **Step 6: Commit.** `go/management: port the HTTP connection factory (RGO-18)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Every scope bullet maps to a test.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decision 4's timeouts, IPv6 URL,
  dropped instrumented executor, decision 6 and anything new), judgment calls, notes for
  RGO-19/20/41. Do not merge or push.

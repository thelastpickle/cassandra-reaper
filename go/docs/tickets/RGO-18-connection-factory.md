# RGO-18: Connection factory and host connection counters

**Estimate:** 1.5d · **Depends on:** RGO-14, RGO-16, RGO-17 · **Spec:** Architecture → Management API client, TLS

## Scope
`internal/management/httpproxy/factory.go`, porting the non-TLS parts of
`management/http/HttpManagementConnectionFactory.java` and `management/HostConnectionCounters.java`.
Mirror `IManagementConnectionFactory` as a Go interface so the test harness (RGO-20) can swap it.

- `connectAny(nodes)`: shuffle the nodes. Loop twice: the first pass tries only nodes with
  `successfulConnections >= 0`, the second tries all. On success, increment the counter and, if
  it is above 0, add the node's DC to `accessibleDatacenters`. On failure, decrement and log
  `Unreachable host`. If nothing connects: error `no host could be reached through HTTP`.
  Keep this algorithm exactly. It decides which coordinator gets picked.
- `connectImpl(node)`: build or reuse an `HttpCassandraManagementProxy` per host. Copy the
  caching key, the Management API port (`REAPER_HTTP_MANAGEMENT_PORT`), the scheme (https when
  a keystore or truststore is configured), base path, timeouts, and per-cluster TLS lookup (RGO-14).
  Rebuild cached clients when the TLS store changes (`tlsstore.OnChange`).
- Owns the shared job-status poller (RGO-16) and its interval. Copy the Java value.
- `getAccessibleDatacenters()`.
- `HostConnectionCounters`: per-host successful-connection counters, plus the Dropwizard counter
  `io.cassandrareaper.management.ICassandraManagementProxy.connections.<host with '.'→'x', non-alnum removed>`.
  Register it through the metrics package (RGO-41). Until RGO-41 lands, use a stub registry interface.
- Gauge `io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections`.

## Tests
- Table tests for `connectAny` with a fake `connectImpl`: the shuffle is seeded, and the
  unreachable-first and all-unreachable cases behave as expected.
- The TLS-change test sees clients rebuilt.

## Acceptance criteria
- Connection selection matches Java for the same counter state.
- Metric names are registered as listed.

## Note from RGO-16

- `httpproxy.New` starts nothing. Right after creating each proxy, call
  `proxy.StartJobPoller(ctx, httpproxy.DefaultPollInterval, sem)` (5 s, Java's
  `DEFAULT_POLL_INTERVAL_IN_MILLISECONDS`): first pass after 10 s, then 5 s after each pass ends.
- `sem` is one `make(chan struct{}, 2)` shared by every proxy the factory creates: Java's
  `JobStatusPoller` pool (`ReaperApplication`, 2 threads).
- `ctx` is cancelled on factory shutdown; that stops every poller. Java never stops them.

## Note from RGO-17

- Build one `httpproxy.MetricsConfig` from config: `Port` = `MgmtAPIMetricsPort`
  (`REAPER_MGMT_API_METRICS_PORT`, default 9000), `TLSEnabled` = `MetricsTLSEnabled`
  (`REAPER_MGMT_API_METRICS_TLS`), `Client` = an `*http.Client` carrying the Management API TLS
  config (Java's `metricsClientBuilder`). `Client` nil means `http.DefaultClient`.
- For each proxy, pass `httpproxy.NewMetricsProxy(host, node, cfg)` as `httpproxy.New`'s
  `MetricsSource`, as Java's proxy constructor calls `HttpMetricsProxy.create(this, node)`.
  `host` is the proxy's `GetHost()`. The same value is a `management.MetricsProxy`; keep it
  reachable per host for RGO-19.

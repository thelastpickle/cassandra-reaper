# RGO-17 HTTP Metrics Proxy Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Go `HttpMetricsProxy`: fetch `/metrics` from a node's Management API metrics port and
parse it with Java's exact regex semantics, serving pending compactions (engine) and percent
repaired (Heart).

**Architecture:**
- `internal/management/proxy.go`: `GenericMetric` grows to Java's full field set; new
  `MetricsProxy` interface (embeds the existing `MetricsSource`).
- `internal/management/httpproxy/metrics.go`: `MetricsProxy` struct, `NewMetricsProxy`, the
  collect methods, `parsePrometheusMetrics`, `parseMetric`, `convertToUpperCamelCase`.

**Tech Stack:** Go 1.26 stdlib (`regexp`, `net/http`). Java 17 and the built jar to produce golden
parse results; Docker for a real `/metrics` capture.

**Spec:** `go/docs/tickets/RGO-17-metrics-proxy.md`; README porting rule 2.

Java sources:
- `src/server/src/main/java/io/cassandrareaper/management/http/HttpMetricsProxy.java` (all of it)
- `src/server/src/main/java/io/cassandrareaper/management/MetricsProxy.java` (interface; the
  `updateGenericMetricAttribute`/`convertToGenericMetrics` helpers serve dropped JMX/tpstats/
  dropped/latency endpoints and are not ported)
- `src/server/src/main/java/io/cassandrareaper/core/GenericMetric.java`
- Callers: `HttpCassandraManagementProxy.getPendingCompactions` (`collectTpPendingTasks`, already
  ported in RGO-15 against `management.MetricsSource`), `ClusterFacade.collectPercentRepairedMetrics`
  → `MetricsService.grabAndStorePercentRepairedMetrics` (reads `MetricScope`, `Value`).

Java tests: `src/server/src/test/java/io/cassandrareaper/management/http/HttpMetricsProxyTest.java`
(all 15 `@Test`s); `src/server/src/test/java/io/cassandrareaper/management/MetricsProxyTest.java`
(3 `@Test`s, all on dropped helpers → `t.Skip("dropped: ...")`). The 6.8 MB sample
`src/server/src/test/resources/metric-samples/prom-metrics.txt` is read in place from the Go test
(`filepath.Join("..", "..", "..", "..", "src", "server", "src", "test", "resources", "metric-samples", "prom-metrics.txt")`
from the package directory); do not copy it.

Existing Go code: `management.GenericMetric{MetricName, MetricScope, Value}` and
`management.MetricsSource{CollectTpPendingTasks(ctx) ([]GenericMetric, error)}` (RGO-15);
`httpproxy.Proxy.GetPendingCompactions` reads `MetricName == "PendingTasks"` and
`MetricScope == "CompactionExecutor"`; `core.Node{ClusterName, Hostname}`;
`config` fields `MgmtAPIMetricsPort` (default 9000) and `MetricsTLSEnabled`
(`REAPER_MGMT_API_METRICS_TLS`); `testdata/record.sh`/`RECORDING.md` (RGO-15/16).

## Global Constraints

- **Branch.** `rgo-17-metrics-proxy`, already created from `go-rewrite`, with this plan committed.
  Commit per task: `go/management: ... (RGO-17)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** `// Java: HttpMetricsProxy.<method>` above each port. `metrics.go`'s header lists
  the dropped methods (`collectTpStats`, `collectDroppedMessages`, `collectLatencyMetrics`: their
  only callers serve the dropped `/node/{tpstats,dropped,clientRequestLatencies}` endpoints;
  `collectGenericMetrics`: returns an empty list in Java's HTTP proxy and only feeds dropped
  generic-metric storage; note it for RGO-34 in case Heart needs it).
- **No `prometheus/common/expfmt`**, no new dependencies.
- **Logging.** `slog.Default()`, Debug `Collecting metrics from` with `"url"`, as Java.

## Decisions (builder's calls)

1. **Regexes, not a hand-written parser.** The ticket asks for a hand-written parser that matches
   Java's regex behavior; Go's `regexp` (leftmost-first, lazy quantifiers supported) reproduces
   Java's `find()` loop exactly once the character classes are translated, which is less code
   to get wrong. Translate: Java `\s` = `[ \t\n\x0B\f\r]` (Go's `\s` lacks `\x0B`); Java `.`
   (no DOTALL) = `[^\n\r\x{85}\x{2028}\x{2029}]` (Go's `.` excludes only `\n`); `\w` and `\d`
   are ASCII in both. So:

   ```go
   // Java: (\w+)(\{.*\})?\s(\d+\.\d+)
   var metricLinePattern = regexp.MustCompile(`(\w+)(\{[^\n\r\x{85}\x{2028}\x{2029}]*\})?[ \t\n\x0B\f\r](\d+\.\d+)`)
   // Java: (\w+)="(.*?)"
   var labelPattern = regexp.MustCompile(`(\w+)="([^\n\r\x{85}\x{2028}\x{2029}]*?)"`)
   ```

   `FindAllStringSubmatch(text, -1)` is Java's `while (matcher.find())`. Labels go into a map,
   last occurrence wins (`HashMap.put`). The value is `strconv.ParseFloat(g3, 64)`.
   `getMetricParsePattern` is compiled per prefix (cache the four in a package map); matching is
   unanchored `FindStringSubmatch` (Java `find()`), so `PERCENT_REPAIRED` matches any name that
   contains it.
2. **Types.**

   ```go
   // management: Java core.GenericMetric.
   type GenericMetric struct {
       ClusterName, Host, MetricDomain, MetricType, MetricScope, MetricName, MetricAttribute string
       Value float64
       Ts    time.Time
   }
   type MetricsProxy interface {
       MetricsSource // CollectTpPendingTasks
       CollectPercentRepairedMetrics(ctx context.Context, keyspaceName string) ([]GenericMetric, error)
   }

   // httpproxy
   type MetricsConfig struct {
       Port       int          // REAPER_MGMT_API_METRICS_PORT
       TLSEnabled bool         // REAPER_MGMT_API_METRICS_TLS: https, else http
       Client     *http.Client // nil = http.DefaultClient; RGO-18 passes one with the Management API TLS config
   }
   func NewMetricsProxy(host string, node core.Node, cfg MetricsConfig) *MetricsProxy
   var _ management.MetricsProxy = (*MetricsProxy)(nil)
   ```

   `host` is the proxy's `GetHost()`; `node` gives `ClusterName`/`Hostname` for each metric, as
   Java's `node.getClusterName()`/`getHostname()`. `MetricDomain` is
   `"org.apache.cassandra.metrics"`, `MetricAttribute` `"Count"`, `Ts` from a `now func() time.Time`
   field (default `time.Now`, settable in package tests). `MetricScope` is the scope label's value,
   `""` when absent (Java `null`).
3. **Keep the four prefixes internally.** The parser keeps all four prefix constants plus
   `TPSTATS_PENDING_METRIC_NAME`, `getMetricType`, `getMetricScope`, `getMetricNameFromMatcher`,
   so `testParsePrometheusMetrics` (thread-pool prefix, 2370/148) and the dropped-message parse
   test port unchanged. Only the public collect methods are dropped. An unknown prefix is an
   error (Java `IllegalArgumentException`).
4. **`convertToUpperCamelCase`** ports Java's `split("_")` (drops trailing empty strings, keeps
   leading and middle ones). An empty part makes Java's `substring(0, 1)` throw; Go returns an
   error, which `parseMetric`/`parsePrometheusMetrics` propagate and the collect method returns.
   Signature `convertToUpperCamelCase(s string) (string, error)`; `""` → `"", nil`. Upper/lower
   case with `strings.ToUpper`/`ToLower` on the first byte and the rest.
5. **HTTP.** `GET <scheme>://<net.JoinHostPort(host, port)>/metrics?name=<prefix>` with
   `url.Values` encoding. Non-2xx → `fmt.Errorf("Unexpected code %d", status)`-style error that
   names the status and URL (Java's `"Unexpected code " + response`); transport errors returned
   wrapped. `CollectTpPendingTasks` wraps any failure as `Error collecting metrics: %w` (Java
   `ReaperException`) and keeps `MetricType == "ThreadPools"` only. `CollectPercentRepairedMetrics`
   returns the error unwrapped (Java's `IOException`). Body read whole, no size cap (as Java).

## Golden data (Task 1)

- **Real capture.** Extend `testdata/record.sh` (same image/digest): after the existing schema,
  insert a few rows into `reaper_test.t_stcs`, `nodetool flush reaper_test`, then
  `nodetool repair reaper_test` (incremental by default on 4.1) so `percent_repaired` is non-zero,
  publish port 9000 too, and record
  `metrics_pending_tasks.txt` (`GET :9000/metrics?name=org_apache_cassandra_metrics_thread_pools_pending_tasks`)
  and `metrics_percent_repaired.txt` (`?name=org_apache_cassandra_metrics_table_percent_repaired`).
  Re-running re-records every file: the RGO-15/16 files may change only in values that vary per
  run (host ids, tokens, ids, times); update tests that read changed values. Update `RECORDING.md`.
- **Java's parse of it.** `testdata/java/CaptureMetricsParse.java` (single-file program, same
  style and README as RGO-16's `CaptureRepairRequests.java`, run with the built jar on the
  classpath): build an `HttpCassandraManagementProxy` with the constructor that takes an
  `OkHttpClient.Builder` (a plain `new OkHttpClient.Builder()`), and `HttpMetricsProxy.create(proxy,
  node)` with a `Node` of hostname `127.0.0.1`, cluster `test`; call `parsePrometheusMetrics` on
  each recorded file with its prefix (`Optional.of("reaper_test")` for percent repaired) and on
  `prom-metrics.txt` with each of the four prefixes; write
  `metrics_java_parse_<file>_<prefix-short>.json` as an array of
  `{metricType, metricScope, metricName, metricAttribute, value}` in result order.
- If the metrics port doesn't answer within the 5-minute readiness budget, or the jar won't run,
  report `blocked`; do not hand-write fixtures.

## Review Focus

1. **Label edge cases:** trailing comma before `}` (`pool_name="TPC",}`), a label value with
   spaces, `{` or `=`, a duplicated label (last wins), an escaped quote `\"` inside a value (Java's
   lazy `.*?` stops at the first `"`; Go must too). (Task 2.)
2. **Values Java skips:** `NaN`, `+Inf`, `1e+06`, `0` (no dot) produce no metric or a truncated
   one exactly as Java's `\d+\.\d+` does (`1.0E7` → `1.0`). (Task 2.)
3. **CRLF and `\x0B` input:** a body with `\r\n` line ends parses the same as `\n`; a `\x0B`
   separator matches (Java `\s`). (Task 2.)
4. **IPv6 host** builds `http://[::1]:9000/metrics?name=…`. (Task 2.)
5. **Server errors:** 500 and connection refused make both collect methods return errors (no
   panic), and `Proxy.GetPendingCompactions` (RGO-15) wraps it. (Task 2.)

## File Structure

```
go/internal/management/proxy.go                  modify: GenericMetric fields, MetricsProxy
go/internal/management/httpproxy/
  metrics.go, metrics_test.go                    create
  proxy.go, proxy_test.go                        modify only if the GenericMetric change needs it
  testdata/record.sh, RECORDING.md               modify
  testdata/metrics_*.txt                         recorded
  testdata/java/CaptureMetricsParse.java, README.md (append), metrics_java_parse_*.json   create
go/docs/tickets/RGO-18-connection-factory.md     modify: "Note from RGO-17"
go/docs/tickets/RGO-19-cluster-facade.md         modify: "Note from RGO-17"
```

---

### Task 1: Recordings and Java golden parses

- [ ] **Step 1:** Extend and run `record.sh`; update `RECORDING.md`.
- [ ] **Step 2:** Write and run `CaptureMetricsParse.java`; commit its outputs.
- [ ] **Step 3:** `cd go && go test ./internal/management/...` still passes.
- [ ] **Step 4: Commit.** `go/management: record /metrics and Java's parse of it (RGO-17)`.

### Task 2: Metrics proxy

**Interfaces:** Consumes Task 1's files. Produces decision 2's types; RGO-15's `Proxy` still
compiles against `MetricsSource`.

- [ ] **Step 1: Write the failing tests** (`metrics_test.go`):
  - Every `HttpMetricsProxyTest` `@Test` as `TestHttpMetricsProxy_<javaName>`, same inputs and
    assertions (`testParsePrometheusMetrics`: 2370 metrics, 148 `ThreadPools`/`PendingTasks`). The
    scheme tests use an `httptest.Server` (http) and `httptest.NewTLSServer` (https, its client
    as `cfg.Client`) and check the request path/query, via the kept collect methods instead of
    `collectTpStats`/`collectDroppedMessages`/`collectLatencyMetrics`; `testCollectTpStats` itself
    → `t.Skip("dropped: collectTpStats serves the dropped /node/tpstats endpoint")`.
  - `MetricsProxyTest`'s three cases → `TestMetricsProxy_<javaName>` with `t.Skip("dropped: ...")`.
  - `TestParsePrometheusMetrics_javaGolden`: every `metrics_java_parse_*.json` equals Go's parse of
    the same input and prefix (order, type, scope, name, attribute, value).
  - `TestMetricsProxy_realFixture`: `CollectTpPendingTasks` against `metrics_pending_tasks.txt`
    returns the single `CompactionExecutor` metric; `CollectPercentRepairedMetrics(ctx,
    "reaper_test")` returns `t_stcs` and `t_twcs` with the recorded values, and nothing for
    another keyspace. Then `Proxy.GetPendingCompactions` through a real `MetricsProxy` returns the
    recorded value.
  - `TestConvertToUpperCamelCase_emptyPart` (`"a__b"`, `"_a"` → error; `"a_"` → `"A"`).
  - Review Focus 1–5, one test each.
- [ ] **Step 2: Run them.** `cd go && go test -race ./internal/management/... -v` → build failure.
- [ ] **Step 3: Implement** `metrics.go` and the `management` type changes per decisions 1–5.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5:** Notes: `RGO-18` ("Note from RGO-17": build one `MetricsConfig` from
  `MgmtAPIMetricsPort`, `MetricsTLSEnabled` and an `http.Client` with the Management API TLS
  config, and pass `NewMetricsProxy(host, node, cfg)` as each `Proxy`'s `MetricsSource`, as
  Java's proxy constructor does); `RGO-19` (`collectPercentRepairedMetrics(node, keyspace)` gets a
  `management.MetricsProxy` from the factory for the connected host and that `node`).
- [ ] **Step 6: Commit.** `go/management: port the HTTP metrics proxy (RGO-17)`.

### Task 3: Final check

- [ ] **Step 1: Map the ticket.** Every scope bullet and every Java test maps to a Go test or a
  skip with its reason.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 1, 4 and anything new),
  judgment calls, notes for RGO-18/19/34. Do not merge or push.

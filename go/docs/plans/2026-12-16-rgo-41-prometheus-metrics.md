# RGO-41 Prometheus metrics with Java-compatible names Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A real `metrics.Registry` (Dropwizard semantics) and a Prometheus collector that
exports it the way Java's `DropwizardExports` + `PrometheusMetricsConfiguration` +
`PrometheusMetricsFilter` do, served on the admin port at `/prometheusMetrics`, proven against
a Java-generated golden; plus Go runtime collectors and the metrics inventory doc.

**Architecture:** `metrics.NewDropwizardRegistry()` stores counters, gauges, timers and
histograms by dotted name and an ignore set. `metrics.NewExporter(reg)` is a
`prometheus.Collector` that, at scrape time, maps names (mapper configs, else sanitise),
converts types like simpleclient_dropwizard 0.16.0 and skips ignored names. `metrics.Handler`
serves a `prometheus.Registry` holding the exporter plus Go and process collectors.
`api.Options.Metrics` registers it on the admin mux.

**Tech Stack:** Go 1.26; `github.com/prometheus/client_golang` (allowed list; new in `go.mod`)
and its `prometheus/common/expfmt` for the golden comparison; Java 17 + the shaded jar for
the fixture.

**Spec:** `go/docs/tickets/RGO-41-prometheus-metrics.md` (all "Note from" sections: RGO-18,
23, concurrency caps, 25, 30, 31, 32, 34, and RGO-35's if present); README "Open decisions"
(Java bugs fixed, concurrency caps).

Java sources: `metrics/PrometheusMetricsConfiguration.java` (10 mapper configs),
`metrics/PrometheusMetricsFilter.java`, `ReaperApplication.run` (exporter wiring),
simpleclient_dropwizard 0.16.0 behavior (in the shaded jar: `DropwizardExports`,
`CustomMappingSampleBuilder`, `GraphiteNamePattern`), Dropwizard metrics
`ExponentiallyDecayingReservoir`/`WeightedSnapshot`.

Merged Go code to read first: `internal/metrics/registry.go` (the interface; every method
documented), `internal/metrics/names.go`, `internal/testutil/enginetest/metrics.go` (test
double with the same semantics; reuse its tests' cases as a checklist), `internal/api/server.go`
(`Options`, `HandleAdmin`), every `Note from` in the ticket for the names.

## What Java does (checked while planning; the golden is the authority)

- Captured idle output of a Java server (`testdata/javaprom/java-idle.txt`, committed with this
  plan): `Content-Type: text/plain; version=0.0.4; charset=utf-8`; a Dropwizard `Counter` →
  `gauge` with the bare name; a `Meter` → `counter` named `<name>_total`; a `Timer` → `summary`
  with quantiles 0.5, 0.75, 0.95, 0.98, 0.99, 0.999 **in seconds** plus `<name>_count`; a
  `Histogram` → `summary`, same quantiles, no unit conversion; a `Gauge` → `gauge`.
- Names: a mapper config whose glob matches (`*` = one dot-free segment, whole name) gives the
  config's name and labels (`${n}` = n-th `*`); then simpleclient sanitises: every character not
  in `[a-zA-Z0-9:_]` → `_`. Unmapped names are only sanitised.
- `PrometheusMetricsFilter.matches` excludes exactly the names in the ignore set.
- A gauge whose `getValue` throws makes the whole scrape fail in Java (exception out of
  `collect`). RGO-31's schedule gauges can do that after a schedule disappears. **Fixed Java bug
  (decision 2026-12-16):** Go skips a NaN sample of a gauge and logs at Debug; list it in the
  inventory as intentionally changed.
- HELP text: `Generated from Dropwizard metric import (metric=<dotted name>, type=<java class>)`.
  Go writes the same with Go-side type names (`com.codahale.metrics.Counter`,
  `...Timer`, `...Histogram`, `...Gauge`); the golden comparison ignores HELP.

## Global Constraints

- **Branch.** `rgo-41-prometheus-metrics`, created from `go-rewrite`, with this plan and
  `internal/metrics/testdata/javaprom/java-idle.txt` committed. Commits
  `go/<area>: ... (RGO-41)`, each ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Golden comparison is semantic: parse both texts with `expfmt.TextParser`; compare family
  names, types, sample label sets and values (exact for gauges/counters, 1e-9 relative for
  summaries). Byte equality is not required (client_golang formats differently from
  simpleclient 0.x; scrapers parse both). Say so in the test comment.
- One new dependency (`client_golang`, latest release). No other.
- `// Java: <Class>.<member>` markers where a Java member is mirrored; a
  `// Java member | Go member | Notes` table at the top of `dropwizard.go` and `exporter.go`.

## Decisions (builder's calls)

1. **`DropwizardRegistry`** (`internal/metrics/dropwizard.go`), implements `Registry`:
   ```go
   func NewDropwizardRegistry() *DropwizardRegistry
   // Registry methods, plus for tests and the exporter:
   func (r *DropwizardRegistry) Meter(name string) Meter        // only if a Java meter must exist; else omit (YAGNI)
   type DwTimer interface{ Timer; Update(d time.Duration) }      // concrete timer exposes Update for tests
   ```
   Semantics as Java and as the enginetest double: `Counter`, `Timer`, `Histogram`
   get-or-create; asking for a name already held by another kind panics? No — Java throws
   `IllegalArgumentException`; Go returns a no-op instance and logs at Error (the engine never
   does this; record it). `Gauge` errors on a taken name. `Remove` no-op on unknown. `Names`
   sorted. All methods safe for concurrent use (one `sync.RWMutex`).
2. **Reservoir.** Timers and histograms keep the most recent 1028 values (Dropwizard's
   `ExponentiallyDecayingReservoir` default size) and compute quantiles with
   `WeightedSnapshot.getValue` using equal weights (cumulative weights `i/n`, binary search, as
   in Java). Deviation: no exponential decay / recency weighting; identical to Java when every
   value was recorded within the same rescale window, which the golden uses. Timer values are
   nanoseconds; count is the total number of updates (not capped).
3. **Name mapping** (`internal/metrics/mapping.go`): `type mapperConfig struct{ glob, name string; labels map[string]string }`,
   the 10 configs from `PrometheusMetricsConfiguration` in the same order (first match wins),
   `func mapName(dotted string) (name string, labelNames, labelValues []string)` with label names
   sorted, and `func sanitize(name string) string`. Port `GraphiteNamePattern`'s glob (`*` →
   `([^.]*)`, anchored, other characters literal).
4. **Exporter** (`internal/metrics/exporter.go`): `func NewExporter(r *DropwizardRegistry, logger *slog.Logger) prometheus.Collector`
   — unchecked collector (`Describe` sends nothing); `Collect` snapshots under the read lock,
   then builds const metrics: counter → `MustNewConstMetric(GaugeValue)`; gauge → gauge (NaN →
   skip + Debug); timer → `MustNewConstSummary` with the six quantiles in seconds and `_count`
   (sum 0: simpleclient writes no `_sum` for Dropwizard summaries; check the golden and match
   whether `_sum` appears — if Java has none, emit the summary as an untyped/gauge family set by
   hand so no `_sum` sample appears; pick whichever makes the golden comparison pass and
   comment it); histogram → same without the unit conversion. Several dotted names mapping to
   one family (the per-run gauges) become one family with several label sets.
5. **Handler** (`internal/metrics/handler.go`): `func Handler(r *DropwizardRegistry, logger *slog.Logger) http.Handler`
   builds a `prometheus.NewRegistry()` with the exporter, `collectors.NewGoCollector()` and
   `collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})`, served by
   `promhttp.HandlerFor(reg, promhttp.HandlerOpts{})`. `api.Options` gains
   `Metrics http.Handler`; `api.New` registers `GET /prometheusMetrics` on the admin mux when
   it is non-nil.
6. **Wiring** (ticket item 5): every engine registration already goes through
   `metrics.Registry` (RGO-18, 23, 25, 31, 34 notes). This ticket replaces nothing in the engine;
   it checks with `grep -rn NewNoop go/internal go/cmd` that only tests and the not-yet-written
   `main` use the no-op, and leaves the real registry to RGO-43 (forward note). If a Java
   registration has no Go counterpart and is not listed as removed in a note, add it or list it.
7. **Inventory** `go/docs/metrics.md`: every family in `java-idle.txt` plus the repair-time
   names from the notes, grouped: kept (same name/type/labels), removed (reason: JVM, Jetty,
   logback, Apache HttpClient pool, executors under the concurrency-caps decision, Heart pool
   gauges, RepairManager leader-election timers/counters, SnapshotService, JMX), changed (NaN
   skip, `unfulfilledRepairSchedule` one-year fix, schedule gauges removed after deletion),
   new (Go runtime and process families). Also add `go/docs/release-notes.md` (create if
   missing) with a "Metrics" section: `jvm_*` gone, Go runtime metrics added, link to
   `metrics.md`.

## Review Focus

1. **Two runs on the same cluster and keyspace**: `segmentsDone.<c>.<k>.<unit1>` and
   `.<unit2>` export as one family with two label sets, `repairid` differing. Golden case.
2. **Ignored metric**: an ignored per-cluster `RepairRunner.repairProgress.<c>.<unit>` is
   absent; after `Unignore` it appears (sanitised name, no labels). Test.
3. **Gauge returning NaN** (deleted schedule): the scrape still succeeds and the other samples
   are there. Test.
4. **Names with characters outside `[a-zA-Z0-9:_]`** (hyphens, dots inside a cluster name
   already cleaned, `abort.<host-with-dashes>`): sanitised exactly as Java (golden includes
   `io.cassandrareaper.service.SegmentRunner.abort.127-0-0-1`).
5. **Concurrent registration and scraping** (`-race`): gauges registered and removed while
   `Collect` runs. Test with `-race -count=10`.

---

### Task 1: Java golden

**Files:** create `go/internal/metrics/testdata/javaprom/PromGoldenFixture.java`,
`README.md`, `golden.txt`.

- [ ] **Step 1:** Write the fixture (package `io.cassandrareaper.metrics`; no Mockito). It builds
  a `MetricRegistry`, registers, with fixed values: RepairRunner gauges `segmentsDone`,
  `segmentsTotal`, `millisSinceLastRepair`, `repairProgress` for two units on one cluster and
  keyspace (`<c>.<k>.<unit>` forms) and the per-cluster `<c>.<unit>` forms of the same four,
  two of which it ignores through `PrometheusMetricsFilter.ignoreMetric`; RepairScheduleService
  `millisSinceLastRepairForSchedule` and `unfulfilledRepairSchedule` for one schedule;
  SegmentRunner counters `postpone.<h>.<c>.<k>`, `abort.127-0-0-1`, `takeLead.failed`, timers
  `runRepair.<h>.<c>.<k>` and `repairing.<h>.<c>.<k>` each updated with 3 fixed durations
  (`update(…, MILLISECONDS)`), `takeLead`, and histogram `openFiles` with 3 values;
  `RepairManager.repairDone.DONE` counter incremented twice; the connection-factory counter
  `io.cassandrareaper.management.ICassandraManagementProxy.connections.127x0x0x1` and gauge
  `...HttpManagementConnectionFactory.openHttpManagementConnections`; `Heart.updatingNodeMetrics`
  timer. Exports with `new DropwizardExports(registry, new PrometheusMetricsFilter(),
  PrometheusMetricsConfiguration.getCustomSampleMethodBuilder())` into a fresh
  `CollectorRegistry`, writes `TextFormat.write004` to `golden.txt`. README: compile/run
  commands (as `internal/storage/testdata/sqlitecompat/README.md`) and the case list.
- [ ] **Step 2:** Run it; check `golden.txt` parses (`go run` a 10-line expfmt check, or eyeball
  `# TYPE` lines).
- [ ] **Step 3: Commit** `go/metrics: add the Java Prometheus golden (RGO-41)`.

### Task 2: Registry and mapping

**Files:** create `go/internal/metrics/dropwizard.go`, `mapping.go`, tests; `go.mod`/`go.sum`.

- [ ] **Step 1: Failing tests**: each of the 10 mapper configs (name + labels, including
  `runid` = `repairid` on `millisSinceLastRepair`), a 2-segment name not matching any config,
  sanitisation table; registry semantics mirrored from `enginetest/metrics_test.go`; quantiles
  of 1, 3 and 2000 values against hand-computed WeightedSnapshot results.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 1–3.
- [ ] **Step 4: Run** `go test -race ./internal/metrics/` — PASS.
- [ ] **Step 5: Commit** `go/metrics: add the Dropwizard-style registry and Java name mapping (RGO-41)`.

### Task 3: Exporter, handler, admin route

**Files:** create `go/internal/metrics/exporter.go`, `handler.go`, tests; modify
`go/internal/api/server.go` (+ test).

- [ ] **Step 1: Failing tests**: the golden (same registrations in Go, Timer `Update` with the
  same durations; compare with expfmt after dropping families present only on one side that are
  Go/process runtime ones); Review Focus 1–5; `GET /prometheusMetrics` on the admin handler
  → 200, `Content-Type` starting with `text/plain; version=0.0.4`, contains `go_goroutines`;
  absent when `Options.Metrics` is nil (404).
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 4, 5.
- [ ] **Step 4: Run** `go test -race -count=10 ./internal/metrics/ && go test -race ./internal/api/` — PASS.
- [ ] **Step 5: Commit** `go/metrics: export the registry to Prometheus like DropwizardExports (RGO-41)`.

### Task 4: Inventory, release notes, verify, forward notes

- [ ] **Step 1:** Write `go/docs/metrics.md` and `go/docs/release-notes.md` (Decision 7).
  Commit `go/docs: add the metrics inventory and release notes (RGO-41)`.
- [ ] **Step 2:** `make lint test build` in `go/` passes.
- [ ] **Step 3:** Self-review against the ticket's acceptance criteria, every "Note from"
  section, and this plan.
- [ ] **Step 4: Forward notes** ("Note from RGO-41"), commit
  `go/docs: forward notes from RGO-41 (RGO-41)`: RGO-43 — build one
  `metrics.NewDropwizardRegistry()`, pass it as `AppContext.Metrics` and to the connection
  factory, and `metrics.Handler(reg, logger)` as `api.Options.Metrics`; RGO-45 — the contract
  suite compares `/prometheusMetrics` semantically (expfmt), ignoring HELP, JVM/Jetty/process
  families, and the changed names listed in `metrics.md`.

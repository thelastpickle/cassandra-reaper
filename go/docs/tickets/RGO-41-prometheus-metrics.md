# RGO-41: Prometheus metrics with Java-compatible names

**Estimate:** 2d · **Depends on:** RGO-35, RGO-30, RGO-31 · **Spec:** Architecture → Metrics

## Why
Dashboards and alerts (k8ssandra ships Grafana dashboards) query the names Java exports today
through Dropwizard and `simpleclient_dropwizard` with a custom sample builder. Repair metric names
and labels must stay identical.

## Scope
Package `internal/metrics`.
1. **Registry facade with Dropwizard semantics.** The engine registers metrics by dotted
   Dropwizard name (`io.cassandrareaper.service.RepairRunner.segmentsDone.<cluster>.<ks>.<runId>`),
   as in Java. The facade provides `Gauge(name, func() float64)`, `Counter(name)`,
   `Timer(name)`, `Histogram(name)`, `Remove(name)`, `Names()` (used by
   `SchedulingManager.cleanupMetricsRegistry`), and `Ignore(name)` / `Unignore(name)`
   (`PrometheusMetricsFilter`).
2. **Prometheus exposition** on the admin port at `/prometheusMetrics`, via a custom
   `prometheus.Collector` that converts the facade's metrics the way `DropwizardExports` does with
   `PrometheusMetricsConfiguration.getCustomSampleMethodBuilder()`:
   - Mapper configs from `metrics/PrometheusMetricsConfiguration.java`. Copy every one:
     `RepairRunner.segmentsDone|segmentsTotal|millisSinceLastRepair|repairProgress.*.*.*`
     → labels `cluster`, `keyspace`, `repairid` (plus legacy `runid` on `millisSinceLastRepair`);
     `RepairScheduleService.millisSinceLastRepairForSchedule|unfulfilledRepairSchedule.*.*.*`
     → `cluster`, `keyspace`, `scheduleid`;
     `SegmentRunner.repairing|postpone|runRepair.*.*.*` → copy their labels. Read the whole
     file; the list above may be incomplete.
   - Unmapped names: sanitise as the simpleclient does (non-`[a-zA-Z0-9:_]` → `_`).
   - Type conversion as `DropwizardExports` does it: gauge → gauge; counter → gauge (simpleclient
     0.x) or counter (check the version in the pom); timer → summary in **seconds** with quantiles
     0.5, 0.75, 0.95, 0.98, 0.99, 0.999 plus `_count`; histogram → summary; meter → `_total`.
     **Capture `/prometheusMetrics` from Java during a repair** and match names, types, label
     sets, and units, so the guesses above don't stand.
   - Filter out metrics in the ignore set.
3. **Runtime metrics.** Add `collectors.NewGoCollector()` and `NewProcessCollector()`. Java's
   `jvm_*` metrics disappear; document it in the release notes draft (`go/docs/release-notes.md`).
4. **Inventory.** `go/docs/metrics.md` lists every metric name Java exports in a k8ssandra
   deployment (taken from the capture), with the Go status: same, removed (with reason, e.g. Heart
   thread-pool gauges, JMX, Dropwizard Jetty/JVM metrics), or new.
5. Wire the remaining registrations into the engine: RepairRunner and SegmentRunner (RGO-23–26),
   RepairScheduleService (RGO-31), the connection counters (RGO-18), and the `RepairManager.repairDone.DONE`
   counter. Remove any stubs left by earlier tickets.

## Tests
- Unit tests for the name mapping (each mapper config, plus sanitisation).
- A golden test: a registry populated like a running repair produces exposition text equal to a
  committed Java capture, after filtering out JVM and Jetty families.

## Acceptance criteria
- `go/docs/metrics.md` exists and is reviewed.
- The golden test passes.

## Note from RGO-18

- `internal/metrics/registry.go` defines the `Registry` interface the connection factory
  registers through (`Counter(name) Counter` get-or-create, `Gauge(name, f) error`) and a
  `NewNoop()` stand-in. The facade must satisfy it; its `Counter` needs `Dec` as well as `Inc`.
  Replace the `NewNoop()` the wiring passes (RGO-43) with the facade.
- Names the factory registers (Dropwizard dotted form), to appear in `go/docs/metrics.md`:
  - counter `io.cassandrareaper.management.ICassandraManagementProxy.connections.<h>`, `h` = host
    with `.`→`x` then every `[^A-Za-z0-9]` removed; moved on every connect attempt.
  - gauge `io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections`
    (size of the per-host proxy cache).
- Not ported: Java wraps the job-status poller executor in an
  `InstrumentedScheduledExecutorService` per proxy, which registers auto-numbered
  `instrumented-scheduled-executor-service-N.*` meters. List them as removed in the inventory.

## Note from RGO-23

- `metrics.Registry` gained `Timer(name) Timer` (`Time() (stop func())`) and
  `Histogram(name) Histogram` (`Update(int64)`). The facade must implement both, as Dropwizard
  timers and histograms. Helpers `metrics.Name`, `CleanName` and `CleanHostName` port
  `MetricRegistry.name` and `MetricNameUtils`.
- Names SegmentRunner registers (class `io.cassandrareaper.service.SegmentRunner`):
  - counters `postpone.<host>.<cluster>.<keyspace>` and `abort.<host>` (abort: host with only
    `.`→`-`, `null` when unset), `takeLead.failed`, `renewLead.failed`;
  - timers `runRepair.<host>.<cluster>.<keyspace>`, `repairing.<host>.<cluster>.<keyspace>`,
    `takeLead`, `renewLead`, `releaseLead`;
  - histogram `openFiles` (from `/proc/self/fd` on Linux, `/dev/fd` on darwin, `-1` elsewhere).


## Note from the concurrency-caps decision (2026-12-15)

The user removed the `REAPER_REPAIR_RUN_THREADS` pool (spec "Open question", README "Open
decisions"). List as intentionally changed: the RepairRunner executor's metrics (RGO-30 notes which it
kept) and Heart's thread-pool gauges (RGO-34).

## Note from RGO-25

- `metrics.Registry` gained `Remove(name)` (Dropwizard `remove`; an unknown name is a no-op),
  `Ignore(name)` and `Unignore(name)` (`PrometheusMetricsFilter.ignoreMetric` /
  `removeIgnoredMetric`). The Noop registry ignores all three. The Prometheus registry must
  implement them, and the exporter must leave ignored names out. RepairRunner ignores the
  per-cluster `repairProgress`, `segmentsDone`, `segmentsTotal` and `millisSinceLastRepair`
  gauges, and `enginetest.MetricsRegistry.Ignored` lets tests read the set.
- RepairRunner's gauge names are Java's: `io.cassandrareaper.service.RepairRunner.<metric>.
  <cleanCluster>[.<cleanKeyspace>].<repairUnitId>`. Java passes the repair unit id, not the
  run id. The counter is `io.cassandrareaper.service.RepairManager.repairDone.DONE`.
- RepairManager has no executor, so the `instrumented-scheduled-executor-service` meters do
  not exist.

## Note from RGO-30

- `RepairManager.abortSegment`'s leader election is dropped (distributed-only), so
  RepairManager's `takeLead`, `renewLead`, `releaseLead` timers and `takeLead.failed`,
  `renewLead.failed` counters (class `io.cassandrareaper.service.RepairManager`) do not exist in
  Go. List them as removed. (SegmentRunner's own `takeLead`/`renewLead`/`releaseLead` names, from
  RGO-23, are unchanged.)
- Of the repair-run pool's `InstrumentedScheduledExecutorService` metrics, Go keeps none:
  `submitted`, `running`, `completed`, `duration` and the pool-only ones are all removed (no
  executor; one goroutine per runner). List them under the concurrency-caps decision.

## Note from RGO-31

- Gauges per schedule (class `io.cassandrareaper.service.RepairScheduleService`):
  `...RepairScheduleService.millisSinceLastRepairForSchedule.<cleanName(cluster)>.<cleanName(keyspace)>.<scheduleId>`
  and `...RepairScheduleService.unfulfilledRepairSchedule.<cluster>.<keyspace>.<scheduleId>`.
  Values are `float64` (Java: `Long` and `Integer`).
- A gauge whose schedule was deleted without `DeleteRepairSchedule` cannot return an error
  through `metrics.Registry.Gauge`: it logs at Debug and returns `math.NaN()`. Java throws
  `IllegalArgumentException("Repair schedule not found")` from `getValue()`. Check what the Java
  Prometheus exporter does with that (failed scrape or skipped sample) and make the Go exporter
  either skip NaN samples of these gauges or export them, matching it.
- Fixed Java bug (decision 2026-12-16), visible in `unfulfilledRepairSchedule`: Java's "last
  repair within one year" check uses `365 * 24 * 60 * 60 * 1000` as `int`, which overflows to
  ~17 days. Go uses a real year (`unfulfilledRecentRepairWindowMillis`), so values differ from
  Java when the last repair is between ~17 days and a year old. List this in the
  intentionally-changed inventory; the contract suite must not expect Java's value there.

## Note from RGO-32

- `metrics.Registry` gained `Names() []string` (Java's `MetricRegistry.getMetrics().keySet()`);
  the Prometheus registry must implement it with every registered name.
- `SchedulingManager.cleanupMetricsRegistry` fixes a Java bug (decision 2026-12-16): Java
  filters names starting with `millisSinceLastRepairForSchedule`, which no real gauge has, so it
  removes nothing. Go removes both `RepairScheduleService` schedule gauges
  (`millisSinceLastRepairForSchedule` and `unfulfilledRepairSchedule`) of schedules no longer
  stored, matching on the full prefixed name and taking the schedule id from the last part. So
  a deleted schedule's gauges disappear from the exporter within one scheduling period, which
  Java never did: list it in the intentionally-changed inventory.

## Note from RGO-34

- Heart's ForkJoinPool gauges are intentionally removed (the pool is gone):
  `io.cassandrareaper.service.Heart.runningThreadCount`, `activeThreadCount`,
  `queuedTaskCount`, `queuedSubmissionCount`. The `io.cassandrareaper.service.Heart.updatingNodeMetrics`
  timer is kept (registered through `appCtx.Metrics.Timer`).

## Note from RGO-35
Register `/prometheusMetrics` on the admin server with
`api.Server.HandleAdmin("GET /prometheusMetrics", …)`. The admin chain is logging → panic
recovery → mux (no CORS, no path normalisation: `/prometheusMetrics/` is a 404, as Dropwizard's
admin servlet answers). `/metrics` (Dropwizard's JSON metrics) is not served.

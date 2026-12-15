# RGO-31 RepairScheduleService Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `service/RepairScheduleService.java` (431 lines) to
`internal/service/repair_schedule_service.go`, with its 25 tests, and wire RepairRunner's
schedule-metrics stub to it.

**Architecture:** One Go type per Java class, constructed per use as Java does
(`RepairScheduleService.create` registers the gauges of every stored schedule on each call).
Gauges go through `appCtx.Metrics` (`metrics.Registry`); time comes from `appCtx.Clock`.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/storage`, `internal/metrics`,
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-31-repair-schedule-service.md` (all "Note from" sections);
README "Porting rules", "Ported tests".

Java sources: `service/RepairScheduleService.java`, `service/RepairScheduleServiceTest.java`
(25 cases), `core/RepairRun.java` (`compareTo`), `metrics/MetricNameUtils.java`.

Merged Go code to read first: `internal/service/repair_unit_service.go` (`ConflictingUnits`,
`IdenticalUnits`, and `UnitConflicts`, which already has the same schedule loop and
checkState handling), `repair_runner.go` (`updateScheduleMetricsIfScheduled` and the
`updateScheduleMetricsAfterRepair` stub, `registerMetric`, `metricName`), `errors.go`,
`segment_generator.go` (`javaList`), `context.go`, `harness_test.go`,
`internal/storage/repair_schedule_dao.go`, `repair_run_dao.go`, `internal/core/repair_run.go`
(`Compare`, `CompareAt`), `repair_schedule.go` (builder), `internal/metrics/registry.go`,
`names.go`, `internal/testutil/enginetest/fixtures.go`, `metrics.go`.

## Global Constraints

- **Branch.** `rgo-31-repair-schedule-service`, created from `go-rewrite`, with this plan
  committed. Commits `go/service: ... (RGO-31)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: `// Java: RepairScheduleService.<method>` above each method; same branches in
  the same order; a `// Java member | Go member | Notes` table at the top of the file, as in
  `repair_manager.go`. Java's log texts verbatim.
- Tests: `TestRepairScheduleService_<javaName>` in `repair_schedule_service_test.go`; Go-only
  tests end in `GoExtra`. Every test calls `checkNoGoroutineLeak(t)` first.
  `go test -race -count=10 -run TestRepairScheduleService ./internal/service` passes.
- **Existing `service` test helpers: reuse, never redeclare.** Run
  `grep -h '^func [a-z]' internal/service/*_test.go` first. Relevant: `newTestContext`,
  `testClock`, `testMetrics`, `checkNoGoroutineLeak`. New helpers take a `scheduleSvc` prefix.
- No new dependencies.

## Decisions (builder's calls)

1. **API.**
   - `type RepairScheduleService struct { appCtx *AppContext; repairUnitService *RepairUnitService; repairRunDao storage.RepairRunDAO }`.
   - `func NewRepairScheduleService(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*RepairScheduleService, error)`
     — `// Java: RepairScheduleService.create`. Like Java's constructor it calls
     `registerRepairScheduleMetrics` with `GetAllRepairSchedules`; any error is returned.
   - `ConflictingRepairSchedule(ctx, cluster core.Cluster, repairUnit core.RepairUnitBuilder) (core.RepairSchedule, bool, error)`
     and `IdenticalRepairUnit(...)` with the same shape (Optional → value, found). The two
     `Preconditions.checkState` lines return `&IllegalStateError{}` as `UnitConflicts` does.
   - `StoreNewRepairSchedule(ctx, cluster core.Cluster, repairUnit core.RepairUnit, daysBetween int, nextActivation time.Time, owner string, segmentCountPerNode int, repairParallelism core.RepairParallelism, intensity float64, force, adaptive bool, percentUnrepairedThreshold int) (core.RepairSchedule, error)`.
     The checkArgument failure is `&IllegalArgumentError{Message: ...}` with Guava's format
     filled: `A repair schedule already exists for cluster "<cluster>", keyspace "<ks>", and column families: <javaList(cfs)>`
     (`javaList` from `segment_generator.go` gives Java's `[a, b]`). Java evaluates the
     conflict check only when `!force`; keep that short-circuit.
   - `DeleteRepairSchedule(ctx, repairScheduleID core.UUID) error`: unregister, then the DAO
     delete (its found flag is ignored, as Java ignores the return).
   - `UpdateScheduleMetricsAfterRepair(ctx, scheduleID core.UUID, repairRunCompleted time.Time) error`.
   - Unexported: `registerRepairScheduleMetrics`, `registerScheduleMetrics`,
     `unregisterScheduleMetrics`, `getMillisSinceLastRepairForScheduleAsLong(ctx, id) (int64, error)`,
     `getMillisSinceLastRepairForSchedule(id) func() float64`,
     `getUnfulfilledRepairSchedule(id) func() (int, error)` (the testable gauge body),
     `findLastCompletedRepairRun(ctx, unitID) (core.UUID, bool, error)`,
     `scheduleMetricName(metric, clusterName, keyspaceName string, scheduleID core.UUID) string`
     (Go name differs from Java's `metricName`: `repair_runner.go` already declares
     `metricName` in this package).
   - Constants `MillisSinceLastRepairMetricName = "millisSinceLastRepairForSchedule"`,
     `UnfulfilledRepairScheduleMetricName = "unfulfilledRepairSchedule"`,
     `repairScheduleServiceClass = "io.cassandrareaper.service.RepairScheduleService"`.
   - Metric name: `metrics.Name(repairScheduleServiceClass, metric, metrics.CleanName(cluster), metrics.CleanName(keyspace), scheduleID.String())`
     (`cleanId` is `uuid.toString()`).
2. **Missing values.** `getRepairSchedule(...).get()` and `getRepairUnit` on a missing row →
   `&core.ReaperError{Message: "No value present"}` / the DAO's not-found error, as elsewhere in
   the package. The gauges' `orElseThrow(new IllegalArgumentException("Repair schedule not found"))`
   → `&IllegalArgumentError{Message: "Repair schedule not found"}` from
   `getUnfulfilledRepairSchedule(id)()` and from `getMillisSinceLastRepairForScheduleAsLong`.
3. **Registered gauges cannot return an error** (`metrics.Registry.Gauge` takes
   `func() float64`). The registered closures call the error-returning bodies with
   `context.Background()`; on error they log at Debug
   `Gauge <name> failed: <err>` and return `math.NaN()`. Java throws out of `getValue()`
   instead; Task 3 notes in RGO-41 that the exporter must cope with NaN (and that Java's
   behaviour here is a failed scrape or a skipped sample, whichever the RGO-41 port finds).
   This only happens for a schedule deleted without `DeleteRepairSchedule`.
4. **"register if absent".** Java checks `getMetrics().containsKey(name)` before `register`;
   Go's `Gauge` already refuses a taken name with an error: call it and ignore only that
   error (comment `// Java: containsKey check`). `UpdateScheduleMetricsAfterRepair` does
   `Remove` then `Gauge` (Java's remove-if-present then register), returning a `Gauge` error.
5. **Keep Java's quirks, each with a one-line comment:**
   - **`365 * 24 * 60 * 60 * 1000` is `int` arithmetic in Java and overflows to
     `1471228928` ms (~17.03 days).** Keep that value as
     `const unfulfilledRecentRepairWindowMillis int64 = 1471228928 // Java: 365*24*60*60*1000 overflows int`.
     Pin it with `TestRepairScheduleService_unfulfilledYearOverflowGoExtra`: daysBetween 10
     (allowed delay 11 days), nextActivation 1 day ahead, DONE run (the schedule's lastRun)
     ended 20 days ago → **0** (20 d is past the overflowed window, so Java falls to the
     nextActivation branch; a true one-year window would give 1); ended 16 days ago → 1 (first
     branch, 16 > 11). Report this to the user as a Java bug kept on purpose (behaviour visible
     in metrics).
   - `registerScheduleMetrics` overwrites `lastRun` with the history whenever a DONE run with
     an end time exists, even if `lastRun` was set (the Java comment says "if not set"; the
     code does not check). Keep the code's behaviour.
   - `findLastCompletedRepairRun` uses `.min(RepairRun::compareTo)`; `compareTo` is
     descending by end time, so `min` is the **latest** ended run. Use `core.RepairRun.CompareAt`
     with `appCtx.Clock.Now()` (zero times compare as now) and pick the minimum.
   - `millisSinceLastRepair` with no last run, or a last run missing or with no end time,
     is `now` in epoch millis (Java's `orElse(DateTime.now().getMillis())`).
   - Java's gauge returns ints; `millisSinceLastRepairForSchedule` is a `Long`. Go gauges
     return `float64(...)`.
6. **RepairRunner wiring (Note from RGO-25).** Delete the `updateScheduleMetricsAfterRepair`
   stub in `repair_runner.go`; `updateScheduleMetricsIfScheduled` calls
   `NewRepairScheduleService(ctx, r.appCtx, r.repairRunDao)` then
   `UpdateScheduleMetricsAfterRepair(ctx, scheduleID, repairRunCompleted)`, keeping its
   existing Warn on error. Run `go test -race -run TestRepairRunner ./internal/service` after.
7. **Test translation.** Java mocks the DAOs; Go stores real rows on `newTestContext`'s
   SQLite and builds the service with `NewRepairScheduleService`. Helper
   `scheduleSvcFixture(t) (*AppContext, core.RepairUnit)` stores cluster `test-cluster` and a
   unit of keyspace `test-keyspace`. Helper `scheduleSvcAddSchedule(t, ctx, unit, edit func(core.RepairScheduleBuilder) core.RepairScheduleBuilder) core.RepairSchedule`
   starts from Java's `createScheduleBuilder()` (ACTIVE, daysBetween 7, nextActivation now+1d,
   PARALLEL, intensity 0.9, segmentCountPerNode 16, owner `test-owner`, adaptive false,
   threshold 10). Helper `scheduleSvcAddRun(t, ctx, unit, edit func(core.RepairRunBuilder) core.RepairRunBuilder) core.RepairRun`
   starts from `createRepairRunBuilder()` (cluster `test-cluster`, intensity 0.9, segmentCount
   16, PARALLEL, tables `table1`). "now" is `testClock(t, ctx).Now()` throughout; Java's
   `DateTime.now().minusDays(n)` → `now.AddDate(0, 0, -n)`.
   - Ids: the DAOs create their own ids; use the returned ones. Java's `lastRun(repairRunId)`
     for a run that is never stored → `core.NewTimeUUID()` not stored
     (`lastRunNotFoundInDatabase`); `scheduleNotFound` uses an id never stored.
   - Since the stored schedule exists when the service is created, creation registers its
     gauges and may rewrite `lastRun` from history (Decision 5). That does not change any of
     the 23 gauge outcomes (a DONE run of the unit is always the schedule's `lastRun` already).
   - `testMetricInitialization_populatesLastRunFromHistory`: after `NewRepairScheduleService`,
     the stored schedule's `LastRun` equals the DONE run's id. Also assert both gauge names
     exist: `io.cassandrareaper.service.RepairScheduleService.millisSinceLastRepairForSchedule.test-cluster.test-keyspace.<id>`
     and `...unfulfilledRepairSchedule.test-cluster.test-keyspace.<id>`
     (`testMetrics(t, ctx).GaugeValue`).
   - `testMetricInitialization_doesNotOverwriteExistingLastRun`: no runs stored; after
     creation the stored `LastRun` is still the existing id (Java: `updateRepairSchedule`
     never called).
   - `scheduleNotFound`: `getUnfulfilledRepairSchedule(id)()` returns an `*IllegalArgumentError`
     with message `Repair schedule not found`.

## Review Focus

1. **Creating a second schedule on the same tables** without `force`: `*IllegalArgumentError`
   with the exact text, nothing stored; with `force` it is stored.
   `TestRepairScheduleService_storeNewRepairScheduleGoExtra` (both, plus all fields stored:
   adaptive, threshold, days, owner, intensity, parallelism, segment count; gauges registered).
2. **Deleting a schedule** removes both gauges and the row; deleting an unknown id is a no-op
   without error. `TestRepairScheduleService_deleteRepairScheduleGoExtra`.
3. **A repair completes for a schedule** (`UpdateScheduleMetricsAfterRepair`): the millis gauge
   becomes `now - completed` (advance the fake clock 1 min → +60000), the unfulfilled gauge is
   re-registered; an unknown schedule id does nothing.
   `TestRepairScheduleService_updateScheduleMetricsAfterRepairGoExtra`; plus a RepairRunner
   test that `endRepairRun` of a scheduled run sets the schedule's millis gauge
   (`TestRepairRunner_updateScheduleMetricsGoExtra`, reuse `newRepairRunnerFixture` and
   `repairRunnerAddSchedule`).
4. **Gauge of a schedule deleted behind the service's back** returns NaN, not a panic
   (Decision 3). `TestRepairScheduleService_gaugeMissingScheduleGoExtra`.
5. **Two services created in a row** (Java creates one per RepairRunner completion): the second
   creation does not error on the already registered gauges (Decision 4).
   `TestRepairScheduleService_createTwiceGoExtra`.

---

### Task 1: Service, metrics and gauges

**Files:** create `go/internal/service/repair_schedule_service.go`,
`repair_schedule_service_test.go`.

**Interfaces:** produces everything in Decision 1.

- [ ] **Step 1: Failing tests**: all 25 Java cases (Decision 7), Review Focus 4 and 5, and the
  year-overflow test (Decision 5).
- [ ] **Step 2: Run** `go test -race -run TestRepairScheduleService ./internal/service` — FAIL (undefined).
- [ ] **Step 3: Implement** Decisions 1–5 (constructor, metric registration and gauges,
  `findLastCompletedRepairRun`, `UpdateScheduleMetricsAfterRepair`, `scheduleMetricName`).
  `ConflictingRepairSchedule`/`IdenticalRepairUnit`/`Store...`/`Delete...` may be added here or
  in Task 2.
- [ ] **Step 4: Run** `go test -race -count=10 -run TestRepairScheduleService ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port RepairScheduleService metrics and gauges (RGO-31)`.

### Task 2: Schedule creation, conflicts, deletion, RepairRunner wiring

**Files:** `repair_schedule_service.go`, `repair_schedule_service_test.go`, `repair_runner.go`,
`repair_runner_test.go`.

- [ ] **Step 1: Failing tests**: Review Focus 1–3;
  `TestRepairScheduleService_conflictingAndIdenticalGoExtra`: stored schedule on unit
  {table1}; a builder for {table1, table2} conflicts but is not identical; an identical builder
  is both; a builder on another keyspace is neither.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** the rest of Decision 1 and Decision 6.
- [ ] **Step 4: Run** `go test -race -count=10 -run 'TestRepairScheduleService|TestRepairRunner' ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port RepairScheduleService schedule creation and wire RepairRunner (RGO-31)`.

### Task 3: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes;
  `grep -c '^func TestRepairScheduleService_test' internal/service/repair_schedule_service_test.go` = 25.
- [ ] **Step 2:** Self-review against the ticket and porting rules.
- [ ] **Step 3: Forward notes** ("Note from RGO-31" sections):
  - RGO-32: the API (`NewRepairScheduleService(ctx, appCtx, repairRunDao)` registers every
    schedule's gauges on each call, as Java; method names and Optional shapes).
  - RGO-33 / RGO-40: `StoreNewRepairSchedule`'s parameter order, `ConflictingRepairSchedule`,
    `IdenticalRepairUnit`, `DeleteRepairSchedule`; the `*IllegalArgumentError` text.
  - RGO-41: the gauge names, NaN on a missing schedule (Decision 3), the kept int-overflow
    window (Decision 5).
  Commit `go/docs: forward notes from RGO-31 (RGO-31)`.

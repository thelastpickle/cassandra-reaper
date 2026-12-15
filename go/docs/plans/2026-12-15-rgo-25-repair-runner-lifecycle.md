# RGO-25 RepairRunner Lifecycle Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port part 1 of `RepairRunner` (construction, metrics, `run()`, the parallel-repairs cap,
start, end state, retry on error, adaptive tuning, last event, cleanup) and the part of
`RepairManager` it calls (runner registry, retry, segment submission, shutdown), with the
goroutine-per-runner model the user decided.

**Architecture:** `internal/service/repair_runner.go` is a translation of
`service/RepairRunner.java` lines 85–612 and 1666–1798; `startNextSegment` and below are stubs
for RGO-26/27. `internal/service/repair_manager.go` holds the RepairManager subset; RGO-30 adds the
rest to the same file. `metrics.Registry` gains the three methods RepairRunner needs.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/metrics`,
`internal/testutil/enginetest`, `internal/storage` (`WithFaults`).

**Spec:** `go/docs/tickets/RGO-25-repair-runner-lifecycle.md` (read every "Note from" section,
including the concurrency-caps note); README "Porting rules" and "Ported tests";
`go/internal/testutil/README.md` (Mockito → harness table).

Java sources: `service/RepairRunner.java` (lines 85–612, 1666–1798), `service/RepairManager.java`
(fields, `create`, `scheduleRetry`, `submitSegment`, `removeRunner`, `clearAllRepairRunners`,
`close`), `metrics/MetricNameUtils.java`, `service/RepairRunnerTest.java` (lines 1186–1793).

Merged Go code to read first: `internal/service/context.go`, `segment_runner.go` (the
`segmentRunnerParent` interface, `NewSegmentRunner`, `Run`), `repair_run_service.go`
(`NewRepairRunService`), `harness_test.go`, `repair_runner_example_test.go`, `errors.go`;
`internal/metrics/registry.go`, `names.go`; `internal/testutil/enginetest/metrics.go`,
`fixtures.go`; `internal/storage/faults.go`.

## Global Constraints

- **Branch.** `rgo-25-repair-runner-lifecycle`, already created from `go-rewrite`, with this plan
  committed. Commits: `go/metrics: ... (RGO-25)`, `go/service: ... (RGO-25)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: same branches in the same order, `// Java: RepairRunner.<method>` above each
  ported method, Java's log texts (slog, placeholders become attrs or `fmt` as the merged
  SegmentRunner does).
- Tests: `TestRepairRunner_<javaName>` / `TestRepairManager_<name>`; Go-only tests end in
  `GoExtra`. Java's inputs and assertions. Every test calls `checkNoGoroutineLeak(t)` first.
  `go test -race -count=10 -run 'TestRepairRunner|TestRepairManager' ./internal/service` passes.
- **Existing `service` test helpers — reuse, never redeclare:** `addSchedule`, `buildUnit`,
  `checkNoGoroutineLeak`, `newTestContext`, `testClock`, `testFacade`, `testFactory`,
  `testMetrics`, `resetSegmentRunners`, `unitBuilder`, `unitTestCluster`, `progress`,
  `shortSleeps`, `newFakeSegmentParent`, `newSegmentRunnerFixture`, `newRunServiceTest`,
  `newUnitServiceTest`, `registerUnit`, `runServiceCluster`, `seg`, `full`, `rr`, `rte`, `re`,
  `tables` (full list: `grep -h '^func [a-z]' go/internal/service/*_test.go`). New helpers take a
  `repairRunner` prefix (e.g. `repairRunnerFixture`, `generateRepairSegments` is free).
- No new dependencies.

## Decisions (builder's calls)

1. **Metrics registry.** `metrics.Registry` gains (RGO-41 lists these names):
   `Remove(name string)` (Dropwizard `remove`; unknown name is a no-op), `Ignore(name string)`
   and `Unignore(name string)` (`PrometheusMetricsFilter.ignoreMetric` / `removeIgnoredMetric`;
   RGO-41 makes the exporter honour them). Noop implements all three as no-ops.
   `enginetest.MetricsRegistry` records them: `Remove` deletes the metric, and a new
   `Ignored(name) bool` reports the ignore set. `Gauge` keeps erroring on a taken name.
2. **Metric names**, exactly Java's (note Java passes the **repair unit id** where the parameter is
   named `repairRunId`):
   `metricName(metric, cluster, keyspace, id)` = `metrics.Name("io.cassandrareaper.service.RepairRunner", metric, metrics.CleanName(cluster), metrics.CleanName(keyspace), id.String())`;
   the 3-argument variant drops the keyspace. `cleanId` is `UUID.toString()` (add
   `metrics.CleanID(core.UUID)` only if `metrics` may import `core`; otherwise inline `.String()`).
   Registered in the constructor: `repairProgress`, `segmentsDone`, `segmentsTotal`, each per
   keyspace and per cluster; the per-cluster ones are `Ignore`d. `registerMetric` = `Remove` then
   `Gauge`. Gauge values: `repairProgress`, `segmentsDone`, `segmentsTotal` are `float32` fields
   read by gauges from other goroutines, so store them as `atomic.Uint32` of `math.Float32bits`
   (Java's `(int)` casts on two of the gauges are kept: truncate). `endRepairRun` removes and
   re-registers both `millisSinceLastRepair` names (gauge = `Clock.Now() - completed` in ms),
   `Unignore`s then `Ignore`s the per-cluster one, and increments counter
   `io.cassandrareaper.service.RepairManager.repairDone.DONE`.
3. **Types and signatures.**

   ```go
   // Java: RepairRunner
   type RepairRunner struct { /* appCtx, clusterFacade, repairRunService, repairRunID, clusterName,
      metricNameForMillisSinceLastRepairPerKeyspace, metricNameForMillisSinceLastRepair, cluster,
      repairProgress/segmentsDone/segmentsTotal (atomic), repairUnit, isRunning atomic.Bool,
      repairRunDao, mu sync.Mutex (Java synchronized(this)), cancelRun (see 6) */ }

   func NewRepairRunner(ctx context.Context, appCtx *AppContext, repairRunID core.UUID, clusterFacade ClusterFacade, repairRunDao storage.RepairRunDAO) (*RepairRunner, error) // Java: create
   func newRepairRunnerWithService(ctx context.Context, appCtx *AppContext, repairRunID core.UUID, clusterFacade ClusterFacade, repairRunDao storage.RepairRunDAO, repairRunService *RepairRunService) (*RepairRunner, error) // Java: package-private constructor
   func okToRepairSegment(allHostsChecked, allLocalDcHostsChecked bool, dcAvailability config.DatacenterAvailability) bool
   func (r *RepairRunner) GetClusterName() string
   func (r *RepairRunner) IsRunning() bool
   func (r *RepairRunner) GetRepairRunID() core.UUID           // satisfies segmentRunnerParent
   func (r *RepairRunner) GetCluster() core.Cluster
   func (r *RepairRunner) Run(ctx context.Context)
   func getRunningRepairRunIds(currentRunners map[core.UUID]*RepairRunner, currentClusterName string) []core.UUID
   func (r *RepairRunner) isAllowedToRun(runningRepairRunIds []core.UUID, currentID core.UUID) bool
   func (r *RepairRunner) start(ctx context.Context) error
   func (r *RepairRunner) updateClusterNodeList(ctx context.Context) error
   func (r *RepairRunner) endRepairRun(ctx context.Context) error
   func (r *RepairRunner) maybeScheduleRetryOnError(ctx context.Context) error
   func (r *RepairRunner) maybeAdaptRepairSchedule(ctx context.Context) error
   func (r *RepairRunner) tuneAdaptiveRepair(ctx context.Context, percentExtendedSegments float64, maxSegmentDuration int) error
   func (r *RepairRunner) reduceSegmentsPerNodeToScheduleForUnit(ctx context.Context) error
   func (r *RepairRunner) raiseTimeoutOfUnit(ctx context.Context) error
   func (r *RepairRunner) addSegmentsPerNodeToScheduleForUnit(ctx context.Context) error
   func (r *RepairRunner) getScheduleForRun(ctx context.Context) (core.RepairSchedule, error)
   func (r *RepairRunner) handleResult(ctx context.Context, segmentID core.UUID) error
   func (r *RepairRunner) UpdateLastEvent(newEvent string)    // satisfies segmentRunnerParent
   func (r *RepairRunner) killAndCleanupRunner()
   func (r *RepairRunner) updateScheduleMetricsIfScheduled(ctx context.Context, run core.RepairRun, completed time.Time)
   func (r *RepairRunner) updateRunSegmentCount(ctx context.Context) error // ported here: endRepairRun needs it
   func (r *RepairRunner) startNextSegment(ctx context.Context) error     // stub: return nil // TODO(RGO-26)
   ```

   `UpdateLastEvent` keeps the `segmentRunnerParent` signature (no ctx): use
   `context.Background()` inside, as SegmentRunner's other storage calls through the parent do.
   Add `var _ segmentRunnerParent = (*RepairRunner)(nil)`. Java's `assert repairRun.isPresent()`
   becomes an error `"No RepairRun with ID <id> found from storage"`. `localEndpointRanges` and the
   sidecar branch: `// dropped: SIDECAR only, refused at startup (RGO-03)`.
   `Thread.currentThread().setName`: dropped; log with `repairRun` and `cluster` attrs instead.
   Storage errors (Java's unchecked exceptions) are returned and reach `Run`'s catch.
4. **`Run`** follows Java's switch exactly. Java's `catch (RuntimeException | ReaperException |
   InterruptedException)` = any error returned by `start`/`startNextSegment`/
   `updateClusterNodeList`/storage, **and a recovered panic** (Java catches NPEs and
   IllegalStateException the same way): log Error `"RepairRun FAILURE, scheduling retry"` with the
   error, then `RepairManager.scheduleRetry(r)`. The default branch returns
   `&IllegalStateError{"un-known/implemented state " + state}` into that path. Runners list:
   `r.appCtx.RepairManager.repairRunnersSnapshot()` (copy under the lock).
5. **`isAllowedToRun` when fewer ids than `MaxParallelRepairs`.** Java indexes past the list and
   throws `IndexOutOfBoundsException`, which `run()` turns into "FAILURE, scheduling retry". Go
   loops to `min(MaxParallelRepairs, len(ids))` and returns false: the run is retried the same
   way, logged at Info as "Maximum number of concurrent repairs reached" instead of Error.
   Deviation, commented. Sort a copy, stably, by millisecond timestamp: add
   `func (u UUID) UnixTimestamp() int64` to `internal/core/uuid.go` (Java `Uuids.unixTimestamp`:
   the v1 timestamp minus the Gregorian offset, in ms; test it against a fixed UUID whose Java
   value you compute by hand in the test comment).
6. **`killAndCleanupRunner`.** Java removes the runner and interrupts the current thread. Go:
   `RepairManager.removeRunner(r)`, then cancel the context of the runner's current `Run` call:
   `Run` derives `runCtx, cancel := context.WithCancel(ctx)` and stores `cancel` in a
   mutex-guarded field for its duration. Comment the mapping.
7. **Hooks for later tickets.**
   - `AppContext` gains `RepairManager *RepairManager` and
     `SchedulingManager SchedulingManager`, where `SchedulingManager` is a new interface in
     `context.go`: `MaybeRegisterRepairRunCompleted(ctx context.Context, run core.RepairRun) error`
     (RGO-32's concrete type satisfies it). `endRepairRun` skips the call when nil (Java tests
     always mock it). Update the context.go mapping table.
   - `updateScheduleMetricsIfScheduled` ports the cause parsing (`"scheduled run (schedule id "`
     prefix, UUID up to `)`, any failure → Warn `"Failed to update schedule metrics for repair run <id>: <msg>"`)
     and calls a stub `updateScheduleMetricsAfterRepair(ctx, appCtx, repairRunDao, scheduleID, completed) error { return nil } // TODO(RGO-31)`.
   - `startNextSegment` stub with `// TODO(RGO-26)`. `handleResult`'s Java `AssertionError`
     becomes a returned error with Java's message, after the Error log.
8. **RepairManager subset** (`repair_manager.go`, `// Java: RepairManager` table at the top;
   concurrency-caps note):

   ```go
   func NewRepairManager(appCtx *AppContext, clusterFacade ClusterFacade, retryDelay time.Duration, maxParallelRepairs int, repairRunDao storage.RepairRunDAO) *RepairManager // Java: create; wiring passes RepairManagerSchedulingIntervalSeconds
   func (m *RepairManager) scheduleRetry(runner *RepairRunner)              // timer of retryDelay that starts runner.Run in a tracked goroutine
   func (m *RepairManager) submitSegment(runner *SegmentRunner) (<-chan struct{}, error) // tracked goroutine running runner.Run; channel closes when it returns (ListenableFuture)
   func (m *RepairManager) removeRunner(runner *RepairRunner)
   func (m *RepairManager) clearAllRepairRunners()                          // Info "Clearing all <n> active repair runners for test isolation"
   func (m *RepairManager) repairRunnersSnapshot() map[core.UUID]*RepairRunner
   func (m *RepairManager) addRunner(runner *RepairRunner) bool             // registry put for tests and RGO-30's startRunner; false (no overwrite) if the id is present
   func (m *RepairManager) pendingRetries() int                             // armed retry timers (tests)
   func (m *RepairManager) Close()                                          // Java close(): shutdownNow
   ```

   Goroutines run under a manager context. `Close` cancels it, stops armed retry timers without
   running them, then waits for every tracked goroutine. After `Close`, `scheduleRetry` logs at
   Debug and does nothing, and `submitSegment` returns `ErrRepairManagerClosed` (Java's
   `RejectedExecutionException`). No worker count, no queue, no executor metrics (RGO-41 lists the
   `instrumented-scheduled-executor-service` meters as removed). `Config.RepairRunThreadCount` is
   not read.
9. **Adaptive tests assert effects, not spy calls.** Go has no spies. Each Java
   `verify(spy, times(1)).<tuning>()` becomes an assertion on what that tuning writes; `never()`
   becomes "schedule and unit unchanged". Setup: real store (`newTestContext`), cluster, unit
   (timeout 30), run with Java's `segmentCount` and `adaptiveSchedule`, schedule (adaptive,
   `segmentCountPerNode` 64, ACTIVE, `nextActivation` now, DATACENTER_AWARE, owner reaper,
   daysBetween 1, intensity 1) on the unit; `storage.WithFaults` overrides
   `RepairSegmentDao.GetSegmentsWithState` to return `generateRepairSegments(n, extended, minutes, unitID)`
   (port of Java's helper: `failCount = 1` for the first `extended`, start = clock now,
   end = start + minutes, DONE). Expected: reduce → `SegmentCountPerNode` 58 (`int(max(16, 64/1.1))`);
   add → 76 (`int(max(16, 64*1.2))`); raise → unit `Timeout` 60; not adaptive → unchanged.
   `isAllowedToRunTest`: `MaxParallelRepairs` 3, three time UUIDs generated after `allowedRun` →
   true; `isNotAllowedToRunTest`: `unallowedRun` generated last → false. The sort compares
   millisecond timestamps, so ids made in the same millisecond tie and keep list order: the test
   helper sleeps 2 ms between `core.NewTimeUUID()` calls so the order is the generation order.
10. **Example test file.** Delete `repair_runner_example_test.go`'s `runnerInfo`, `fakeRunner` and
    `getRunningRepairRunIDs`; move the two tests into `repair_runner_test.go`, building runners as
    `&RepairRunner{clusterName: ...}` with `isRunning` stored true (Java's Mockito runners).

## Review Focus

1. **`isAllowedToRun` with fewer running ids than the cap** (Decision 5): no panic, false.
   `TestRepairRunner_isAllowedToRunShortListGoExtra` (cap 3, list of 1 not containing current →
   false; list of 1 containing it → true).
2. **Run on a deleted or terminated run**: runner removed from the manager, no retry armed, Warn
   logged. `TestRepairRunner_runTerminatedGoExtra` (DONE run and missing run).
3. **Shutdown with retries armed and goroutines running**: `Close` returns after they finish, a
   stopped retry never runs, no leak. `TestRepairManager_closeGoExtra`.
4. **A panic or error inside a state branch**: recovered, Error logged, retry armed.
   `TestRepairRunner_runFailureSchedulesRetryGoExtra` (storage closed or a faulted DAO that
   errors; a PAUSED run arms a retry too).
5. **Adaptive boundaries**: 20 % → raise; 20.5 % → add; 0.5 % → nothing; 0 % with max 4 min →
   reduce; 0 % with 5 min → nothing; no DONE segments → error (Java `NoSuchElementException`).
   `TestRepairRunner_tuneAdaptiveRepairBoundariesGoExtra`.

---

### Task 1: Registry methods for RepairRunner metrics

**Files:** `go/internal/metrics/registry.go` (+ test), `go/internal/testutil/enginetest/metrics.go`
(+ test).

- [ ] **Step 1: Failing tests**: Noop accepts `Remove`/`Ignore`/`Unignore`; enginetest registry:
  after `Gauge("a", f)`, `Remove("a")`, `Gauge("a", f)` succeeds; `Ignore("a")` →
  `Ignored("a")`; `Unignore("a")` → not ignored.
- [ ] **Step 2:** Implement Decision 1.
- [ ] **Step 3:** `go test ./internal/metrics/... ./internal/testutil/...` passes.
- [ ] **Step 4:** Commit `go/metrics: add Remove, Ignore and Unignore to the registry (RGO-25)`.

### Task 2: RepairManager subset

**Files:** Create `go/internal/service/repair_manager.go`, `repair_manager_test.go`; modify
`context.go` (Decision 7, both fields).

- [ ] **Step 1: Failing tests**: `TestRepairManager_scheduleRetryGoExtra` (retry delay 10 ms on a
  runner whose run is PAUSED in storage: within 2 s the runner has run again, observed by a
  second armed retry or by `pendingRetries`); `TestRepairManager_submitSegmentGoExtra` (channel
  closes after the SegmentRunner returns; use the merged SegmentRunner fixture);
  `TestRepairManager_removeRunnerGoExtra`; Review Focus 3.
- [ ] **Step 2:** Implement Decision 8.
- [ ] **Step 3:** Tests pass with `-race -count=10`.
- [ ] **Step 4:** Commit `go/service: port the RepairManager runner registry and retry (RGO-25)`.

### Task 3: RepairRunner construction, metrics, run loop and cap

**Files:** Create `go/internal/service/repair_runner.go`, `repair_runner_test.go`; delete
`repair_runner_example_test.go` (Decision 10).

- [ ] **Step 1: Failing tests**: `testGetRunningRepairRunIds`, `testGetRunningRepairRunIdsEmpty`,
  `isAllowedToRunTest`, `isNotAllowedToRunTest`; `TestRepairRunner_metricNamesGoExtra` (cluster
  `"test.cluster"`, keyspace `reaper`: `testMetrics(t, ctx).Names()` holds exactly the six names
  of Decision 2 as literal strings, e.g.
  `"io.cassandrareaper.service.RepairRunner.repairProgress.testcluster.reaper." + unit.ID.String()`;
  the three per-cluster ones are `Ignored`); `TestRepairRunner_startGoExtra` (NOT_STARTED run →
  RUNNING, start time = clock, `startNextSegment` stub reached); `TestRepairRunner_updateClusterNodeListGoExtra`
  (dynamic seed list on and live nodes differ → seeds updated; off → unchanged);
  `TestRepairRunner_updateLastEventGoExtra` (running → stored; terminated → unchanged);
  Review Focus 1, 2, 4.
- [ ] **Step 2:** Implement Decisions 3–7 for these methods (`Run`, constructor,
  `getRunningRepairRunIds`, `isAllowedToRun`, `start`, `updateClusterNodeList`,
  `UpdateLastEvent`, `killAndCleanupRunner`, `handleResult`, `okToRepairSegment`, stubs).
- [ ] **Step 3:** Tests pass with `-race -count=10`.
- [ ] **Step 4:** Commit `go/service: port RepairRunner construction, run loop and parallel cap (RGO-25)`.

### Task 4: End state, retry on error, adaptive tuning

**Files:** `go/internal/service/repair_runner.go`, `repair_runner_test.go`.

- [ ] **Step 1: Failing tests**: `adaptiveRepairReduceSegmentsTest`, `adaptiveRepairAddSegmentsTest`,
  `adaptiveRepairRaiseTimeoutTest`, `notAdaptiveScheduleTest` (Decision 9);
  `TestRepairRunner_endRepairRunGoExtra` (run → DONE, end time = clock, last event `"All done"`,
  counter `io.cassandrareaper.service.RepairManager.repairDone.DONE` = 1, both
  `millisSinceLastRepair` gauges read `0` then `60000` after `testClock(...).Advance(time.Minute)`,
  runner removed from the manager, a fake `SchedulingManager` saw the run once, segment count
  corrected by `updateRunSegmentCount`); `TestRepairRunner_maybeScheduleRetryOnErrorGoExtra`
  (on, schedule `NextActivation` in 2 h, `ScheduleRetryDelay` 1 h → moved to now+1h; next
  activation in 30 min → unchanged; off → unchanged); `TestRepairRunner_getScheduleForRunGoExtra`
  (two matching schedules → `*IllegalArgumentError` with Java's message
  `"Update for repair run <run> and unit <unit> should impact a single schedule. 2 were found"`);
  `TestRepairRunner_updateScheduleMetricsIfScheduledGoExtra` (malformed cause → Warn, no panic);
  Review Focus 5.
- [ ] **Step 2:** Implement `endRepairRun`, `updateRunSegmentCount`, `maybeScheduleRetryOnError`,
  the adaptive methods, `getScheduleForRun`, `updateScheduleMetricsIfScheduled`.
- [ ] **Step 3:** `go test -race -count=10 -run 'TestRepairRunner|TestRepairManager' ./internal/service`
  passes; all 8 Java cases present (`grep -c '^func TestRepairRunner_[a-z]' go/internal/service/repair_runner_test.go`).
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit `go/service: port RepairRunner end state, retry on error and adaptive tuning (RGO-25)`.

### Task 5: Forward notes

- [ ] **Step 1:** Add "Note from RGO-25" sections: RGO-26 (`startNextSegment` stub to replace;
  `r.mu` is non-reentrant, so `UpdateLastEvent` must not be called while holding it; use
  `submitSegment`'s channel and error; `handleResult` returns an error), RGO-27 (`updateRunSegmentCount`
  already ported; `killAndCleanupRunner` cancels the current `Run` context), RGO-30
  (`repair_manager.go` holds the subset; `addRunner`; wire `retryDelay` from
  `RepairManagerSchedulingIntervalSeconds`), RGO-31 (replace the `updateScheduleMetricsAfterRepair`
  stub), RGO-32 (satisfy `service.SchedulingManager`), RGO-41 (registry `Remove`/`Ignore`/`Unignore`
  exist; exporter must honour the ignore set).
- [ ] **Step 2:** Commit `go/docs: forward notes from RGO-25 (RGO-25)`.

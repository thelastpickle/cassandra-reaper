# RGO-23 SegmentRunner Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `SegmentRunner` (one segment's repair: replica locks, trigger through the
coordinator, wait for notifications with a timeout, postpone/abort) and `SimpleCondition`, with
the five `SegmentRunnerTest` cases of this ticket passing under `-race` and without goroutine leaks.

**Architecture:** `internal/service/segment_runner.go` translates `SegmentRunner.java`
method by method. `internal/service/simple_condition.go` ports `SimpleCondition` as a
mutex-guarded flag plus a channel closed on `signalAll`, so `await` can release the "monitor"
while it waits, as `Object.wait` does. `internal/metrics` gains the Dropwizard name helpers, a
`Timer` and a `Histogram`, which SegmentRunner is the first to need.

**Tech Stack:** Go 1.26 stdlib; `internal/core`, `internal/storage` (replica locks: RGO-11),
`internal/management` (`CassandraManagementProxy`, `RepairStatusHandler`, `ProgressEventType`),
`internal/metrics`, `internal/service` (`AppContext`, `ClusterFacade`, errors from RGO-21),
`internal/testutil/enginetest` (`FakeProxy`, `FakeClusterFacade`, `MetricsRegistry`).

**Spec:** `go/docs/tickets/RGO-23-segment-runner-core.md` and `RGO-24-segment-runner-handling.md`
(see Decision 1); README "Porting rules" (rules 1, 3, 4) and "Ported tests".

Java sources: `service/SegmentRunner.java` (all of it: see Decision 1), `service/SimpleCondition.java`,
`metrics/MetricNameUtils.java`, Dropwizard `MetricRegistry.name` (joins the class name and the
non-null, non-empty parts with `.`), `service/SegmentRunnerTest.java` (`setUp`, `timeoutTest`,
`parseRepairIdTest`, `alreadyRunningSegmentRunnerCreationFailure`, `triggerFailureTest`,
`nothingToRepairTest`). Note: the ticket text mentions `canRepair`/busy-host/pending-compaction
checks in `runRepair`; current Java has none there (they live in `RepairRunner`, RGO-26). Port
the Java as it is.

## Global Constraints

- **Branch.** `rgo-23-segment-runner-core`, already created from `go-rewrite`, with this plan
  committed. Commits: `go/metrics: ... (RGO-23)`, `go/service: ... (RGO-23)`, `go/docs: ... (RGO-23)`,
  each ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: same branches in the same order, `// Java: SegmentRunner.<method>` markers,
  member table at the top of `segment_runner.go`. Keep every info/warn log text (operators grep
  them); debug texts too.
- Distributed branches (`IDistributedStorage` lead election, `countRunningReapers` > 1) are
  dropped with `// dropped: distributed-only`; `countRunningReapers` returns 1. SIDECAR
  coordinator address: `// dropped: SIDECAR is refused at startup (RGO-03)`, use `coordinator.GetHost()`.
- Tests under `-race`; no goroutine left running when a test ends (Decision 8).
- No new dependencies (no goleak).
- Package `service` test helpers already exist (RGO-20–22): `newTestContext`, `testFacade`,
  `testFactory`, `testClock`, `testMetrics`, `stubProxy`, `stubLiveNodes`, `stubRing`,
  `assertIllegalArgument`, `assertIllegalArgumentMsg`, `assertIllegalState`, `assertReaperError`,
  `assertReaperErrorAny`, `assertBool`, `assertTables`, `assertSegments`, `assertBaseRange`,
  `assertGlobalSegmentCount`, `unitBuilder`, `buildUnit`, `tables`, `full`, `sortedSet`. Reuse
  them; never redeclare these names (`grep -h '^func ' go/internal/service/*_test.go` first).

## Decisions (builder's calls)

1. **Ticket split moves.** `timeoutTest` (this ticket) needs `handle(START)`, and `run()` needs
   `intensityBasedDelayMillis`. So this ticket ports the whole class except `tryClearSnapshots`,
   which becomes a stub (`// RGO-24: tryClearSnapshots`, logs nothing, does nothing) called where
   Java calls it. RGO-24 keeps its tests (`successTest`, `failureTest`, both `Cass22` tests, the
   three intensity tests, both snapshot tests) and `tryClearSnapshots`. Add a
   "## Note from RGO-23" to `go/docs/tickets/RGO-24-segment-runner-handling.md` saying so, in
   Task 4's commit.
2. **RepairRunner dependency.** RepairRunner arrives in RGO-25. SegmentRunner takes the
   consumer-side interface it uses:

   ```go
   // segmentRunnerParent is what SegmentRunner reads of RepairRunner.
   type segmentRunnerParent interface {
       GetRepairRunID() core.UUID           // Java: RepairRunner.getRepairRunId
       UpdateLastEvent(newEvent string)     // Java: RepairRunner.updateLastEvent
   }
   ```

   Tests use a small recording fake in the test file. RGO-25's `*RepairRunner` must satisfy it.
3. **Construction and registry.**

   ```go
   func NewSegmentRunner(appCtx *AppContext, clusterFacade ClusterFacade, segmentID core.UUID,
       potentialCoordinators []string, timeout time.Duration, intensity float64,
       validationParallelism core.RepairParallelism, clusterName string, unit core.RepairUnit,
       tablesToRepair []string, parent segmentRunnerParent) (*SegmentRunner, error)
   func (r *SegmentRunner) Run(ctx context.Context)
   func (r *SegmentRunner) Handle(repairNo int, progress *management.ProgressEventType, message string, proxy management.CassandraManagementProxy)
   func postponeSegment(ctx context.Context, appCtx *AppContext, segment core.RepairSegment) error
   func abortSegment(ctx context.Context, appCtx *AppContext, segment core.RepairSegment, proxy management.CassandraManagementProxy) error // Java static abort
   func parseRepairID(message string) string // "" = Java null
   func (r *SegmentRunner) postponeCurrentSegment(ctx context.Context)
   func (r *SegmentRunner) intensityBasedDelayMillis(ctx context.Context, intensity float64) int64
   ```

   `SEGMENT_RUNNERS` is a package-level registry (`segmentRunners`, a mutex-guarded
   `map[core.UUID]*SegmentRunner`), as Java's static map. Java only ever `remove`s and
   `containsKey`s it in production; keep exactly those uses. Tests reset it with
   `resetSegmentRunners(t)` (Java's `setUp`), so these tests don't call `t.Parallel()`.
   "SegmentRunner already exists for segment with ID: <id>" is a `*core.ReaperError` (Java
   ReaperException).
4. **Time.** Timestamps written to storage (`withStartTime(DateTime.now())`,
   `withEndTime(...)`) come from `appCtx.Clock.Now()`. Elapsed-time loops (the wait loop's
   `maxTime`, `run()`'s intensity delay loop) and sleeps use real time (`time.Now`,
   `time.NewTimer`), honouring `ctx.Done()` where Java catches `InterruptedException`: Java's
   tests use real 100 ms timeouts, and `testutil.FakeClock` has no timers. Package variables
   stand in for Java constants tests need to shrink:
   `var sleepTimeAfterPostpone = 10 * time.Second` (Java's
   `SegmentRunner.sleep_time_after_postpone_in_ms` system property, which has no `REAPER_*`
   equivalent: not configurable in Go) and `var intensityDelayTick = time.Second`
   (`Thread.sleep(1000)` in `run()`). The renew-every-minute check keeps Java's
   `((now - endTime) / 1000) % 60 == 0` arithmetic.
5. **SimpleCondition** (`simple_condition.go`):

   ```go
   type simpleCondition struct{ mu sync.Mutex; set bool; ch chan struct{} }
   func newSimpleCondition() *simpleCondition
   func (c *simpleCondition) Lock(); func (c *simpleCondition) Unlock()  // synchronized (condition)
   // The methods below require c to be locked, as every Java call site is inside synchronized (condition).
   func (c *simpleCondition) await(ctx context.Context, timeout time.Duration) (bool, error) // unlocks while waiting, relocks; returns set; ctx error = InterruptedException
   func (c *simpleCondition) signalAll()
   func (c *simpleCondition) reset()
   func (c *simpleCondition) isSignaled() bool
   ```

   Signal before await must not be lost (Java's class comment): `await` returns `true` at once
   if `set`.
6. **Errors without a caller to throw to.** `Handle` has no error return. Java's
   `checkArgument` (repair number mismatch) and `checkState`s throw into the notification
   thread; Go logs them at Error with Java's message and returns (deviation, recorded). Java's
   `catch (AssertionError)` blocks (distributed storage assertions) are dropped: the flow after
   them is kept. Storage errors in `Run`/`Handle` (Java RuntimeException) take the same path as
   Java: in `runRepair`, the `catch (RuntimeException | ReaperException)` branch.
7. **Metrics.** Add to `internal/metrics`:

   ```go
   func Name(class string, parts ...string) string   // MetricRegistry.name: skip "" parts
   func CleanName(name string) string                 // drop [^A-Za-z0-9\-_]
   func CleanHostName(host string) string             // "" → "null"; '.'→'-'; then CleanName
   type Timer interface{ Time() (stop func()) }        // Timer.time() / Context.close()
   type Histogram interface{ Update(v int64) }
   // Registry gains: Timer(name string) Timer; Histogram(name string) Histogram
   ```

   Update `noopRegistry` and `enginetest.MetricsRegistry` (records: `TimerCount(name) int64` =
   number of completed `Time()` stops, `HistogramValues(name) []int64`). Names use
   `const segmentRunnerClass = "io.cassandrareaper.service.SegmentRunner"`:
   `postpone.<host>.<cluster>.<ks>`, `abort.<host>` (host: `.`→`-` only, "null" if empty, as
   Java), `repairing…`, `runRepair…`, `takeLead`, `takeLead.failed`, `renewLead`,
   `renewLead.failed`, `releaseLead`, `openFiles`.
8. **Leak check.** A test helper `checkNoGoroutineLeak(t)` (in `harness_test.go`): records
   `runtime.NumGoroutine()` at start; at cleanup, polls with `testutil.Eventually` (2 s) until the
   count is back at or below the start value, else fails with `runtime.Stack(all)`. Each RGO-23
   test that starts goroutines calls it first.
9. **Open files.** `getOpenFilesAmount() int64`: count entries of `/proc/self/fd` (Linux) or
   `/dev/fd` (darwin); `-1` when unreadable (Java's default when the MXBean isn't Unix).
10. **Test mechanics.** Java builds a `MemoryStorageFacade` and a mocked JMX proxy through a
    mocked `ClusterFacade`; Go uses `newTestContext(t)`, inserts unit/run/segment/cluster with
    the same values, and stubs `testFacade(t, ctx).ConnectEndpointsFn` to return an
    `enginetest.FakeProxy` whose `TriggerRepairFn` does what the Java `.then(...)` does (for
    `timeoutTest`: assert STARTED, then from a new goroutine call `Handle(1, START, "Repair command 1 has started", proxy)`
    and assert RUNNING; the test waits for that goroutine like Java's `future.get()`). Java's
    mocked `RepairUnit` (`ru`, only `getKeyspaceName` stubbed) becomes
    `core.RepairUnit{KeyspaceName: "reaper"}`. `timeout` 100 → `100 * time.Millisecond`.
    Set `sleepTimeAfterPostpone` to 10 ms in tests that postpone (restore at cleanup).

## Review Focus

1. **COMPLETE arriving before SUCCESS** (out-of-order notifications): the wait must wake only
   once both arrived. RGO-24 ports the Java tests; here add
   `TestSegmentRunner_completeBeforeSuccessWakesGoExtra` (Handle COMPLETE then SUCCESS from a
   goroutine → `Run` returns promptly, segment DONE).
2. **Signal before await** (notification delivered before `processTriggeredSegment` starts
   waiting): Decision 5; pin with `TestSimpleCondition_signalBeforeAwait`.
3. **Context cancelled during the wait** (shutdown): `Run` returns, the handler is removed from
   the proxy, the segment is aborted/postponed as in Java's `finally`. Add
   `TestSegmentRunner_cancelDuringWaitGoExtra`.
4. **Replica locks always released** after a run, success or failure (else the next segment on
   those replicas is blocked for 90 s): assert `ctx.Storage.GetLockedSegmentsForRun(runID)` is
   empty at the end of `timeoutTest`, `triggerFailureTest`, `nothingToRepairTest`.
5. **Fail count and coordinator after postpone**: full repair clears the coordinator,
   incremental keeps it; pin with `TestSegmentRunner_postponeSegmentCoordinatorGoExtra`.

---

### Task 1: Metrics names, Timer, Histogram

**Files:** Create `go/internal/metrics/names.go`, `names_test.go`; modify `registry.go`,
`go/internal/testutil/enginetest/metrics.go` (+ its test).

- [ ] **Step 1: Failing tests:** `TestName` (`Name("a.B", "x", "", "y")` = `"a.B.x.y"`),
  `TestCleanName` (`"my.cluster!"` → `"mycluster"`), `TestCleanHostName` (`""` → `"null"`,
  `"10.0.0.1"` → `"10-0-0-1"`), recording registry timer/histogram tests.
- [ ] **Step 2–4:** Run (fail), implement Decision 7, run (pass).
- [ ] **Step 5:** Commit: `go/metrics: add Dropwizard name helpers, Timer and Histogram (RGO-23)`.

### Task 2: SimpleCondition

**Files:** Create `go/internal/service/simple_condition.go`, `simple_condition_test.go`.

- [ ] **Step 1: Failing tests:** `TestSimpleCondition_signalBeforeAwait`,
  `TestSimpleCondition_awaitTimesOut` (returns false after ≈ timeout),
  `TestSimpleCondition_signalWakesWaiter`, `TestSimpleCondition_awaitReleasesLock` (another
  goroutine can `Lock` while one waits), `TestSimpleCondition_contextCancel`, `TestSimpleCondition_reset`.
- [ ] **Step 2–4:** Run, implement Decision 5, run.
- [ ] **Step 5:** Commit: `go/service: port SimpleCondition (RGO-23)`.

### Task 3: SegmentRunner

**Files:** Create `go/internal/service/segment_runner.go`, `segment_runner_test.go`; modify
`harness_test.go` (`checkNoGoroutineLeak`, `resetSegmentRunners`).

- [ ] **Step 1: Failing tests** `TestSegmentRunner_parseRepairIdTest`,
  `TestSegmentRunner_alreadyRunningSegmentRunnerCreationFailure`.
- [ ] **Step 2–4:** Run, implement the constructor, registry, `parseRepairID`
  (`regexp.MustCompile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")`,
  first match), run.
- [ ] **Step 5: Failing tests** `TestSegmentRunner_timeoutTest` (NOT_STARTED, fail count 1),
  `TestSegmentRunner_triggerFailureTest`, `TestSegmentRunner_nothingToRepairTest` (Java's
  assertions), plus Review Focus 1, 3, 4, 5.
- [ ] **Step 6:** Implement the rest per Decisions 2–6, 9: `Run`, `runRepair`,
  `processTriggeredSegment`, `Handle`, `handleJmxNotificationForCassandra22`, `postpone`,
  `postponeSegment`, `abort`, `postponeCurrentSegment`, `intensityBasedDelayMillis`,
  `takeLead`, `renewLead`, `releaseLead`, `countRunningReapers`, metric name methods,
  `tryClearSnapshots` stub. `RepairType`: subrange incremental → `RepairTypeSubrangeIncremental`,
  else incremental → `RepairTypeIncremental`, else `RepairTypeSubrangeFull`. Segment timeout:
  incremental non-subrange → `timeout * 10 * attempt`, else `timeout * attempt`
  (`attempt = FailCount + 1`); wait slice `min(segmentTimeout, 60 s)`.
- [ ] **Step 7:** `go test -race ./internal/service -run 'TestSegmentRunner|TestSimpleCondition' -count=5` passes.
- [ ] **Step 8:** Commit: `go/service: port SegmentRunner (RGO-23)`.

### Task 4: Forward note and gate

- [ ] **Step 1:** Add "## Note from RGO-23" to `go/docs/tickets/RGO-24-segment-runner-handling.md`
  (Decision 1: what is already ported, the `tryClearSnapshots` stub, `segmentRunnerParent`,
  `sleepTimeAfterPostpone`/`intensityDelayTick`, real-time waits) and to
  `RGO-25-repair-runner-lifecycle.md` (`*RepairRunner` must implement `segmentRunnerParent`;
  `NewSegmentRunner` signature).
- [ ] **Step 2:** `make lint test build` in `go/` passes.
- [ ] **Step 3:** Commit: `go/docs: forward notes from RGO-23 to RGO-24 and RGO-25 (RGO-23)`.

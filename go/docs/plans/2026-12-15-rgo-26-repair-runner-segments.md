# RGO-26 RepairRunner Segments Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port part 2 of `RepairRunner` (segment selection, node readiness, segment submission)
and, because four of the ticket's Java tests drive the runner through it, the run lifecycle of
`RepairManager` (`resumeRunningRepairRuns`, `startRepairRun`, `startRunner`, `pauseRepairRun`,
`abortRepairRun`, `abortSegments`).

**Architecture:** `internal/service/repair_runner.go` replaces the RGO-25 `startNextSegment` stub
with `RepairRunner.java` lines 613–930 and 1637–1665; `failRepairDueToOutdatedSegment` is ported
with `detectAndHandleTopologyChange` stubbed for RGO-27. `internal/service/repair_manager.go` gains
the run lifecycle (the README lesson: move code across the split when a test needs it). Node
metrics are fetched one goroutine per node (concurrency-caps note).

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/management`,
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-26-repair-runner-segments.md` (every "Note from" section,
including RGO-25's and the concurrency-caps note); README "Porting rules" and "Ported tests";
`go/internal/testutil/README.md`.

Java sources: `service/RepairRunner.java` (613–991, 1637–1665), `service/RepairManager.java`
(187–400, 404–459, 471–538), `service/RepairRunnerTest.java`, `RepairRunnerHangingTest.java`
(`testHangingRepair` only), `RepairRunnerIncrementalReplicasTest.java`.

Merged Go code to read first: `internal/service/repair_runner.go`, `repair_manager.go`,
`repair_runner_test.go`, `repair_manager_test.go` (RGO-25: helpers and signatures),
`segment_runner.go` (`NewSegmentRunner`, `postponeSegment`), `repair_run_service.go`
(`getDCsByNodeForRepairSegment`), `segment_runner_test.go` (how tests drive `FakeProxy`
notifications), `internal/management/snitch.go`, `cluster_facade.go` (`ListActiveCompactions`),
`internal/testutil/enginetest/facade.go`, `proxy.go`, `rings.go`, `fixtures.go`.

## Global Constraints

- **Branch.** `rgo-26-repair-runner-segments`, created from `go-rewrite`, with this plan
  committed. Commits `go/service: ... (RGO-26)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1 (`// Java:` markers, same branches in the same order, Java's log and lastEvent
  texts exactly: they are user-visible in the UI).
- Tests: `TestRepairRunner_<javaName>`, `TestRepairRunnerHanging_testHangingRepair`,
  `TestRepairRunnerIncrementalReplicas_testNonSubrangeIncrementalUsesBaseRangeReplicas`,
  `TestRepairManager_<name>`; Go-only tests end in `GoExtra`. Every test calls
  `checkNoGoroutineLeak(t)` first and closes its RepairManager. `go test -race -count=10 -run 'TestRepairRunner|TestRepairManager' ./internal/service` passes.
- **Existing `service` test helpers — reuse, never redeclare** (`grep -h '^func [a-z]' go/internal/service/*_test.go`;
  RGO-25 added `newRepairManagerForTest`, `newRepairRunnerFixture`, `repairRunnerAdaptiveFixture`,
  `repairRunnerAddSchedule`, `repairRunnerLogs`, `repairRunnerTestCurrentRunners`,
  `repairRunnerTimeUUIDs`, `generateRepairSegments`: reuse them). New helpers in this ticket
  take a `segments` or `hanging` prefix.
- No new dependencies.

## Decisions (builder's calls)

1. **Follow current Java, not the ticket text.** The ticket mentions "coalescing" in
   `startNextSegment` and the intensity delay in `repairSegment`; current Java has neither there
   (coalescing is `SegmentGenerator`'s, already ported in RGO-06; the delay is inside
   `SegmentRunner.Run`, Note from RGO-24). `getNoSegmentCoalescingTest` and
   `getSegmentCoalescingTest` test `SegmentGenerator` + `RepairRunService.buildReplicasToRangeMap`:
   port them as written (expect 11 and 6 segments) into `repair_runner_test.go`.
2. **Keep Java's quirks** (each with a one-line comment): the shuffle of free segments
   (`rand.Shuffle`); `potentialReplicas` declared outside the loop and accumulating across
   candidates; `failRepairDueToOutdatedSegment` called with no `return` after it when the
   replicas are empty; `nodesReadyForNewRepair(coordinator, segment, dcByNode, repairRunID)`
   receiving the **run id** as `segmentId` (the "postponed repair segment <runId> …" lastEvent);
   `repairProgress = segmentsDone / segmentsTotal` as float32 (NaN for 0/0, as Java).
3. **Signatures** (all unexported except where noted):

   ```go
   func (r *RepairRunner) startNextSegment(ctx context.Context) error
   func (r *RepairRunner) getNodeMetrics(node, localDc, nodeDc string) (string, func(ctx context.Context) (core.CompactionStats, error))
   func (r *RepairRunner) nodesReadyForNewRepair(ctx context.Context, coordinator management.CassandraManagementProxy, segment core.RepairSegment, dcByNode map[string]string, segmentID core.UUID) (bool, error)
   func (r *RepairRunner) getNodesInvolvedInSegment(dcByNode map[string]string) []string
   func (r *RepairRunner) repairSegment(ctx context.Context, segmentID core.UUID, segment core.Segment, segmentReplicas []string) (bool, error)
   func (r *RepairRunner) failRepairDueToOutdatedSegment(ctx context.Context, segmentID core.UUID, segment core.Segment) error // holds r.mu (Java synchronized)
   func (r *RepairRunner) detectAndHandleTopologyChange(ctx context.Context, segmentID core.UUID, segmentTokenRange core.Segment) bool // stub: false // TODO(RGO-27); Java catches everything inside it
   func (r *RepairRunner) filterPotentialCoordinatorsByDatacenters(ctx context.Context, datacenters []string, potentialCoordinators []string) ([]string, error)
   func (r *RepairRunner) getNodeDatacenterPair(ctx context.Context, node string) (node2, dc string, err error)
   func (r *RepairRunner) fixMissingRepairRunTables(ctx context.Context, run core.RepairRun, unit core.RepairUnit) (core.RepairRun, error)
   ```

   `clusterFacade.connect(cluster, replicas)` is `ConnectEndpoints(ctx, cluster, replicas)` (sort
   the set first so the order is deterministic). `EndpointSnitchInfoProxy.create(c).getDataCenter()`
   is `clusterFacade.SnitchInfo().GetDataCenterOfProxy(ctx, coordinator)`; an error there is
   treated as `dc == null` (`""`), and logged at Debug. `RepairUnitService.getTablesToRepair`
   for `fixMissingRepairRunTables`: use the merged RGO-21 method. `UpdateRepairRun(run,
   Optional.of(false))` is plain `UpdateRepairRun` (DAO comment).
4. **The run service is an interface.** `RepairRunner.repairRunService` becomes
   `repairRunService repairRunServiceForRunner`, an unexported interface in `repair_runner.go`
   holding `getDCsByNodeForRepairSegment(ctx, cluster, segment, keyspace, unit) (map[string]string, error)`;
   `*RepairRunService` satisfies it; `newRepairRunnerWithService` takes the interface (Java's
   test constructor takes a mock `RepairRunService`).
5. **Node metrics without a pool.** `nodesReadyForNewRepair` starts one goroutine per involved
   node running `getNodeMetrics`'s func, collects results in the original node order, and waits
   for all of them before deciding (Java waits on every future in order; no timeout in Java's
   `get()`, so none here beyond `ctx`). Java's "result absent" and "ExecutionException" branches
   merge: Go's `ListActiveCompactions` has no null result, so an error is Java's absent/failed
   result (Info `"Failed grabbing metrics from <node>"`), then the host is unchecked. Pending
   compactions: `stats.PendingCompactions != nil && *p > Config.MaxPendingCompactions`. The
   lastEvent text formats `pendingCompactions` as Java's `Optional` does: `Optional[<n>]`.
   `METRICS_GRABBER_EXECUTOR` is gone (concurrency-caps decision; comment).
6. **Segment submission.** `repairSegment` creates the SegmentRunner with
   `time.Duration(unit.Timeout) * time.Minute`, `run.Intensity`, `run.RepairParallelism`, and
   `r` as parent; then `done, err := r.appCtx.RepairManager.submitSegment(sr)`. Java's
   `addCallback(onSuccess → handleResult)` is a goroutine tracked by the manager that waits on
   `done` and calls `handleResult`, logging its error at Error. A `submitSegment` error and a
   `NewSegmentRunner` error log Error `"Executing SegmentRunner failed"` and return `true, nil`
   (Java catches `ReaperException` and still returns true). The incremental branch's random
   sleep (`ThreadLocalRandom.nextInt(10, 100) * 100` ms) goes through a package variable
   `incrementalCoordinatorSleep = func() time.Duration` so tests can zero it; it honours `ctx`.
   `tokenRangeToEndpoint` has no error in Go; Java's `catch RuntimeException` around it covers
   `filterPotentialCoordinatorsByDatacenters` errors: Warn `"Couldn't get token ranges from coordinator"`, return `true, nil`.
7. **Test hook for submission.** `RepairManager` gains an unexported field
   `submitSegmentHook func(*SegmentRunner) (<-chan struct{}, error)`; when non-nil,
   `submitSegment` calls it instead of starting the runner. Only tests set it (Java mocks
   `repairManager.submitSegment` returning a never-completing `SettableFuture`).
8. **RepairManager run lifecycle moved from RGO-30** (Java order and texts; `// Java:` markers):
   `ResumeRunningRepairRuns(ctx) error`, `abortAllRunningSegmentsWithNoLeader`,
   `resumeUnknownRunningRepairRuns`, `abortAllRunningSegmentsInKnownPausedRepairRuns`,
   `resumeUnknownPausedRepairRuns`, `abortSegmentsWithNoLeader`,
   `repairUnitIsNonSubrangeIncremental`, `abortSegmentsWithNoLeaderIncremental`,
   `abortSegmentsWithNoLeaderNonIncremental`, `abortSegments`, `StartRepairRun(ctx, run) (core.RepairRun, error)`,
   `startRunner`, `PauseRepairRun(ctx, run) (core.RepairRun, error)`,
   `AbortRepairRun(ctx, run) (core.RepairRun, error)` (counter
   `io.cassandrareaper.service.RepairManager.repairDone.ABORTED`).
   - Distributed branches dropped with `// dropped: distributed-only`: in the no-leader checks
     the condition reduces to "no runner for this run"; the incremental variant's leader list
     is empty (so every RUNNING/STARTED segment is orphaned); the non-incremental one uses
     `Storage.GetLockedSegmentsForRun`.
   - **Java's lock is reentrant, Go's mutex isn't.** `resumeUnknownRunningRepairRuns` holds the
     runners lock and calls `startRepairRun` → `startRunner`, which locks again. Use
     `startRunnerLocked` (caller holds `m.repairRunnersMu`) from inside locked sections and
     `startRunner` (locks) elsewhere; same for `StartRepairRun` (`startRepairRunLocked`).
   - `startRunner`'s `Preconditions.checkState` → `*IllegalStateError` with Java's message,
     returned (and the RGO-25 `addRunner` is reused or folded in). `NewRepairRunner` errors log
     Warn `"Failed to schedule repair for repair run #<id>"` as Java. Submitting the runner is a
     tracked goroutine running `runner.Run(m.ctx)`.
   - `updateRepairRun` returning false → `&core.ReaperError{Message: "failed updating repair run <id>"}`
     (`core.ReaperError` is the merged `ReaperException`).
   - RGO-30 keeps: `abortSegment(runId, segmentId)`, `updateRepairRunIntensity`,
     `countRepairRunnersForCluster`, the config change for `REAPER_REPAIR_RUN_THREADS`, the
     `RepairManagerTest` ports and the file-DB restart test.
9. **Ported test mechanics.**
   - Real SQLite store (`newTestContext`) where Java uses `MemoryStorageFacade`; Java's
     `Mockito.mock(CassandraStorageFacade)` setups for the two `getNodeMetrics` tests become the
     real store plus the minimum rows the constructor reads.
   - Java's `RepairManager.create(..., 1, MILLISECONDS, 1, ...)` → `NewRepairManager(ctx, facade,
     time.Millisecond, 1, dao)`; `t.Cleanup(m.Close)`.
   - `jmx.triggerRepair` answers → `FakeProxy.TriggerRepairFn` returning the next repair number
     and starting a goroutine that calls `p.Notify` START, SUCCESS, COMPLETE (with Java's 100 ms
     gaps in the hanging test, shortened to 10 ms).
   - `await().atMost(30, SECONDS)` → `testutil.Eventually(t, cond, 30*time.Second, ...)`.
   - `getNodeMetricsInLocalDcAvailabilityForRemoteDcNodeTest`: LOCAL availability; the facade is
     `newTestContext`'s spy on the real facade, so `ListActiveCompactions` for a node whose DC is
     not accessible returns an error: assert the func returns an error (Java: result absent) and
     `testFactory(t, ctx).CallCount("ConnectAny") == 0` (use the merged counting API).
   - `...ForLocalDcNodeTest`: `ListActiveCompactionsFn` returns pending 3; assert 3.
   - `testNonSubrangeIncrementalUsesBaseRangeReplicas`: fake `repairRunServiceForRunner` capturing
     segments (Java's answer); `submitSegmentHook` records and returns a never-closed channel;
     assert one captured segment with one token range equal to [0,100), `ListActiveCompactions`
     calls on exactly {127.0.0.1, 127.0.0.2}, and the hook called once (within 30 s).
   - `testTooManyPendingCompactions`, `testResumeRepair`, `testSubrangeIncrementalRepair`,
     `testHangingRepair`: Java's sequence of manager calls and assertions, unchanged. Java's
     comment says `testTooManyPendingCompactions` is flaky: if a step races, fix the cause
     (usually waiting on the wrong condition), never loosen the assertion.
10. **Cancellation after kill.** `failRepairDueToOutdatedSegment` holds `r.mu` and calls
    `maybeScheduleRetryOnError` and `killAndCleanupRunner` (neither takes `r.mu`). Writes Java
    makes after its interrupt (none in that method, but check `startNextSegment` after
    `endRepairRun`) use `context.WithoutCancel(ctx)` (Note from RGO-25).
11. **Fixes the tests demand** in RGO-23/24/25 code are in scope, each in its own commit with the
    reason. A fix that changes repair behavior compared with Java means the port was wrong: match
    Java.

## Review Focus

1. **Every node reports too many pending compactions**: no segment starts, the run stays
   RUNNING, lastEvent is the pending-compactions text, a retry is armed. Covered by
   `testTooManyPendingCompactions`; also assert the lastEvent text there.
2. **A node's metrics call errors with ALL vs LOCAL availability**: ALL → segment postponed with
   `"…couldn't get hosts metrics on <node>"`; LOCAL and a remote-DC node → segment allowed.
   `TestRepairRunner_nodesReadyMetricsErrorGoExtra` (table of both).
3. **Free segments exist but none has replicas** (`TokenRangeToEndpointFn` returns none):
   `failRepairDueToOutdatedSegment` sets the run ERROR with lastEvent
   `"No coordinators for range <segment>"`, counter `…repairDone.ERROR` = 1, runner removed.
   `TestRepairRunner_noCoordinatorsGoExtra`.
4. **Shutdown mid-run**: `RepairManager.Close` while a segment runs returns, cancels the
   SegmentRunner (segment postponed back to NOT_STARTED), no leak. `TestRepairManager_closeMidRunGoExtra`.
5. **Last segment completes**: `segmentsDone == segmentsTotal` → `endRepairRun`, no further
   retry armed. Covered by `testResumeRepair`; also assert `pendingRetries() == 0` after DONE.

---

### Task 1: Segment selection and node readiness

**Files:** `go/internal/service/repair_runner.go`, `repair_runner_test.go`,
`repair_manager.go` (Decision 7 hook only).

- [ ] **Step 1: Failing tests**: `isItOkToRepairTest` (all nine Java assertions; EACH stays a
  valid enum value in the test), `getNoSegmentCoalescingTest`, `getSegmentCoalescingTest`, both
  `getNodeMetrics…` tests, `testNonSubrangeIncrementalUsesBaseRangeReplicas`, Review Focus 2.
- [ ] **Step 2:** Implement Decisions 2–5 and 7 (`startNextSegment`, `getNodeMetrics`,
  `nodesReadyForNewRepair`, `getNodesInvolvedInSegment`; `repairSegment` may be a minimal version
  that submits, finished in Task 2).
- [ ] **Step 3:** Pass with `-race -count=10`.
- [ ] **Step 4:** Commit `go/service: port RepairRunner segment selection and node readiness (RGO-26)`.

### Task 2: repairSegment, coordinator filtering, outdated segments

- [ ] **Step 1: Failing tests**: Review Focus 3;
  `TestRepairRunner_filterPotentialCoordinatorsByDatacentersGoExtra` (dcs {dc2} keeps only dc2
  nodes; empty keeps all); `TestRepairRunner_fixMissingRepairRunTablesGoExtra`.
- [ ] **Step 2:** Implement Decisions 3, 6 (`repairSegment`, `failRepairDueToOutdatedSegment`
  with the `detectAndHandleTopologyChange` stub, `filterPotentialCoordinatorsByDatacenters`,
  `getNodeDatacenterPair`, `fixMissingRepairRunTables`).
- [ ] **Step 3:** Pass.
- [ ] **Step 4:** Commit `go/service: port RepairRunner.repairSegment and coordinator filtering (RGO-26)`.

### Task 3: RepairManager run lifecycle

**Files:** `go/internal/service/repair_manager.go`, `repair_manager_test.go`.

- [ ] **Step 1: Failing tests**: `TestRepairManager_startRepairRunGoExtra` (NOT_STARTED →
  RUNNING with start time and a runner; PAUSED → RUNNING, pause time cleared, no new runner;
  ERROR → RUNNING, end time cleared; DONE → error `"cannot start run with state: DONE"`);
  `TestRepairManager_resumeRunningRepairRunsGoExtra` (RUNNING run with a RUNNING segment and no
  runner → segment postponed to NOT_STARTED and a runner started; PAUSED run without a runner →
  runner added); `TestRepairManager_pauseAbortGoExtra` (states, times, ABORTED counter);
  `startRunner` twice → `*IllegalStateError`.
- [ ] **Step 2:** Implement Decision 8.
- [ ] **Step 3:** Pass with `-race -count=10`.
- [ ] **Step 4:** Commit `go/service: port the RepairManager run lifecycle for RepairRunner tests (RGO-26)`.

### Task 4: End-to-end runner tests

- [ ] **Step 1: Tests**: `testResumeRepair`, `testTooManyPendingCompactions`,
  `testSubrangeIncrementalRepair`, `TestRepairRunnerHanging_testHangingRepair`; Review Focus 1, 4, 5.
- [ ] **Step 2:** Fix what they find (Decision 11).
- [ ] **Step 3:** `go test -race -count=10 -run 'TestRepairRunner|TestRepairManager' ./internal/service`
  passes; `repair_runner_test.go` holds all 16 `RepairRunnerTest` cases
  (`grep -c '^func TestRepairRunner_[a-z]' go/internal/service/repair_runner_test.go` = 16).
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit `go/service: port the RepairRunner end-to-end tests (RGO-26)`.

### Task 5: Forward notes

- [ ] Add "Note from RGO-26" to RGO-27 (`detectAndHandleTopologyChange` stub; `failRepairDueToOutdatedSegment`
  already ported and holds `r.mu`, so code it calls must not lock `r.mu` or call
  `UpdateLastEvent`; `submitSegmentHook`), RGO-28/29 (`submitSegmentHook`, how the end-to-end
  tests drive `FakeProxy`), and RGO-30 (which RepairManager methods are already ported; the
  remaining scope). Commit `go/docs: forward notes from RGO-26 (RGO-26)`.

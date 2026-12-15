# RGO-28 Topology Change Failure Tests Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port all 36 cases of `RepairRunnerTopologyChangeFailureTest` (the ticket says 35; current Java has 36) against the RGO-27 topology
recovery code, fixing in RGO-27's code whatever they find.

**Architecture:** One new test file, `go/internal/service/repair_runner_topology_failure_test.go`,
in package `service`, calling the unexported RGO-27 functions directly (Java uses reflection).
Production changes only where a test proves the port wrong.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/storage` (`WithFaults`),
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-28-topology-failure-tests.md` (every "Note from" section,
especially RGO-27's: the Go names and signatures); README "Ported tests";
`go/internal/testutil/README.md` (Mockito → harness table).

Java source: `src/server/src/test/java/io/cassandrareaper/service/RepairRunnerTopologyChangeFailureTest.java`
(1879 lines); `service/RepairRunner.java` 931–1636 for reference.

Merged Go code to read first: `internal/service/repair_runner_topology.go` and its test file
(RGO-27), `repair_runner.go` (`newRepairRunnerWithService`, `repairRunServiceForRunner`,
`endRepairRun`, `updateRunSegmentCount`), `harness_test.go`, `internal/storage/faults.go`,
`internal/testutil/enginetest/facade.go`.

## Global Constraints

- **Branch.** `rgo-28-topology-failure-tests`, created from `go-rewrite`, with this plan
  committed. Commits `go/service: ... (RGO-28)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Test names: `TestRepairRunnerTopologyChangeFailure_<javaName>`, Java's inputs and assertions
  (assertion messages kept as `t.Errorf` texts). All 36 present:
  `grep -c '^func TestRepairRunnerTopologyChangeFailure_' go/internal/service/repair_runner_topology_failure_test.go` = 36.
- Every test calls `checkNoGoroutineLeak(t)` first.
  `go test -race -count=10 -run 'TestRepairRunnerTopologyChangeFailure' ./internal/service` passes.
- **Existing `service` test helpers — reuse, never redeclare** (`grep -h '^func [a-z]' go/internal/service/*_test.go`).
  New helpers take a `topologyFailure` prefix (Java's `createRepairRun` → `topologyFailureCreateRun`,
  `createRepairRunner` → `topologyFailureRunner`, `buildReplacementSegment`,
  `setUpLostRetire`, `createRepairRunWithSegments`, `createRepairRunnerWithEndRepairRunSupport`
  likewise). Java's `invoke*` reflection helpers disappear: call the functions.
- No new dependencies.

## Decisions (builder's calls)

0. **Merged RGO-27 API — use it, don't rebuild it** (see "Note from RGO-27" in the ticket).
   Reuse the helpers in `repair_runner_topology_test.go`: `topologyFixture`, `topologySegment`,
   `topologyRange`, `topologyTokens`, `topologyKeys`, `topologyReplicaService{fn: ...}` (Java's
   mocked `RepairRunService`; it also records requested segments), `topologyAllReplicas`,
   `topologySegments`, `topologyReplacements`, `topologySegmentState`, `topologyAssertAborted`,
   `topologyNodeMap`, `topologyStubNodes`, and the fault wrappers `topologyLostLWT`,
   `topologyMissingAfterWrite`, `topologyFailingGet`, `topologyFailingConditional`. Write a new
   helper only when none fits, and give it this ticket's prefix. Where a Java case asserts exactly
   what an RGO-27 `GoExtra` test already asserts, still port the Java case (the count must hold),
   but keep it short. A Java `getTokens` that throws `RuntimeException` becomes `GetTokensFn`
   returning an error; Go logs `"Reaper error computing replacement segments"` for it, so assert
   the empty result (or that text), not Java's "Runtime error" text.
1. **Fixture** (Java `setUp`): `newTestContext(t)`, cluster `"test_" + 12 letters`, seed
   127.0.0.1, unit on keyspace `test_keyspace`, table1, nodes .1–.3, full repair, timeout 30.
   `mockRepairRunService` → a test type implementing `repairRunServiceForRunner` with a
   settable func (default: returns an empty map, as a Mockito mock does); `mockClusterFacade`
   → `&enginetest.FakeClusterFacade{}` (unset methods answer zero values, as mocks do). The
   runner is built with `newRepairRunnerWithService(ctx, appCtx, runID, fakeFacade, dao, fakeService)`.
2. **Exceptions.** `when(facade.getTokens(any())).thenThrow(RuntimeException)` →
   `GetTokensFn` returning an error (Go's `GetTokens` returns one). A DAO `spy` + `doThrow` →
   `storage.WithFaults` with a wrapper type overriding one method to return an error (or panic,
   only where Java throws inside code that Go does not catch; prefer the error). Java's
   `mock(IStorageDao, delegatesTo(storage))` + `doReturn(spyDao)` is exactly `WithFaults`.
3. **Lost conditional update** (`setUpLostRetire`): the wrapper's
   `UpdateRepairSegmentStateConditional` first writes `concurrentState` to the stored original
   through the real DAO (`UpdateRepairSegmentUnsafe` or the conditional itself), then returns
   `false, nil`.
4. **`testRecoverySucceedsWithReadOnlyRingTokens_jmxProxy`**: the Java bug (sorting a read-only
   list) can't exist in Go, but the case still checks that recovery succeeds with unsorted ring
   tokens from the proxy. Port it with `GetTokensFn` returning an unsorted slice and assert the
   caller's slice is unchanged afterwards (Go's equivalent hazard: sorting the caller's slice in
   place). Name stays `..._jmxProxy`; comment why.
5. **`endRepairRun` cases** (`testEndRepairRunWritesCorrectSegmentCountAfterStaleClobber`):
   the runner needs `AppContext.RepairManager` (`newRepairManagerForTest`) and a nil or fake
   `SchedulingManager`; Java's stale clobber is a direct `UpdateRepairRun` with the old count
   before calling `endRepairRun`.
6. **When a test fails**: compare RGO-27's Go with Java line by line first. Fix the port (own
   commit `go/service: fix <what> found by <test> (RGO-28)`, listing it in the report); never
   change a Java assertion. If Java's own behavior would fail the assertion too, the test was
   ported wrong.

## Review Focus

1. **Error from the real DAO during replacement creation midway** (second `AddRepairSegments`
   fails): `detectAndHandleTopologyChange` returns false, the original stays NOT_STARTED, and
   the run segment count is unchanged. Covered by `testCreateMissingReplacementSegments_ExceptionHandling`
   and `testRunSegmentCountUnchangedWhenRecoveryFails`; assert both conditions there.
2. **Wrap-around replacement covering `MIN`** — covered by `_MultiRangeWithOneWrapping`; assert
   exact replacement ranges, not only counts.
3. **Lost LWT with the original deleted** (re-read not found): false, Warn "state is not found".
   `TestRepairRunnerTopologyChangeFailure_lostRetireNotFoundGoExtra`.
4. **Replacement already stored by a concurrent recovery** (idempotent path) with an
   `updateRunSegmentCount` that sees the right count: no write. Covered by
   `testRunSegmentCountIdempotentOnLostLwtPath`.
5. **`getDCsByNodeForRepairSegment` error** for one replacement: false, nothing stored. Covered by
   `_ReplacementHasNoCoordinators`'s sibling: add `TestRepairRunnerTopologyChangeFailure_replacementTopologyErrorGoExtra`.

---

### Task 1: Detection and computation failures

- [ ] **Step 1:** Port `testTopologyChangeDetection_SegmentNotFound`, `_NoReplacementSegments`,
  `_SingleReplacementUnchanged`, `_ReplacementHasNoCoordinators`, `_CoverageVerificationFails`,
  `_RetirementFails`, `_ExceptionDuringDetection`, `testComputeReplacementSegments_ExceptionHandling`,
  `testCreateMissingReplacementSegments_ExceptionHandling`, Review Focus 1 and 5, with the fixture
  (Decisions 1–2).
- [ ] **Step 2:** Run; fix per Decision 6.
- [ ] **Step 3:** Commit `go/service: port topology detection failure tests (RGO-28)`.

### Task 2: Coverage, ranges and retirement

- [ ] **Step 1:** Port `testVerifyCompleteCoverage_EmptyReplacements`, `_FirstSegmentMismatch`,
  `_LastSegmentMismatch`, `_GapBetweenSegments`, `testRetireOriginalSegment_ExceptionHandling`,
  `testIsTokenInRange_WrapAround`, `_NormalRange`, `testComputeReplacementSegments_MultipleNonWrapRanges`,
  `_MultiRangeWithOneWrapping`, `_SingleRangeNoRegression`,
  `testVerifyCompleteCoverage_MultipleRanges_CompleteCoverage`, `_MultipleRanges_OneRangeNotCovered`,
  `testRangesUnchanged_MultiRangeIdentical`, `_MultiRangeChanged`,
  `testCoalescedOriginalWithUnchangedBaseRange_OriginalNotReusedAsReplacement`,
  `testRecoverySucceedsWithReadOnlyRingTokens_jmxProxy` (Decision 4),
  `testVerifyCompleteCoverage_RejectsReplacementWithOriginalId`, `_RejectsMultiRangeReplacement`,
  `testReplacementSegmentsPersistReplicasFromTopology`, `testIncrementalRunSkipsTopologyRecovery`; Review Focus 2.
- [ ] **Step 2:** Run; fix per Decision 6.
- [ ] **Step 3:** Commit `go/service: port topology coverage and range tests (RGO-28)`.

### Task 3: Lost LWT and segment count

- [ ] **Step 1:** Port `testLostRetireLwt_ReReadDone_ReturnsTrue`, `_ReReadDone_RunNotAborted`,
  `_ReReadRunning_ReturnsFalse`, `testRunSegmentCountUpdatedAfterSuccessfulRecovery`,
  `testRunSegmentCountUnchangedWhenRecoveryFails`, `testRunSegmentCountIdempotentOnLostLwtPath`,
  `testEndRepairRunWritesCorrectSegmentCountAfterStaleClobber` (Decisions 3, 5); Review Focus 3, 4.
- [ ] **Step 2:** Run; fix per Decision 6.
- [ ] **Step 3:** The count check gives 36; `go test -race -count=10 -run 'TestRepairRunner' ./internal/service` passes.
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit `go/service: port lost-LWT and segment count topology tests (RGO-28)`.

### Task 4: Forward notes

- [ ] If anything found here changes RGO-29 (helpers worth sharing, fixes in RGO-27 code), add a
  "Note from RGO-28" to `go/docs/tickets/RGO-29-segment-splitting-tests.md`. Commit
  `go/docs: forward notes from RGO-28 (RGO-28)` (skip if there is nothing to forward, and say so
  in the report).

# RGO-29: Port RepairRunnerSegmentSplittingTest

**Estimate:** 1.5d · **Depends on:** RGO-27 · **Spec:** Verification → ported tests

## Scope
Port `src/server/src/test/java/io/cassandrareaper/service/RepairRunnerSegmentSplittingTest.java`
(1424 lines, 36 cases). The DAO-focused cases (`testDao*`, `testConditionalUpdateToDone_*`,
`testAddRepairSegments_IsAppendOnly`, `testBatchSegmentCreation`,
`testBatchCreateReplacementSegments_AllNew`, `testCreateReplacementSegments_SomeAlreadyExist`)
may already be done in RGO-10. Don't duplicate them; link to them.

**Done in RGO-10.** These eight cases are ported in `go/internal/storage/repair_segment_split_test.go`
as `TestRepairRunnerSegmentSplitting_<javaName>`: `testDaoFindsByTokenRange`,
`testDaoReturnsEmptyForNonExistentSegment`, `testDaoConditionalUpdateSucceedsWhenStateMatches`,
`testDaoConditionalUpdateFailsWhenStateDoesNotMatch`, `testAddRepairSegments_IsAppendOnly`,
`testBatchSegmentCreation`, `testConditionalUpdateToDone_Success` and
`testConditionalUpdateToDone_FailsWhenStateChanged`. Skip them here with
`t.Skip("ported in RGO-10: internal/storage/repair_segment_split_test.go")`.
`testBatchCreateReplacementSegments_AllNew` and `testCreateReplacementSegments_SomeAlreadyExist`
go through `RepairRunner` and are left to this ticket.

The remaining split and coverage cases: `testSimpleSegmentSplit`, `testNoSplitRequired`,
`testSingleBoundarySplit`, `testMultipleBoundariesSplit`, `testMissingRangeDetected`,
`testOverlappingRangesDetected`, `testEmptyReplacementSet`, `testWrongStartToken`,
`testWrongEndToken`, `testBoundaryAtStartToken`, `testBoundaryAtEndToken`,
`testCoverageVerification_SuccessPath`, `testZeroLengthSegment_Skipped`,
`testWrapAroundSplitWithOneInternalToken`, `testWrapAroundSplitWithMultipleTokensPreservesRingOrder`,
`testWrapAroundCoverageVerificationSucceeds`, `testWrapAroundCoverageVerificationFailsWithGap`,
`testLongMaxToMinBoundaryOrdering`, `testNormalRangeSplitStillWorks`,
`testWrapAroundCoverageVerificationHandlesAnyOrder`, `testRangesUnchanged_WrapAroundCoalescedSameSet`,
`testRangesUnchanged_DifferentRangeReturnsFalse`, `testVerifyCompleteCoverage_WrappingSubRangeNotDropped`,
`testVerifyCompleteCoverage_WrappingSubRangeWithGapStillFails`,
`testCreateMissingReplacementSegments_ThrowsWhenPostWriteFetchMissing`,
`testCreateMissingReplacementSegments_AllCreatedSuccessfully`.

## Acceptance criteria
- All cases pass, or are linked to the RGO-10 port.
- `testLongMaxToMinBoundaryOrdering` passes. It is the most likely place for a `big.Int` sign bug.

## Note from RGO-26

- `RepairManager.submitSegmentHook func(*SegmentRunner) (<-chan struct{}, error)`: set it to
  record SegmentRunners instead of running them (Java's mocked `repairManager.submitSegment`
  returning a `SettableFuture`); return a channel that never closes, the manager's `Close` ends
  the callback goroutine. `segmentsSubmitRecorder` in `repair_runner_test.go` does this.
- `newRepairRunnerWithService` takes a `repairRunServiceForRunner`, so a test can stand in for
  Java's mocked `RepairRunService` (see `segmentsReplicaService`).
- End-to-end runs (`TestRepairRunner_testResumeRepair` and others): `segmentsStubRing(t, ctx,
  pending, nodes...)` stubs replicas, datacenters (dc1), pending compactions and live nodes;
  `segmentsRepairs(t, ctx, gap, check, nodes...)` answers `TriggerRepair` and notifies START,
  SUCCESS, COMPLETE from a goroutine by calling the **captured handler** directly:
  `FakeProxy.Notify` finds no handler until `TriggerRepairFn` has returned. Use
  `newRepairManagerForTest(t, ctx, time.Millisecond)`, `resetSegmentRunners(t)` and
  `shortSleeps(t)`, and wait with `testutil.Eventually`.
- `incrementalCoordinatorSleep` (package variable) is the incremental branch's random sleep in
  `repairSegment`; `segmentsNoIncrementalSleep(t)` zeroes it.

## Note from RGO-27

- Code: `internal/service/repair_runner_topology.go` (its own port table at the top); the
  side-by-side checklist is at the end of `docs/plans/2026-12-15-rgo-27-repair-runner-topology.md`.
  Methods on `*RepairRunner`, call them directly from package `service` tests:
  - `detectAndHandleTopologyChange(ctx, segmentID core.UUID, segmentTokenRange core.Segment) bool`
  - `computeReplacementSegments(ctx, originalSegment core.RepairSegment, segmentTokenRange core.Segment) []core.RepairSegment`
  - `splitTokenRange(originalRange core.RingRange, sortedRingTokens []*big.Int, originalSegment core.RepairSegment) []core.RepairSegment`
  - `createMissingReplacementSegments(ctx, replacementSegments []core.RepairSegment, originalSegment core.RepairSegment) ([]core.RepairSegment, error)`
  - `findSegmentByRangeExcluding(ctx, replacement, originalSegment core.RepairSegment) (core.RepairSegment, bool, error)`
  - `retireOriginalSegment(ctx, originalSegment core.RepairSegment) bool`
  - `updateRunSegmentCount(ctx) error` and `failRepairDueToOutdatedSegment(ctx, segmentID, segment) error`
    (in `repair_runner.go`; the latter takes `r.mu` and aborts the run when recovery fails).

  Plain functions (Java instance methods that read no runner state): `rangesUnchanged(originalRanges
  []core.RingRange, replacementSegments []core.RepairSegment) bool`, `isTokenInRange(token, start,
  end *big.Int) bool`, `ringDistanceFromStart(token, start *big.Int) *big.Int`,
  `verifyCompleteCoverage(originalSegment core.RepairSegment, replacementSegments []core.RepairSegment) bool`,
  `verifyRangeCoverage(originalRange core.RingRange, replacementSegments []core.RepairSegment) bool`.
  `murmur3MinToken`/`murmur3MaxToken` are the Java constants. `mustBuildReplacement(r, replicas,
  unitID, runID)` builds a replacement as Java's builders do (no id: the zero UUID is Java's null).
- Errors: an error of `getDCsByNodeForRepairSegment` logs `"Reaper error detecting/handling
  topology change for segment #<id>"`; every other error inside the try block (storage, the
  missing-after-write `*IllegalStateError`) logs `"Unexpected runtime error detecting/handling
  topology change for segment #<id>"`; both answer false. A `GetTokens` error in
  `computeReplacementSegments` logs `"Reaper error computing replacement segments"` (Java's
  `ReaperException` catch); Go has no source for Java's `"Runtime error computing replacement
  segments"` branch, so a Java case throwing a RuntimeException from `getTokens` checks the
  "Reaper error" text in Go (or the empty result). Panics are not recovered here (`Run` does).
- Test helpers in `repair_runner_topology_test.go` (reuse, don't redeclare): `topologyRange(start,
  end int64)`, `topologyTokens(...int64)`, `topologySegment(t, id, runID, unitID, ranges...)`,
  `topologyKeys(segs)` (`"start:end"`, Java's key), `topologyReplicaService{fn: ...}` (Java's mocked
  `RepairRunService`; records requested segments), `topologyAllReplicas`, `topologyFixture(t, svc,
  tokens, unitOpts, ranges...)` (RUNNING run with one stored NOT_STARTED segment, ring tokens via
  `GetTokensFn`, runner registered in the manager; returns fixture, runner, stored segment),
  `topologySegments`, `topologyReplacements`, `topologySegmentState`, `topologyAssertAborted`,
  `topologyNodeMap`, `topologyStubNodes` (dc1, host ids, no pending compactions).
- Fault injection (README of `internal/testutil`): `storage.WithFaults(f.ctx.Storage,
  storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
  return wrapper{real} }})`. Existing wrappers: `topologyLostLWT` (conditional update moves the
  segment to RUNNING, then answers false: lost LWT, re-read RUNNING), `topologyMissingAfterWrite`
  (`AddRepairSegments` drops the write: missing-after-write), `topologyFailingGet`
  (`GetRepairSegment` errors), `topologyFailingConditional` (conditional update errors). For a lost
  LWT whose re-read is DONE, call `detectAndHandleTopologyChange` twice (see
  `TestRepairRunnerTopology_idempotentGoExtra`) or write a wrapper that sets DONE and answers false.
- Already covered as `GoExtra` (cite rather than duplicate when the Java case asserts the same):
  `TestRepairRunnerTopology_verifyCoverageGoExtra`, `_detectBranchesGoExtra`,
  `_createMissingReplacementSegmentsGoExtra`, `_retireLostGoExtra`, `_idempotentGoExtra`,
  `_splitWrapAroundGoExtra`, `_rangesUnchangedAbortsGoExtra`, `_replacementWithoutCoordinatorsGoExtra`.
- Java quirk kept: `splitTokenRange` on a range whose start equals its end (the whole ring) with
  other ring tokens drops the end token in `distinct()`, so the last piece is missing and coverage
  verification fails. Faithful to Java; don't "fix" it without a Java change.

## Note from RGO-28

- No production change: all 36 cases of `RepairRunnerTopologyChangeFailureTest` passed against the
  RGO-27 port (`internal/service/repair_runner_topology_failure_test.go`).
- **`storage.Faults` funcs run on every `RepairSegmentDao()` call**, so a wrapper built inside the
  func starts fresh each time. A wrapper that counts calls or flips state must keep it behind a
  pointer created outside the func: `topologyFailureCalls` (mutex-guarded `inc()`/`count()`) does
  this; see `topologyFailureSecondAddFails` (second `AddRepairSegments` fails) and
  `topologyFailureGoneAfterLostRetire` (lost LWT, then the original reads as not found).
- Java's setUp with mocked `RepairRunService` and `ClusterFacade` is `newTopologyFailureFixture(t)`:
  a bare `&enginetest.FakeClusterFacade{}` (`f.topologyFailureTokens(...)` stubs `GetTokens`), a
  `topologyReplicaService` answering an empty map until `f.topologyFailureTopology(m)` or `f.svc.fn`
  is set, and a RepairManager on the context. `f.topologyFailureRunner(t, runID)` and
  `f.topologyFailureRunnerWithDao` build the runner; `f.topologyFailureCreateRun`,
  `f.topologyFailureAddSegment`, `f.topologyFailureSetUpLostRetire` (Java's `setUpLostRetire`,
  wrapper `topologyFailureLostRetire`) and `topologyFailureCountingRunDao` (counts
  `UpdateRepairRun`) are reusable from package `service` tests.
- Count the ported Java names with `grep -c '^func Test<Class>_test'`: GoExtra tests sharing the
  class prefix otherwise inflate the count.

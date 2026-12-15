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

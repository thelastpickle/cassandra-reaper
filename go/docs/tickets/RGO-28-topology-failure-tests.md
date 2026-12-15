# RGO-28: Port RepairRunnerTopologyChangeFailureTest

**Estimate:** 2d · **Depends on:** RGO-27 · **Spec:** Verification → ported tests

## Scope
Port `src/server/src/test/java/io/cassandrareaper/service/RepairRunnerTopologyChangeFailureTest.java`
(1879 lines, 35 cases). It is listed in the spec's intent (all kept engine behavior), though not
named there:

`testTopologyChangeDetection_SegmentNotFound`, `_NoReplacementSegments`, `_SingleReplacementUnchanged`,
`_ReplacementHasNoCoordinators`, `_CoverageVerificationFails`, `_RetirementFails`,
`_ExceptionDuringDetection`, `testComputeReplacementSegments_ExceptionHandling`,
`testCreateMissingReplacementSegments_ExceptionHandling`, `testVerifyCompleteCoverage_EmptyReplacements`,
`_FirstSegmentMismatch`, `_LastSegmentMismatch`, `_GapBetweenSegments`,
`testRetireOriginalSegment_ExceptionHandling`, `testIsTokenInRange_WrapAround`, `_NormalRange`,
`testComputeReplacementSegments_MultipleNonWrapRanges`, `_MultiRangeWithOneWrapping`,
`_SingleRangeNoRegression`, `testVerifyCompleteCoverage_MultipleRanges_CompleteCoverage`,
`_MultipleRanges_OneRangeNotCovered`, `testRangesUnchanged_MultiRangeIdentical`, `_MultiRangeChanged`,
`testCoalescedOriginalWithUnchangedBaseRange_OriginalNotReusedAsReplacement`,
`testRecoverySucceedsWithReadOnlyRingTokens_jmxProxy` (port it against the fake proxy, since the
behavior isn't JMX-specific; skip only if it truly is), `testVerifyCompleteCoverage_RejectsReplacementWithOriginalId`,
`_RejectsMultiRangeReplacement`, `testReplacementSegmentsPersistReplicasFromTopology`,
`testIncrementalRunSkipsTopologyRecovery`, `testLostRetireLwt_ReReadDone_ReturnsTrue`,
`_ReReadDone_RunNotAborted`, `_ReReadRunning_ReturnsFalse`, `testRunSegmentCountUpdatedAfterSuccessfulRecovery`,
`testRunSegmentCountUnchangedWhenRecoveryFails`, `testRunSegmentCountIdempotentOnLostLwtPath`,
`testEndRepairRunWritesCorrectSegmentCountAfterStaleClobber`.

Java tests call private methods by reflection. In Go, the test lives in package `service` and
calls the unexported methods directly. Exception injection uses the storage fault wrapper from RGO-20.

## Acceptance criteria
- 35/35 pass, or are skipped with a reason the reviewer accepted.
- Any bug found in RGO-27 is fixed there, and the fix is mentioned in this PR.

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

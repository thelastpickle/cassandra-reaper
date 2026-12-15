# RGO-29 Segment Splitting Tests Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port the 36 cases of `RepairRunnerSegmentSplittingTest`: 28 against the RGO-27
splitting and coverage code, and 8 skipped with a link to their RGO-10 port.

**Architecture:** One new test file, `go/internal/service/repair_runner_segment_splitting_test.go`,
in package `service`, calling RGO-27's unexported functions directly. Production changes only
where a test proves the port wrong.

**Tech Stack:** Go 1.26 stdlib (`math/big`); `internal/service`, `internal/storage`
(`WithFaults`), `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-29-segment-splitting-tests.md` (its "Done in RGO-10" list and every
"Note from" section, especially RGO-27's and RGO-28's); README "Ported tests".

Java source: `src/server/src/test/java/io/cassandrareaper/service/RepairRunnerSegmentSplittingTest.java`
(1424 lines).

Merged Go code to read first: `internal/service/repair_runner_topology.go`,
`repair_runner_topology_test.go`, `repair_runner_topology_failure_test.go` (RGO-28 helpers),
`internal/storage/repair_segment_split_test.go` (the RGO-10 ports), `internal/storage/faults.go`.

## Global Constraints

- **Branch.** `rgo-29-segment-splitting-tests`, created from `go-rewrite`, with this plan
  committed. Commits `go/service: ... (RGO-29)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Test names `TestRepairRunnerSegmentSplitting_<javaName>` — but the eight RGO-10 cases already
  use that name in package `storage`; Go test names are per package, so the same names in
  package `service` are allowed. Those eight call
  `t.Skip("ported in RGO-10: internal/storage/repair_segment_split_test.go")`.
  All 36 present: `grep -c '^func TestRepairRunnerSegmentSplitting_test' go/internal/service/repair_runner_segment_splitting_test.go` = 36
  (Java names all start with `test`; `GoExtra` tests use lower-case names that don't, so they aren't counted).
- Java's inputs and assertions; every test calls `checkNoGoroutineLeak(t)` first;
  `go test -race -count=10 -run 'TestRepairRunnerSegmentSplitting' ./internal/service` passes.
- **Existing `service` test helpers — reuse, never redeclare** (`grep -h '^func [a-z]' go/internal/service/*_test.go`;
  RGO-28 added `topologyFailure…` helpers: reuse where they fit). New helpers take a
  `splitting` prefix (Java `createSegment` → `splittingSegment`, `createRepairRun` →
  `splittingCreateRun`, `buildSegmentForRun` → `splittingSegmentForRun`).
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
0b. **From RGO-28** (read its "Note from RGO-28"): reuse `newTopologyFailureFixture`,
   `topologyFailureRunner`, `topologyFailureRunnerWithDao` and the other `topologyFailure…`
   helpers. `storage.Faults` wrap funcs run on **every** `RepairSegmentDao()` call, so a wrapper
   built inside one starts fresh each time: keep any counter or state in a struct shared from
   outside (RGO-28's `topologyFailureCalls` pattern).
1. **Fixture** (Java `setUp`): as RGO-28's (`newTestContext`, cluster, unit), plus Java's
   bootstrap run with no segments, and `runner` built with `newRepairRunnerWithService` on a
   `FakeClusterFacade{}` and a fake run service. Plain functions from RGO-27
   (`verifyCompleteCoverage`, `rangesUnchanged`, `isTokenInRange`, `ringDistanceFromStart`)
   need no runner.
2. **Big numbers.** Java builds tokens with `BigInteger.valueOf(long)` and
   `Long.MIN_VALUE/MAX_VALUE`; use `big.NewInt` and `math.MinInt64/MaxInt64`. Compare with
   `Cmp`, never `==` on pointers. `testLongMaxToMinBoundaryOrdering` is the acceptance
   criterion: assert Java's exact order of replacement ranges.
3. **`testCreateMissingReplacementSegments_ThrowsWhenPostWriteFetchMissing`**: Java swaps the
   runner's context by reflection for one whose segment DAO's `addRepairSegments` is a no-op.
   Go: `storage.WithFaults` on the test's store with a wrapper whose `AddRepairSegments` returns
   nil without writing (and whose lookups go to the real DAO, which then finds nothing). Assert
   `*IllegalStateError` with Java's message `"Replacement segment for range [1, 10) was not found after creation"`.
   If RGO-27's `findSegmentByRangeExcluding` reads a different DAO method than Java's
   `getRepairSegmentsForRun`, follow the Go code's reads, not Java's stubbed
   `getRepairSegmentByTokenRange` (Java's stub there is incidental).
4. **`testBatchCreateReplacementSegments_AllNew`, `testCreateReplacementSegments_SomeAlreadyExist`**
   go through `createMissingReplacementSegments` with the real store.
5. **When a test fails**: compare RGO-27's Go with Java line by line; fix the port in its own
   commit `go/service: fix <what> found by <test> (RGO-29)`; never change a Java assertion.

## Review Focus

1. **Ring tokens equal to the range's start or end** (`testBoundaryAtStartToken`,
   `_AtEndToken`): no zero-length replacement. Assert exact ranges.
2. **Duplicate ring tokens** in the facade's answer: deduplicated, no zero-length replacement.
   `TestRepairRunnerSegmentSplitting_duplicateRingTokensGoExtra`.
3. **Full-ring wrap `[x, x)`** (start == end): Java's `isTokenInRange` takes the wrap branch, so
   every other token splits it. `TestRepairRunnerSegmentSplitting_fullRingGoExtra` pins Java's
   result (compute it from the Java code by hand in the test comment).
4. **Coverage given replacements in any order** — covered by
   `testWrapAroundCoverageVerificationHandlesAnyOrder`.
5. **Original segment present in the run with the same range as a replacement** — covered by
   RGO-28's `testCoalescedOriginalWithUnchangedBaseRange_…`; nothing new here.

---

### Task 1: Split and coverage cases

- [ ] **Step 1:** Port `testSimpleSegmentSplit`, `testNoSplitRequired`, `testSingleBoundarySplit`,
  `testMultipleBoundariesSplit`, `testMissingRangeDetected`, `testOverlappingRangesDetected`,
  `testEmptyReplacementSet`, `testWrongStartToken`, `testWrongEndToken`, `testBoundaryAtStartToken`,
  `testBoundaryAtEndToken`, `testCoverageVerification_SuccessPath`, `testZeroLengthSegment_Skipped`,
  and the eight RGO-10 skips; Review Focus 1–2.
- [ ] **Step 2:** Run; fix per Decision 5.
- [ ] **Step 3:** Commit `go/service: port segment split and coverage tests (RGO-29)`.

### Task 2: Wrap-around, ranges and replacement creation

- [ ] **Step 1:** Port `testWrapAroundSplitWithOneInternalToken`,
  `testWrapAroundSplitWithMultipleTokensPreservesRingOrder`, `testWrapAroundCoverageVerificationSucceeds`,
  `testWrapAroundCoverageVerificationFailsWithGap`, `testLongMaxToMinBoundaryOrdering`,
  `testNormalRangeSplitStillWorks`, `testWrapAroundCoverageVerificationHandlesAnyOrder`,
  `testRangesUnchanged_WrapAroundCoalescedSameSet`, `testRangesUnchanged_DifferentRangeReturnsFalse`,
  `testVerifyCompleteCoverage_WrappingSubRangeNotDropped`,
  `testVerifyCompleteCoverage_WrappingSubRangeWithGapStillFails`,
  `testCreateMissingReplacementSegments_ThrowsWhenPostWriteFetchMissing` (Decision 3),
  `testCreateMissingReplacementSegments_AllCreatedSuccessfully`,
  `testBatchCreateReplacementSegments_AllNew`, `testCreateReplacementSegments_SomeAlreadyExist`
  (Decision 4); Review Focus 3.
- [ ] **Step 2:** Run; fix per Decision 5.
- [ ] **Step 3:** The count check (`_test` prefix) gives 36; `go test -race -count=10 -run 'TestRepairRunner' ./internal/service` passes.
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit `go/service: port wrap-around and replacement creation splitting tests (RGO-29)`.

### Task 3: Forward notes

- [ ] If anything found here changes a later ticket (RGO-30 onward), add a "Note from RGO-29"
  there and commit `go/docs: forward notes from RGO-29 (RGO-29)`; otherwise say so in the report.

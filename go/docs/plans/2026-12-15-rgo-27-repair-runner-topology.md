# RGO-27 RepairRunner Topology Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port the topology-change recovery of `RepairRunner` (split a segment whose range lost
its coordinators along the current ring tokens, create the replacements, verify coverage, retire
the original) and the active `RepairRunnerTopologyChangeTest` cases.

**Architecture:** `internal/service/repair_runner.go` replaces RGO-26's
`detectAndHandleTopologyChange` stub with `RepairRunner.java` lines 992–1636, line for line.
Put the methods in a new file `internal/service/repair_runner_topology.go` (same type, same
package) so reviewers can diff it against the Java block. Tests go in
`repair_runner_topology_test.go`.

**Tech Stack:** Go 1.26 stdlib (`math/big`, `slices`); `internal/service`, `internal/storage`,
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-27-repair-runner-topology.md` (every "Note from" section,
including RGO-25's and RGO-26's); README "Porting rules" and "Ported tests".

Java sources: `service/RepairRunner.java` (931–1636), `service/RepairRunnerTopologyChangeTest.java`
(all six `@Test` methods), `RepairRunnerTest.testDontFailRepairAfterTopologyChange`,
`RepairRunnerHangingTest.testDontFailRepairAfterTopologyChangeIncrementalRepair` (both `@Ignore`).

Merged Go code to read first: `internal/service/repair_runner.go` (RGO-25/26: `updateRunSegmentCount`,
`failRepairDueToOutdatedSegment`, the stub, `repairRunServiceForRunner`, `r.mu`),
`repair_manager.go` (`ResumeRunningRepairRuns`, `submitSegmentHook`), `repair_runner_test.go`
(end-to-end test mechanics from RGO-26), `internal/core/ring_range.go`, `segment.go`,
`repair_segment.go`, `internal/storage/repair_segment_dao.go`
(`UpdateRepairSegmentStateConditional`, `GetRepairSegmentsForRun` order, `AddRepairSegments`),
`internal/testutil/enginetest/rings.go` (`FourNodeClusterAfterBootstrap`).

## Global Constraints

- **Branch.** `rgo-27-repair-runner-topology`, created from `go-rewrite`, with this plan
  committed. Commits `go/service: ... (RGO-27)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1, strictly: each of the 14 methods has `// Java: RepairRunner.<name>`, the same
  branches in the same order and Java's log texts. Keep "LWT" names and comments; add one
  comment: on SQLite the conditional update (`UpdateRepairSegmentStateConditional`) is the LWT's
  equivalent, and the lost-LWT path applies when it returns false.
- Tests: `TestRepairRunnerTopologyChange_<javaName>`; Go-only tests end in `GoExtra`. Every test
  calls `checkNoGoroutineLeak(t)` first. `go test -race -count=10 -run 'TestRepairRunner' ./internal/service` passes.
- **Existing `service` test helpers — reuse, never redeclare** (`grep -h '^func [a-z]' go/internal/service/*_test.go`).
  RGO-25/26 helpers to reuse: `newRepairManagerForTest`, `newRepairRunnerFixture`,
  `repairRunnerLogs`, `segmentsStubRing`, `segmentsRepairs`, `segmentsBusyCluster`,
  `segmentsNoIncrementalSleep`, `segmentsSubmitRecorder`, `segmentsResumeFixture`,
  `segmentsRunState`, `segmentsSetRunning`. New helpers take a `topology` prefix.
- lastEvent and logs print a segment with the merged `segmentString(segment)` (RGO-26), so
  expected texts look like `"No coordinators for range [(0,100]]"`.
- The two Java tests RGO-26's note calls unowned are `@Ignore`d in Java: they get `t.Skip`
  ports here (Decision 7), not live ones.
- No new dependencies.

## Decisions (builder's calls)

1. **Signatures** (the RGO-26 stub keeps its signature):

   ```go
   func (r *RepairRunner) detectAndHandleTopologyChange(ctx context.Context, segmentID core.UUID, segmentTokenRange core.Segment) bool
   func (r *RepairRunner) computeReplacementSegments(ctx context.Context, originalSegment core.RepairSegment, segmentTokenRange core.Segment) []core.RepairSegment
   func (r *RepairRunner) splitTokenRange(originalRange core.RingRange, sortedRingTokens []*big.Int, originalSegment core.RepairSegment) []core.RepairSegment
   func rangesUnchanged(originalRanges []core.RingRange, replacementSegments []core.RepairSegment) bool
   func isTokenInRange(token, start, end *big.Int) bool
   func ringDistanceFromStart(token, start *big.Int) *big.Int
   func (r *RepairRunner) createMissingReplacementSegments(ctx context.Context, replacementSegments []core.RepairSegment, originalSegment core.RepairSegment) ([]core.RepairSegment, error)
   func (r *RepairRunner) findSegmentByRangeExcluding(ctx context.Context, replacement, originalSegment core.RepairSegment) (core.RepairSegment, bool, error)
   func verifyCompleteCoverage(originalSegment core.RepairSegment, replacementSegments []core.RepairSegment) bool
   func verifyRangeCoverage(originalRange core.RingRange, replacementSegments []core.RepairSegment) bool
   func (r *RepairRunner) retireOriginalSegment(ctx context.Context, originalSegment core.RepairSegment) bool
   ```

   Java's instance methods that read no runner state become plain functions (RGO-28/29 call them
   directly). `murmur3MinToken`/`murmur3MaxToken` are package `*big.Int` values of
   `math.MinInt64`/`math.MaxInt64`, never mutated (copy before arithmetic: `new(big.Int).Sub(...)`).
   `updateRunSegmentCount` and `failRepairDueToOutdatedSegment` already exist (RGO-25/26):
   check them against Java lines 931–991 and 1575–1605 and fix any drift.
2. **Big-integer arithmetic.** Java's code here uses only `compareTo`, `subtract`, `add` and
   `equals`: no `mod`/`rem`, so the ticket's modulo warning does not apply to these methods.
   Every comparison is `Cmp`, every equality `Cmp(...) == 0` (never pointer equality).
   `distinct()` keeps the first occurrence in order; `sort` is stable (`slices.SortStableFunc`,
   Java's `List.sort` is stable) by `ringDistanceFromStart`.
3. **Errors and Java's catches.** `detectAndHandleTopologyChange` returns only a bool, as Java's
   catches everything inside it. Java's only `ReaperException` source inside it is
   `repairRunService.getDCsByNodeForRepairSegment`: an error from it logs Error
   `"Reaper error detecting/handling topology change for segment #<id>"`; any other error
   (storage, `createMissingReplacementSegments`'s missing-after-write) logs Error
   `"Unexpected runtime error detecting/handling topology change for segment #<id>"`; both return
   false. `computeReplacementSegments`: a `GetTokens` error logs `"Reaper error computing replacement segments"`
   and returns what it has (empty). `createMissingReplacementSegments`'s
   `IllegalStateException` is `&IllegalStateError{"Replacement segment for range [<s>, <e>) was not found after creation"}`.
   `retireOriginalSegment`: a DAO error logs `"Runtime error retiring original segment #<id>"`
   and returns false. A **panic** is not recovered in these methods (`Run` already recovers).
4. **Replacement builders.** A replacement is
   `core.NewRepairSegmentBuilder(core.NewSegmentBuilder().WithTokenRange(r).Build(), unitID).WithRunID(runID).WithState(NotStarted)`;
   validated ones carry `WithReplicas(replacementTopology)` on the Segment. Replacements have no
   id until stored (Java `getId() == null`): `verifyCompleteCoverage`'s self-id check skips
   zero ids (`IsZero`). Store with `AddRepairSegments(ctx, builders, runID)`, one builder per
   call, as Java.
5. **`findSegmentByRangeExcluding`** returns the first match in `GetRepairSegmentsForRun`'s
   order. Java's in-memory order is insertion order; check the Go DAO's `ORDER BY` and note it
   in a comment (any order is correct as long as at most one non-original segment matches a
   range, which `createMissingReplacementSegments` guarantees).
6. **Locking.** `failRepairDueToOutdatedSegment` holds `r.mu` while calling
   `detectAndHandleTopologyChange`; nothing in this file may take `r.mu` or call
   `UpdateLastEvent`. `updateRunSegmentCount` doesn't lock (Java's isn't synchronized).
7. **Tests.**
   - `testFailRepairAfterAdditiveChangeInTopology`: Java's flow through `ResumeRunningRepairRuns`;
     the run reaches ERROR within 20 s; the schedule's next activation moved to between
     `initial+1h` and `initial+1h+1m`. Use Java's `new ReaperApplicationConfiguration()` values
     for `ScheduleRetryOnError` and `ScheduleRetryDelay` (read them in
     `ReaperApplicationConfiguration.java`; set them on the test config if
     `enginetest.TestConfig()` differs). The test reads real time for activation: give the
     context `testutil.RealClock{}` or advance the fake clock consistently; say which in a comment.
   - `testCoalescedSegmentBaseUnchangedSecondRangeSplit_topologyRecoveryRunsAndCoversAllRanges`:
     not named by the ticket but active in current Java; port it (Java's mock facade becomes
     `FakeClusterFacade` with `GetTokensFn`, `GetRangeToEndpointMapFn`, `TokenRangeToEndpointFn`).
     Original DONE, exactly three replacements `{100:200, 0:50, 50:100}`, each single-range.
   - The four `@Ignore`d methods of `RepairRunnerTopologyChangeTest`,
     `RepairRunnerTest.testDontFailRepairAfterTopologyChange` and
     `RepairRunnerHangingTest.testDontFailRepairAfterTopologyChangeIncrementalRepair` become
     tests that call `t.Skip("@Ignore in Java: <Java's TODO comment or 'no reason given'>")`,
     so the list of skipped cases stays visible.
8. **Fixes the tests demand** in RGO-25/26 code are in scope, each in its own commit with the
   reason; Java's behavior wins.

## Review Focus

1. **Wrap-around range split at the ring's minimum** (`[9e18, -9e18)` with a ring token at
   `math.MinInt64`): the replacements keep ring order and coverage verifies.
   `TestRepairRunnerTopology_splitWrapAroundGoExtra` (exact replacement ranges).
2. **Range unchanged by the new ring** (single and coalesced): no replacements stored, the run
   is aborted with `"No coordinators for range …"`. `TestRepairRunnerTopology_rangesUnchangedAbortsGoExtra`.
3. **A replacement with no coordinators**: nothing stored, original untouched, run aborted.
   `TestRepairRunnerTopology_replacementWithoutCoordinatorsGoExtra`.
4. **Recovery run twice for the same segment** (idempotency): the second call reuses the stored
   replacements (no duplicates) and the original is retired once. `TestRepairRunnerTopology_idempotentGoExtra`.
5. **Original no longer NOT_STARTED at retirement** (conditional update false, re-read RUNNING):
   returns false, replacements stay, run aborted. `TestRepairRunnerTopology_retireLostGoExtra`
   (fault-wrap `UpdateRepairSegmentStateConditional` per the harness README).

---

### Task 1: Ring arithmetic and splitting

**Files:** Create `go/internal/service/repair_runner_topology.go`, `repair_runner_topology_test.go`.

- [ ] **Step 1: Failing tests**: table tests for `isTokenInRange` (normal, wrap-around, bounds
  exclusive), `ringDistanceFromStart` (token ≥ start; token < start →
  `(token - MIN) + (MAX - start) + 1`), `splitTokenRange` (no internal token → one replacement;
  two internal tokens → three, ordered; zero-length skipped), `rangesUnchanged`; Review Focus 1.
- [ ] **Step 2:** Implement `isTokenInRange`, `ringDistanceFromStart`, `splitTokenRange`,
  `rangesUnchanged`, `computeReplacementSegments` (Decisions 1–4).
- [ ] **Step 3:** Pass.
- [ ] **Step 4:** Commit `go/service: port RepairRunner ring splitting for topology recovery (RGO-27)`.

### Task 2: Create, verify, retire, detect

- [ ] **Step 1: Failing tests**: `verifyCompleteCoverage` / `verifyRangeCoverage` tables (empty,
  first mismatch, last mismatch, gap, multi-range complete, original id present, multi-range
  replacement); `createMissingReplacementSegments` (all new; one existing reused; original
  excluded); Review Focus 2–5.
- [ ] **Step 2:** Implement the remaining methods and replace the stub (Decisions 3–6).
- [ ] **Step 3:** Pass with `-race -count=10`.
- [ ] **Step 4:** Commit `go/service: port RepairRunner topology change detection and recovery (RGO-27)`.

### Task 3: Ported topology tests

- [ ] **Step 1: Tests**: Decision 7 (two active ports, six skips).
- [ ] **Step 2:** Fix what they find (Decision 8).
- [ ] **Step 3:** `go test -race -count=10 -run 'TestRepairRunner' ./internal/service` passes.
- [ ] **Step 4:** Side-by-side checklist: append to this plan a table of the 14 methods (Java
  lines → Go function, "branches match: yes", notes), the ticket's acceptance criterion.
- [ ] **Step 5:** `make lint test build` in `go/` passes.
- [ ] **Step 6:** Commit `go/service: port RepairRunnerTopologyChangeTest (RGO-27)`.

### Task 4: Forward notes

- [ ] Add "Note from RGO-27" to RGO-28 and RGO-29: the Go names and signatures of the 14
  methods (plain functions vs methods), the test helpers to reuse, and how to inject faults
  (lost conditional update, missing-after-write). Commit `go/docs: forward notes from RGO-27 (RGO-27)`.

---

## Side-by-side review checklist (acceptance criterion)

Java: `src/server/src/main/java/io/cassandrareaper/service/RepairRunner.java`. Go:
`go/internal/service/repair_runner_topology.go` unless noted. Every Go member carries a
`// Java: RepairRunner.<name>` marker.

| # | Java member (lines) | Go | Branches match | Notes |
|---|---|---|---|---|
| 1 | `failRepairDueToOutdatedSegment` (931–991) | `(*RepairRunner).failRepairDueToOutdatedSegment` in `repair_runner.go` | yes | RGO-26's port, checked: no drift. Holds `r.mu` (Java `synchronized`). Java's `catch (RuntimeException)` around the detect call has no Go source: `detectAndHandleTopologyChange` returns only a bool. Java reads the run twice; Go once (same value under `r.mu`). |
| 2 | `detectAndHandleTopologyChange` (992–1148) | `detectAndHandleTopologyChange` + `detectAndHandleTopologyChangeTry` | yes | The try block is its own func. An error of `getDCsByNodeForRepairSegment` (`replicaLookupError`) takes the `ReaperException` branch, every other error the `RuntimeException` branch; both log Java's text and return false. The "lost LWT" re-read is kept; on SQLite it follows `UpdateRepairSegmentStateConditional` returning false. |
| 3 | `computeReplacementSegments` (1149–1198) | `computeReplacementSegments` | yes | A `GetTokens` error is the `ReaperException` catch. Java's `RuntimeException` catch has no Go error source (builder errors panic; unreachable for a stored segment). |
| 4 | `splitTokenRange` (1199–1272) | `splitTokenRange` | yes | `distinct()` keeps the first occurrence (by `Cmp`); `List.sort` → `slices.SortStableFunc`. Builders through `mustBuildReplacement`. |
| 5 | `rangesUnchanged` (1273–1293) | `rangesUnchanged` (plain function) | yes | Sets of `"start:end"` strings. |
| 6 | `MURMUR3_MIN_TOKEN`, `MURMUR3_MAX_TOKEN` (1295–1296) | `murmur3MinToken`, `murmur3MaxToken` | n/a | Never written to; arithmetic goes into new `big.Int`s. |
| 7 | `isTokenInRange` (1299–1307) | `isTokenInRange` (plain function) | yes | |
| 8 | `ringDistanceFromStart` (1317–1328) | `ringDistanceFromStart` (plain function) | yes | Only `Sub`/`Add`/`Cmp`, as Java: no `mod`/`rem`. |
| 9 | `createMissingReplacementSegments` (1347–1395) | `createMissingReplacementSegments` | yes | Returns `error`; Java's `IllegalStateException` is `*IllegalStateError` with Java's message. One builder per `AddRepairSegments` call. |
| 10 | `findSegmentByRangeExcluding` (1402–1414) | `findSegmentByRangeExcluding` | yes | First match in `GetRepairSegmentsForRun` order (no `ORDER BY`; commented). |
| 11 | `verifyCompleteCoverage` (1438–1499) | `verifyCompleteCoverage` (plain function) | yes | A zero id is Java's null id (skipped by the self-id check, printed `null`). |
| 12 | `verifyRangeCoverage` (1509–1566) | `verifyRangeCoverage` (plain function) | yes | Stable sort of a copy by ring distance. |
| 13 | `updateRunSegmentCount` (1575–1598) | `(*RepairRunner).updateRunSegmentCount` in `repair_runner.go` | yes | RGO-25's port, checked: no drift. Go's run DAO has one `UpdateRepairRun`; Java's `Optional.of(false)` is ignored by its Memory DAO too. |
| 14 | `retireOriginalSegment` (1606–1635) | `retireOriginalSegment` | yes | A DAO error is the `RuntimeException` catch. |

Tests: `repair_runner_topology_test.go`. Two active Java ports
(`testFailRepairAfterAdditiveChangeInTopology`,
`testCoalescedSegmentBaseUnchangedSecondRangeSplit_topologyRecoveryRunsAndCoversAllRanges`), six
`t.Skip` ports of `@Ignore`d Java tests, and `GoExtra` tests for Review Focus 1–5 and every
error branch.

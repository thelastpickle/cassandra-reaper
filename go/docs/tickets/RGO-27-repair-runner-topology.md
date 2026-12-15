# RGO-27: RepairRunner, topology change detection and recovery

**Estimate:** 2d · **Depends on:** RGO-26 · **Spec:** Anti-goals ("how ... topology changes are handled")

## Why
This is the newest and most intricate part of the Java engine. It splits and replaces segments
when the ring changes under a running repair. A mistake here leaves ranges unrepaired, or
repairs them twice.

## Scope
Part 3 of `service/RepairRunner.java`, lines 931–1636. Translate line for line:
- `failRepairDueToOutdatedSegment(segmentId, segment)` (synchronized: use the runner's mutex)
- `detectAndHandleTopologyChange(segmentId, segmentTokenRange)`
- `computeReplacementSegments`, `splitTokenRange`, `rangesUnchanged`, `isTokenInRange`,
  `ringDistanceFromStart` (wrap-around arithmetic on `*big.Int`: check the modulo sign
  semantics, since Java `BigInteger.mod` is always non-negative while Go `big.Int.Mod` is
  Euclidean. Same for `Rem`: compare carefully)
- `createMissingReplacementSegments`, `findSegmentByRangeExcluding`
- `verifyCompleteCoverage`, `verifyRangeCoverage`
- `updateRunSegmentCount`, `retireOriginalSegment` (conditional update through RGO-10, plus the
  "lost LWT" re-read path, which still applies to SQLite conditional updates)
- Remove the RGO-26 stubs and wire the calls in.

"LWT" in names and comments refers to the Cassandra backend. Keep the names, for diffability,
and add one comment explaining that on SQLite the conditional update is the equivalent.

## Tests
Port `RepairRunnerTopologyChangeTest.testFailRepairAfterAdditiveChangeInTopology` (1114-line
file: mostly setup, so build the 6-node ring fixtures in RGO-20's harness if they are missing).
Failure-path tests are RGO-28, splitting tests RGO-29.

## Acceptance criteria
- The ported test passes under `-race`.
- Every private method above has a `// Java:` marker, and the PR includes a side-by-side review
  checklist of all 14 methods.

## Note from RGO-25

- `updateRunSegmentCount(ctx) error` is already ported in `internal/service/repair_runner.go`
  (`endRepairRun` needs it); call it, don't redeclare it. `maybeScheduleRetryOnError(ctx) error`
  is ported too (Java calls it from `failRepairDueToOutdatedSegment`).
- `killAndCleanupRunner` removes the runner from the RepairManager and cancels the context of
  the current `Run` (Java's thread interrupt). Storage writes that Java makes after an
  interrupt need `context.WithoutCancel(ctx)`.

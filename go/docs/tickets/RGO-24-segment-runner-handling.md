# RGO-24: SegmentRunner, status handling, timeouts, intensity delay

**Estimate:** 2d · **Depends on:** RGO-23 · **Spec:** Anti-goals (intensity, failures, hangs)

## Scope
Second half of `service/SegmentRunner.java` (lines ~540–909):
- `handle(repairNo, status, progress, message, proxy)`: the `RepairStatusHandler`
  implementation. Port the ProgressEventType state machine: START → RUNNING bookkeeping;
  SUCCESS / ERROR / ABORT / COMPLETE transitions; the segment DONE or postponed with fail count;
  `failedSegments` handling; the condition signalled to wake `processTriggeredSegment`. Handle
  out-of-order notifications as Java does.
- `handleJmxNotificationForCassandra22`: Java still routes the Cassandra 2.2 path through here,
  and the HTTP proxy may deliver `status` as empty. Port the branch structure as is, with the
  JMX naming, so `outOfOrder*Cass22` tests port 1:1. Add a comment that only the
  `progress` path is reachable via the Management API, unless reading the code shows otherwise.
- `tryClearSnapshots(message)`: called when repair fails because of snapshots. The snapshot
  feature is dropped, but this is repair behavior. Keep it if it calls a proxy method that the
  Management API client covers (`clearSnapshots`). If it does, add that operation to RGO-13's
  trimmed spec. If not, keep a no-op with a log line and explain in the PR. Resolve with the
  reviewer, since `clearSnapshotTest` / `clearSnapshotFailTest` depend on it.
- `intensityBasedDelayMillis(intensity)`: the post-segment delay
  `(duration / intensity) - duration`, and error handling when the duration can't be computed.
  The `RepairRunner` reads this delay; check how it's applied.
- `postponeCurrentSegment`

## Tests
Port the remaining `SegmentRunnerTest` cases: `successTest`, `failureTest`,
`outOfOrderSuccessCass22Test`, `outOfOrderFailureTestCass22`, `testIntensityBasedDelayIsApplied`,
`testIntensityBasedDelayExceptionHandling`, `failComputingIntensityDelayTest`, `clearSnapshotTest`,
`clearSnapshotFailTest`.

## Acceptance criteria
- All 14 `SegmentRunnerTest` cases, across RGO-23 and this ticket, pass under `-race`.

## Note from RGO-23

RGO-23 ported the whole of `SegmentRunner.java` except `tryClearSnapshots`, because
`timeoutTest` needs `handle(START)` and `run()` needs `intensityBasedDelayMillis` (RGO-23 plan,
Decision 1). What is left here:
- **`tryClearSnapshots(ctx, message)`** is a no-op stub in `internal/service/segment_runner.go`,
  already called where Java calls it (after `postponeCurrentSegment` in `Handle`). Port its body
  and the snapshot decision above.
- **Tests:** `successTest`, `failureTest`, `outOfOrderSuccessCass22Test`,
  `outOfOrderFailureTestCass22`, `testIntensityBasedDelayIsApplied`,
  `testIntensityBasedDelayExceptionHandling`, `failComputingIntensityDelayTest`,
  `clearSnapshotTest`, `clearSnapshotFailTest`. Review the ported `Handle` /
  `handleJmxNotificationForCassandra22` / `intensityBasedDelayMillis` against them and fix what
  they find. Reuse the fixture in `segment_runner_test.go` (`newSegmentRunnerFixture`,
  `fakeSegmentParent`, `shortSleeps`, `progress`, `checkNoGoroutineLeak`, `resetSegmentRunners`).
- **Signatures that differ from the plan:** `intensityBasedDelayMillis(ctx, intensity) (int64,
  error)` and `postponeCurrentSegment(ctx) error`: Java throws a RuntimeException from the
  storage read there. `failComputingIntensityDelayTest` asserts `0` with a nil error.
- **`Handle` with a nil progress** logs "No value present" and returns, because Java's
  `checkArgument` evaluates `progress.get()` eagerly. So an empty status never reaches
  `handleJmxNotificationForCassandra22`. Check whether the HTTP proxy can deliver one.
- **Time:** stored timestamps come from `appCtx.Clock`. The wait loop, the intensity delay loop
  and the sleeps use real time. Tests shrink `sleepTimeAfterPostpone` (Java's
  `sleep_time_after_postpone_in_ms`) and `intensityDelayTick` (`Thread.sleep(1000)`) with
  `shortSleeps(t)`. With the fake clock, start and end times are equal, so the delay is
  `max(1, 0)/intensity - 1` ms. Advance the fake clock in the trigger goroutine if a test needs a
  real duration (`testIntensityBasedDelayIsApplied`).
- **Locking:** `simpleCondition` is a plain mutex, not reentrant like Java's monitor. Call
  `Handle` from another goroutine than the one inside `TriggerRepair`, as the Java tests do. Wait
  for `fakeSegmentParent.triggered` before calling `Handle`, so the notification never races the
  `repairNo` store. The Java interrupt in `testIntensityBasedDelayExceptionHandling` is ctx
  cancellation.
- **Parent:** `segmentRunnerParent` (`GetRepairRunID`, `UpdateLastEvent`) stands in for
  `RepairRunner` until RGO-25.

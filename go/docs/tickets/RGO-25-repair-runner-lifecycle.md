# RGO-25: RepairRunner, lifecycle, end states, retry, adaptive, metrics

**Estimate:** 2d · **Depends on:** RGO-24 · **Spec:** Anti-goals (adaptive schedules, run states), Architecture → Metrics

## Scope
`internal/service/repair_runner.go`, part 1 of `service/RepairRunner.java` (1798 lines).
Translate:
- constructors / `create`, `getClusterName`, `isRunning`, `getRepairRunId`, `getCluster`
- `run()` (lines 252–311): the per-tick entry point, and its error and finally handling
- `getRunningRepairRunIds`, `isAllowedToRun`: the `maxParallelRepairs` cap per cluster
- `start()`, `updateClusterNodeList()`
- `endRepairRun()`: the DONE transition, the `millisSinceLastRepair` gauge, the
  `RepairManager.repairDone.DONE` counter, `updateScheduleMetricsIfScheduled`,
  `maybeAdaptRepairSchedule`, `schedulingManager.maybeRegisterRepairRunCompleted`, and
  `killAndCleanupRunner`
- `maybeScheduleRetryOnError()` (`scheduleRetryOnError` / `scheduleRetryDelay`)
- adaptive: `maybeAdaptRepairSchedule`, `tuneAdaptiveRepair(percentExtendedSegments, maxSegmentDuration)`,
  `reduceSegmentsPerNodeToScheduleForUnit`, `raiseTimeoutOfUnit`,
  `addSegmentsPerNodeToScheduleForUnit`, `getScheduleForRun`
- `handleResult(segmentId)`, `updateLastEvent`, `killAndCleanupRunner`
- `registerMetric`, `metricName(...)` (the two variants), the `segmentsDone`/`segmentsTotal`/
  `repairProgress` gauges, and the `PrometheusMetricsFilter.ignoreMetric` calls. The Go
  equivalent is a hook in RGO-41.

**RepairManager surface needed here.** RepairRunner calls into RepairManager: `scheduleRetry`,
`submitSegment`, `removeRunner`, the runner registry. Implement those parts of
`internal/service/repair_manager.go` in this ticket: the scheduled executor with
`REAPER_REPAIR_RUN_THREADS` workers, scheduling at `repairManagerSchedulingIntervalSeconds`, and
the runner map. Leave the rest to RGO-30.

`startNextSegment` and below are RGO-26, and topology is RGO-27. Stub them with a `TODO(RGO-26)`
so this ticket compiles.

## Tests
Port these `RepairRunnerTest` cases: `adaptiveRepairReduceSegmentsTest`, `adaptiveRepairAddSegmentsTest`,
`adaptiveRepairRaiseTimeoutTest`, `notAdaptiveScheduleTest`, `isAllowedToRunTest`,
`isNotAllowedToRunTest`, `testGetRunningRepairRunIds`, `testGetRunningRepairRunIdsEmpty`.

## Acceptance criteria
- Listed cases pass under `-race`.
- Metric names registered match Java (string-compare test).

## Note from RGO-20
- `internal/service/repair_runner_example_test.go` already ports `testGetRunningRepairRunIds`
  and `testGetRunningRepairRunIdsEmpty` against a stub. Delete the stub
  `getRunningRepairRunIDs` and the test-local `runnerInfo` interface (keep or adapt `fakeRunner`
  as the stand-in for Java's mocked runners), and point the two tests at the real
  `RepairRunner.getRunningRepairRunIds`. Move them into `repair_runner_test.go` if you like.
- Engine code takes `AppContext` (`internal/service/context.go`) and its `ClusterFacade`
  interface, never `*management.ClusterFacade`. Add `RepairManager` to `AppContext` here
  (Java's `repairManager` field) as far as this ticket implements it.
- Tests build their context with `newTestContext(t)` (`internal/service/harness_test.go`); see
  `internal/testutil/README.md` for the Mockito-to-harness table.

## Note from RGO-23

- `*RepairRunner` must satisfy `segmentRunnerParent` (`internal/service/segment_runner.go`):
  `GetRepairRunID() core.UUID` and `UpdateLastEvent(newEvent string)`. Drop the interface if
  `NewSegmentRunner` can take `*RepairRunner` directly, but keep the test fake working.
- Constructor: `NewSegmentRunner(appCtx, clusterFacade, segmentID, potentialCoordinators
  []string, timeout time.Duration, intensity float64, validationParallelism, clusterName, unit,
  tablesToRepair []string, parent) (*SegmentRunner, error)`. Java's `timeoutMillis` is a
  `time.Duration`. Run it with `sr.Run(ctx)`. Cancelling ctx is Java's interrupt: the wait ends,
  and the segment is aborted and postponed.
- `postponeSegment(ctx, appCtx, segment) error` and `abortSegment(ctx, appCtx, segment, proxy)
  error` are the static helpers RepairRunner calls. The registry is `segmentRunners`
  (`segmentRunnersContains` / `segmentRunnersRemove`). Tests reset it with
  `resetSegmentRunners(t)`, so those tests can't run in parallel.
- `SegmentRunner.Handle` locks a non-reentrant mutex. RepairRunner tests must call handlers from
  a goroutine other than the one inside `TriggerRepair`, as the Java tests do with
  `new Thread`.

## Note from RGO-24

- The intensity-based delay is applied inside `SegmentRunner.Run`, which holds the replica lead
  during it. As in Java, `RepairRunner` only passes `repairRun.Intensity` to `NewSegmentRunner`
  and never calls `intensityBasedDelayMillis` itself.
- `management.CassandraManagementProxy` gained `ClearSnapshot(ctx, snapshotName, keyspaces...)
  error` (restored for `SegmentRunner.tryClearSnapshots`); any new implementer needs it.
  `enginetest.FakeProxy` has `ClearSnapshotFn`.
- In the ERROR-before-COMPLETE race, `Handle` and the runner both postpone the segment (fail
  count 2 in either order), as in Java. RepairRunner tests asserting fail counts after an ERROR
  should expect Java's values.


## Note from the concurrency-caps decision (2026-12-15)

The user removed the `REAPER_REPAIR_RUN_THREADS` pool (spec "Open question", README "Open
decisions"). This replaces "the scheduled executor with `REAPER_REPAIR_RUN_THREADS` workers" in the scope
above: RepairManager runs each submitted RepairRunner and SegmentRunner in its own goroutine
(`submit` = start a goroutine; `schedule` = a timer that starts one), tracked so shutdown can
cancel and wait for them. No worker count, no queue. `maxParallelRepairs` and the scheduling
interval stay exactly as Java. `Config.RepairRunThreadCount` stays parsed until RGO-30 moves the
variable to the ignored list; nothing reads it.

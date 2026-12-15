# RGO-32: SchedulingManager

**Estimate:** 2d · **Depends on:** RGO-30, RGO-31 · **Spec:** Anti-goals ("how schedules activate, including adaptive")

## Scope
`internal/service/scheduling_manager.go`, translating `service/SchedulingManager.java` (358 lines):
- `start()`: initial delay random in [1000, 2000) ms, period
  `io.cassandrareaper.service.SchedulingManager.period_seconds` (a Java system property, default
  60s). Expose it as an unexported option for tests. Don't add an env var.
- `run()`: if running, load all schedules, `cleanupMetricsRegistry`, and if
  `currentReaperIsSchedulingLeader()` call `manageSchedule` for each. Keep the error logging and
  the "keep running after an exception" behavior.
- `currentReaperIsSchedulingLeader()`: single instance, so always true. Keep the method, because
  the tests reference it. The Java logic for an empty leader list returns true; check
  `testCurrentReaperIsSchedulingLeaderEmptyList`.
- `manageSchedule(schedule)`: the full decision tree. Paused schedules; next activation;
  incremental schedules with `percentUnrepairedThreshold` (reads percent-repaired metrics from
  RGO-11's store); `repairRunAlreadyScheduled`, `repairRunComesFromSchedule`,
  `repairRunBlocksSchedule`, `getCauseName`; `createNewRunForUnit`; next-activation
  arithmetic in days.
- `lastRepairRunIsOldEnough`, `maybeRegisterRepairRunCompleted`, `pauseRepairSchedule`, `resumeRepairSchedule`

## Tests
Port all 13 cases of `SchedulingManagerTest`. The two "is (not) leader" cases may reduce to the
single-instance answer; record that.

## Acceptance criteria
- Cases pass with the fake clock.
- `manageSchedule` has a `// Java:` marker per branch block.

## Note from RGO-25

- `AppContext.SchedulingManager` has the interface type `service.SchedulingManager`
  (`internal/service/context.go`): `MaybeRegisterRepairRunCompleted(ctx, run core.RepairRun)
  error`. The concrete SchedulingManager must satisfy it (add a `var _ SchedulingManager =
  ...` check). `RepairRunner.endRepairRun` skips the call when the field is nil, and passes the
  run as read before the DONE write, as Java does.

## Note from RGO-30

- `SchedulingManager` starts runs through `appCtx.RepairManager.StartRepairRun(ctx, run)
  (core.RepairRun, error)` (Java's `context.repairManager.startRepairRun`). Java's
  `countRepairRunnersForCluster` is `CountRepairRunnersForCluster(clusterName) int`; the Java
  SchedulingManager does not call it.

# RGO-31: RepairScheduleService

**Estimate:** 2d · **Depends on:** RGO-22 · **Spec:** Architecture → Repair engine, Metrics

## Scope
`internal/service/repair_schedule_service.go`, translating `service/RepairScheduleService.java` (431 lines):
- `conflictingRepairSchedule(cluster, unitBuilder)`, `identicalRepairUnit(cluster, unitBuilder)`
- `storeNewRepairSchedule(...)`: all parameters, including adaptive and `percentUnrepairedThreshold`,
  with validation.
- `deleteRepairSchedule(id)`
- metrics: `registerRepairScheduleMetrics` (at startup for all schedules), `registerScheduleMetrics`,
  `unregisterScheduleMetrics`, the `millisSinceLastRepairForSchedule` gauge,
  `getUnfulfilledRepairSchedule` (the gauge logic: 10% grace, days-between, states, last run
  lookup), `findLastCompletedRepairRun`, `updateScheduleMetricsAfterRepair`, and `metricName`.
  Metric names: `io.cassandrareaper.service.RepairScheduleService.<metric>.<cluster>.<keyspace>.<scheduleId>`,
  which RGO-41 maps to labels.

## Tests
Port all 25 cases of `RepairScheduleServiceTest` (`testGetUnfulfilledRepairSchedule_*` and
`testMetricInitialization_*`), with the fake clock.

## Acceptance criteria
- 25/25 pass.

## Note from RGO-22

Schedules create runs through `RepairRunService.RegisterRepairRun(ctx, cluster, unit, cause *string,
owner, segmentsPerNode, parallelism, intensity, adaptive)`. Segment counts must be non-negative:
the Go `SegmentGenerator` errors on a total ≤ 0 (RGO-06 deviation). Any code iterating
`ClusterFacade.GetRangeToEndpointMap` whose output depends on order must go through
`javaProxyOrder` first (see `repair_run_service.go`).

## Note from RGO-25

- `RepairRunner.updateScheduleMetricsIfScheduled` calls the stub
  `updateScheduleMetricsAfterRepair(ctx, appCtx, repairRunDao, scheduleID, completed) error`
  in `internal/service/repair_runner.go` (`// TODO(RGO-31)`). Replace its body with
  `NewRepairScheduleService(appCtx, repairRunDao).UpdateScheduleMetricsAfterRepair(...)`,
  whatever this ticket names it, or delete the stub and call the service directly. A returned
  error is logged at Warn, as Java does.

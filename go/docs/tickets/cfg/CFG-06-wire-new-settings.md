# CFG-06: Use the settings that used to be hard-coded

**Estimate:** 1d · **Depends on:** CFG-05 · **Spec:** "What each key does" (row for `segmentCount`, `repairThreadCount`, …)

## Why
The image never set these settings, so Go hard-codes Java's getter defaults. A config file can
set them, and Java honors them.

## Scope
- `repairThreadCount`: replace `defaultRepairThreadCount` (`internal/api/repair_run.go:38`) with
  `Config.RepairThreadCount` wherever a run or schedule request omits it (`repair_run.go`,
  `repair_schedule.go`).
- `clusterTimeoutInDays`: pass `Config.ClusterTimeoutInDays` to `management.ClusterFacade`'s
  config in `cmd/reaper/app.go`. Keep the facade's fallback of 7 for zero.
- `segmentCount`: the debug line in `getSegments`, as in `RepairRunResource.getSegments`.
- `numberOfRunsToKeepPerUnit`, `percentRepairedCheckIntervalMinutes`: confirm that every consumer
  reads `Config`, and remove any remaining hard-coded copy.
- In env mode, all of them keep Java's defaults (the template never sets them), so Docker
  behavior does not change.

## Tests
- API: with `RepairThreadCount = 4`, `POST /repair_run` and `POST /repair_schedule` without the
  parameter store 4. With the parameter, the parameter wins.
- ClusterFacade: a cluster not contacted for longer than the configured days is handled as Java
  does; 7 by default.

## Acceptance criteria
- `grep` finds no hard-coded copy of these defaults outside `internal/config`.

## Note from CFG-05

- **Defaults:** `SegmentCount` 0, `RepairThreadCount` 1, `ClusterTimeoutInDays` 7,
  `RepairRunThreadCount` 15 (value ignored). In a file, an explicit null gives 0 for
  `segmentCount` and `clusterTimeoutInDays`, but `repairThreadCount: ~` keeps 1.
- **Also hard-coded today:** `cluster_repair_scheduler.go` hard-codes `RepairThreadCount` and
  `AutoScheduling.SubrangeIncrementalRepair`. CFG-05 added the latter field to `Config`; wire both.
- `Load` reads `REAPER_REPAIR_RUN_THREADS` into `RepairRunThreadCount`. An unreadable value keeps 15.

# RGO-33: ClusterRepairScheduler and AutoSchedulingManager

**Estimate:** 1.5d · **Depends on:** RGO-32 · **Spec:** Anti-goals ("auto-scheduling")

## Scope
- `internal/service/cluster_repair_scheduler.go` (`service/ClusterRepairScheduler.java`, 210 lines):
  `scheduleRepairs(cluster)`, `nextActivationStartDate(index)` (spread over
  `scheduleSpreadPeriod` from `timeBeforeFirstSchedule`), `deleteRepairSchedule(cluster, keyspace)`
  for keyspaces that no longer exist, `keyspaceCandidateForRepair` (system keyspaces excluded,
  `excludedKeyspaces`, keyspaces with no tables), and `createRepairSchedule` (adaptive,
  incremental, percent-unrepaired threshold from the auto-scheduling config).
  Copy the exact list of system keyspaces.
- `internal/service/auto_scheduling_manager.go` (`service/AutoSchedulingManager.java`, 82 lines):
  `start` only when `REAPER_AUTO_SCHEDULING_ENABLED`, initial delay `initialDelayPeriod`, period
  `periodBetweenPolls`. `run()` iterates clusters and skips `excludedClusters`. A failure on one
  cluster does not stop the others.

## Tests
Port `ClusterRepairSchedulerTest` (8 cases) and `AutoSchedulingManagerTest` (2 cases).

## Acceptance criteria
- 10/10 pass.

## Note from RGO-31

- `RepairScheduleService.StoreNewRepairSchedule(ctx, cluster core.Cluster, repairUnit
  core.RepairUnit, daysBetween int, nextActivation time.Time, owner string, segmentCountPerNode
  int, repairParallelism core.RepairParallelism, intensity float64, force, adaptive bool,
  percentUnrepairedThreshold int) (core.RepairSchedule, error)` — Java's parameter order, with
  `ctx` first. Without `force`, a conflicting schedule is an `*IllegalArgumentError` with
  Guava's text: `A repair schedule already exists for cluster "<cluster>", keyspace "<ks>", and
  column families: [t1, t2]` (Java's `Set.toString`; Go sorts the column families). With `force`
  the conflict check is skipped entirely.
- `ConflictingRepairSchedule(ctx, cluster, unitBuilder)` / `IdenticalRepairUnit(ctx, cluster,
  unitBuilder)` return `(core.RepairSchedule, found bool, error)`; `*IllegalStateError` when a
  stored schedule's unit is on another cluster or keyspace (Java's `checkState`).
- `DeleteRepairSchedule(ctx, id) error` unregisters the gauges then deletes; an unknown id is a
  no-op returning nil.
- Build the service with `NewRepairScheduleService(ctx, appCtx, appCtx.Storage.RepairRunDao())`.

## Note from RGO-32

- `NewSchedulingManager(appCtx, repairRunDao) *SchedulingManager` is Java's
  `SchedulingManager.create(context, repairRunDao)`. `Start(ctx)` runs `Run(ctx)` after a random
  1–2 s delay, then 60 s after each `Run` returns; `Stop()` cancels and waits (Go-only).
- Tests drive `ManageSchedule(ctx, schedule) (started bool, err error)` and `Run(ctx)` directly.
  The test seam for Java's mocked `RepairRunService` is the unexported `repairRunRegistrar`
  interface (`RegisterRepairRun`, same signature as `*RepairRunService`) passed to
  `newSchedulingManagerWith(appCtx, registrar, repairRunDao)`; `scheduling_manager_test.go` has
  `schedulingRegistrar` and `newSchedulingFixture` (cluster "test", unit keyspace "test", a real
  RepairManager with a busy cluster so a started runner only arms a retry).
- The interface the engine holds in `AppContext.SchedulingManager` is now named
  `RepairRunCompletionListener`; the concrete type is `*SchedulingManager`.

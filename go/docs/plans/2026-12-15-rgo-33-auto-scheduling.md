# RGO-33 ClusterRepairScheduler and AutoSchedulingManager Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `service/ClusterRepairScheduler.java` (210 lines) and
`service/AutoSchedulingManager.java` (82 lines) with their 10 tests, so auto-scheduling creates
and deletes schedules exactly as Java does.

**Architecture:** `internal/service/cluster_repair_scheduler.go` is a line-by-line translation
over `RepairUnitService` (RGO-21) and `RepairScheduleService` (RGO-31). Java's
`ScheduledRepairDiffView` becomes an unexported struct with Java's HashSet iteration order
(`javaHashSetOrder`), because the order decides each new schedule's spread slot.
`internal/service/auto_scheduling_manager.go` replaces the `TimerTask` with a fixed-delay
goroutine like RGO-32's SchedulingManager.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/config`, `internal/storage`,
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-33-auto-scheduling.md` (all "Note from" sections); README
"Porting rules", "Ported tests"; design spec anti-goal "auto-scheduling".

Java sources: `service/ClusterRepairScheduler.java`, `service/AutoSchedulingManager.java`,
`ClusterRepairSchedulerTest.java` (8 cases), `AutoSchedulingManagerTest.java` (2 cases),
`ReaperApplicationConfiguration.java` (`AutoSchedulingConfiguration`, `getRepairThreadCount`),
`src/server/src/main/docker/cassandra-reaper.yml` (which settings the image sets).

Merged Go code to read first: `internal/service/repair_schedule_service.go` (RGO-31:
`NewRepairScheduleService`, `StoreNewRepairSchedule`, `DeleteRepairSchedule`),
`repair_unit_service.go` (`GetOrCreateRepairUnit`, `GetTableNamesForKeyspace`),
`repair_run_service.go` (`javaHashSetOrder`), `scheduling_manager.go` (RGO-32: the timer loop
to mirror), `context.go`, `internal/config/config.go` (`AutoScheduling`), `internal/core/cluster.go`
(`ToSymbolicName`), `internal/testutil/enginetest/facade.go`, `fixtures.go`, `harness_test.go`.

## Global Constraints

- **Branch.** `rgo-33-auto-scheduling`, created from `go-rewrite`, with this plan committed.
  Commits `go/service: ... (RGO-33)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: `// Java: <Class>.<method>` markers; same branches in the same order; Java's
  log texts verbatim; a `// Java member | Go member | Notes` table at the top of each file.
- Tests: `TestClusterRepairScheduler_<javaName>`, `TestAutoSchedulingManager_<javaName>`;
  Go-only tests end in `GoExtra`. Every test calls `checkNoGoroutineLeak(t)` first.
  `go test -race -count=10 -run 'TestClusterRepairScheduler|TestAutoSchedulingManager' ./internal/service` passes.
- **Existing `service` test helpers: reuse, never redeclare.** Run
  `grep -h '^func [a-z]' internal/service/*_test.go` first. New helpers take an `autoSched`
  prefix.
- No new dependencies.

## Decisions (builder's calls)

1. **The ticket is partly out of date; follow current Java.**
   - "Copy the exact list of system keyspaces": Java has no list. It skips any keyspace whose
     **lower-cased name starts with `system`** (`SYSTEM_KEYSPACE_PREFIX`), or that is in
     `excludedKeyspaces` (exact, case-sensitive match).
   - "`start` only when `REAPER_AUTO_SCHEDULING_ENABLED`": that check is in
     `ReaperApplication`, not in `AutoSchedulingManager` → RGO-43's wiring (forward note).
   - "`run()` skips `excludedClusters`": the skip is in `ClusterRepairScheduler.scheduleRepairs`,
     comparing `cluster.Name` with `core.ToSymbolicName` of each excluded name.
2. **API.**
   - `func NewClusterRepairScheduler(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*ClusterRepairScheduler, error)`
     — builds `NewRepairUnitService(appCtx)` and `NewRepairScheduleService(ctx, appCtx, repairRunDao)`
     (which registers every schedule's gauges, as Java's constructor does); returns its error.
     Adjust to RGO-31's merged signatures if they differ.
   - `func (s *ClusterRepairScheduler) ScheduleRepairs(ctx context.Context, cluster core.Cluster) error`.
   - Unexported: `nextActivationStartDate(scheduleIndex int) time.Time`,
     `deleteRepairSchedule(ctx, cluster, keyspace) error`,
     `keyspaceCandidateForRepair(ctx, cluster, keyspace) bool`,
     `createRepairSchedule(ctx, cluster, keyspace, nextActivationTime time.Time) error`,
     `type scheduledRepairDiffView struct { keyspacesThatRequireSchedules, keyspacesDeleted []string }`,
     `compareWithExistingSchedules(ctx, appCtx, cluster) (scheduledRepairDiffView, error)`.
   - `type clusterRepairScheduling interface { ScheduleRepairs(ctx context.Context, cluster core.Cluster) error }`
     (the seam Java's test mocks).
   - `func NewAutoSchedulingManager(appCtx *AppContext, clusterRepairScheduler clusterRepairScheduling) *AutoSchedulingManager`
     (Java's public constructor) and
     `func NewAutoSchedulingManagerForContext(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*AutoSchedulingManager, error)`
     (Java's private one: builds the ClusterRepairScheduler).
   - `Start(ctx context.Context)`, `Stop()`, `Run(ctx context.Context)`.
3. **Java's static singleton.** `start` is `static synchronized` with a process-wide
   instance; a second call logs at Warn
   `there is already one instance of AutoSchedulingManager running, not starting new one`.
   Go keeps the state on the instance (no package global; tests run many managers): a second
   `Start` on the same manager logs that Warn and does nothing. RGO-43 creates one manager.
   Record as a deviation. `Start` logs at Info
   `Starting new AutoSchedulingManager instance. First check in <initialDelay ms>ms. Subsequent polls every <period ms>ms`.
4. **Timer.** Fixed delay, one goroutine, first run after `AutoScheduling.InitialDelayPeriod`,
   then every `PeriodBetweenPolls` (same shape as RGO-32's loop; reuse its helper if RGO-32
   extracted one, else write the same pattern). `Stop` cancels and waits.
5. **Errors in `Run`.** Per cluster, an error or a panic from `ScheduleRepairs` is logged at
   Error `Error while scheduling repairs for cluster <cluster>` (cluster's `String()`), and the
   loop goes on (Java catches `ReaperException | RuntimeException`). A `GetClusters` error is
   outside Java's try: in Java it kills the `Timer` thread, so auto-scheduling stops for good.
   Keep that: `Run` returns the error, the loop logs it at Error and **stops** (comment the Java
   reason). Report this to the user as kept Java behaviour.
6. **Iteration order (decides the spread slots).** `keyspacesInCluster` is
   `Sets.newHashSet(keyspaces)` → `javaHashSetOrder(keyspaces)`. `keyspacesThatHaveSchedules`
   is `Collectors.toSet()` (a HashSet) of the units' keyspace names in
   `GetRepairSchedulesForCluster` order → `javaHashSetOrder(names)`. `Sets.difference(a, b)`
   iterates `a`'s order, keeping what is not in `b`. An empty keyspace list → 
   `&IllegalArgumentError{Message: "No keyspace found in cluster <name>"}` (logged at Debug
   first, as Java).
7. **Config values the image does not set.** Java's `autoScheduling.subrangeIncrementalRepair`
   and top-level `repairThreadCount` are absent from `cassandra-reaper.yml`, so they are always
   their defaults (`false`, `1`). Go uses those constants with a comment; no new config field.
   `hasScheduleSpreadPeriod()`: the image always sets the spread period, and a zero spread adds
   nothing, so Go always adds `scheduleIndex * ScheduleSpreadPeriod` (equivalent; comment it).
   The unit timeout is `Config.HangingRepairTimeoutMins`; incremental is
   `AutoScheduling.Incremental`; the schedule uses `ScheduleDaysBetween`, owner
   `auto-scheduling`, `SegmentCountPerNode`, `RepairParallelism`, `RepairIntensity`,
   `force=false`, `AutoScheduling.Adaptive`, `AutoScheduling.PercentUnrepairedThreshold`.
8. **`getOrCreateRepairUnit(cluster, builder).get()`**: Go's
   `GetOrCreateRepairUnit(ctx, cluster, builder, force=false)` returns `(unit, ok, err)`;
   `!ok` → `&core.ReaperError{Message: "No value present"}` (Java's `Optional.get()`).
   Errors from `createRepairSchedule`/`deleteRepairSchedule` inside the Java lambdas propagate
   out of `scheduleRepairs` (they are RuntimeExceptions): return them.
9. **Test translation.** `newTestContext(t)` (real SQLite); its `testFacade(t, ctx)` gets
   `GetKeyspacesFn` and `GetTablesForKeyspaceFn` stubs in place of Java's mocked JMX proxy
   (check which facade method `GetTableNamesForKeyspace` calls and stub that). Config:
   `ctx.Config.AutoScheduling.Enabled = true`, `TimeBeforeFirstSchedule = 4*time.Minute`,
   `ScheduleSpreadPeriod = 0` unless the test sets 6 h (Java's default builder leaves it null).
   Cluster: a random 12-letter name (`autoSchedClusterName`), stored with
   `enginetest.AddCluster`. "now" is the fake clock; "close to" (10 s in Java) becomes exact
   equality where the fake clock makes it exact, else within 10 s.
   - Java's `hasScheduleCount(size)` asserts `size == size` (a no-op typo); Go asserts the real
     count, which Java also checks through `getAllRepairSchedules().hasSize(n)`. If the real
     count ever disagrees with Java's literal, follow Java's `hasSize` line.
   - `oneRepairSchedule(cluster, keyspace, creationTime)`: unit (incremental false, subrange
     false, threads 1, timeout 30) via `RepairUnitDao().AddRepairUnit`, schedule with
     creation time `now - 2h`, daysBetween 1, nextActivation now, DATACENTER_AWARE, intensity
     0.9, segmentCountPerNode 3, stored with `RepairScheduleDao().AddRepairSchedule`.
   - `AutoSchedulingManagerTest`: a test `clusterRepairScheduling` recording the clusters it
     is called with, failing for `cluster1` in the second case; assert both clusters were
     called.

## Review Focus

1. **Keyspace names differing only in case from `system`** (`System_X`, `SYSTEMX`): skipped,
   since Java lower-cases before the prefix check; `mysystem` is scheduled.
   `TestClusterRepairScheduler_systemPrefixGoExtra`.
2. **Excluded cluster given with upper case or spaces** (`My Cluster` for stored
   `mycluster`): skipped, since Java compares symbolic names.
   `TestClusterRepairScheduler_excludedClusterSymbolicNameGoExtra`.
3. **No keyspace at all** (`GetKeyspaces` returns empty): `ScheduleRepairs` returns the
   `IllegalArgumentError`, nothing stored; `Run` logs and continues with the next cluster.
   `TestClusterRepairScheduler_noKeyspaceGoExtra`.
4. **A keyspace whose schedule exists is not recreated, and a second `ScheduleRepairs` pass
   creates nothing new** (idempotent). `TestClusterRepairScheduler_idempotentGoExtra`.
5. **Start/Stop and the GetClusters failure**: `Start` runs after the initial delay and then
   per period; a second `Start` warns; `Stop` returns promptly and leaks nothing; a
   `GetClusters` failure ends the loop (Decision 5).
   `TestAutoSchedulingManager_startStopGoExtra`.

---

### Task 1: ClusterRepairScheduler

**Files:** create `go/internal/service/cluster_repair_scheduler.go`,
`cluster_repair_scheduler_test.go`.

- [ ] **Step 1: Failing tests**: the 8 Java cases and Review Focus 1–4.
- [ ] **Step 2: Run** `go test -race -run TestClusterRepairScheduler ./internal/service` — FAIL (undefined).
- [ ] **Step 3: Implement** Decisions 1, 2 (scheduler part), 6, 7, 8.
- [ ] **Step 4: Run** `go test -race -count=10 -run TestClusterRepairScheduler ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port ClusterRepairScheduler (RGO-33)`.

### Task 2: AutoSchedulingManager

**Files:** create `go/internal/service/auto_scheduling_manager.go`,
`auto_scheduling_manager_test.go`.

- [ ] **Step 1: Failing tests**: `schedulesRepairForAllKeyspacesInAllClusters`,
  `continueProcessingOtherClusterWhenSchedulingFailsForACluster`, Review Focus 5.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 2 (manager part), 3, 4, 5.
- [ ] **Step 4: Run** `go test -race -count=20 -run 'TestClusterRepairScheduler|TestAutoSchedulingManager' ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port AutoSchedulingManager (RGO-33)`.

### Task 3: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes; 10 Java-named tests exist.
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria and porting rules.
- [ ] **Step 3: Forward notes** ("Note from RGO-33"): RGO-43 (start the manager only when
  `AutoScheduling.Enabled`, as `ReaperApplication` does; `NewAutoSchedulingManagerForContext`,
  `Start`, `Stop`; one instance). Commit `go/docs: forward notes from RGO-33 (RGO-33)`.

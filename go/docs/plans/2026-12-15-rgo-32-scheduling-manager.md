# RGO-32 SchedulingManager Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `service/SchedulingManager.java` (358 lines) to
`internal/service/scheduling_manager.go` with its 13 tests, so schedules activate exactly as in
Java (including the percent-unrepaired trigger).

**Architecture:** Java's `TimerTask` on a `java.util.Timer` becomes a goroutine with a
`time.Timer`/ticker under a context: `Start(ctx)` waits a random 1000–2000 ms then runs `Run`
every period (60 s). `Run` and `ManageSchedule` are a line-by-line translation. The
SchedulingManager satisfies the engine's `service.SchedulingManager` interface
(`MaybeRegisterRepairRunCompleted`).

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/storage`, `internal/metrics`,
`internal/config`, `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-32-scheduling-manager.md` (all "Note from" sections);
README "Porting rules", "Ported tests"; design spec anti-goal "how schedules activate,
including adaptive".

Java sources: `service/SchedulingManager.java`, `service/SchedulingManagerTest.java` (13
cases), `core/RepairSchedule.java` (`getFollowingActivation`),
`ReaperApplicationConfiguration.java` (`getPercentRepairedCheckIntervalMinutes`, default 30).

Merged Go code to read first: `internal/service/context.go` (`AppContext`, the
`SchedulingManager` interface, `IsRunning`), `repair_manager.go` (`StartRepairRun`),
`repair_run_service.go` (`RegisterRepairRun`), `repair_schedule_service.go` (RGO-31: metric
name constants), `repair_runner.go` (`endRepairRun` calls `MaybeRegisterRepairRunCompleted`),
`internal/storage/storage.go` (`GetPercentRepairedMetrics`), `repair_schedule_dao.go`,
`internal/core/repair_schedule.go` (`FollowingActivation`), `internal/metrics/registry.go`,
`internal/testutil/enginetest/metrics.go` (`Names`), `config.go`, `harness_test.go`,
`repair_runner_test.go` (`segmentsBusyCluster`, `newRepairManagerForTest`).

## Global Constraints

- **Branch.** `rgo-32-scheduling-manager`, created from `go-rewrite`, with this plan committed.
  Commits `go/<area>: ... (RGO-32)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: `// Java: SchedulingManager.<method>` above each method and **a `// Java:`
  marker above each branch block of `ManageSchedule`** (acceptance criterion); Java's log
  texts verbatim; a `// Java member | Go member | Notes` table at the top of the file.
- Tests: `TestSchedulingManager_<javaName>` in `scheduling_manager_test.go`; Go-only tests end
  in `GoExtra`. Every test calls `checkNoGoroutineLeak(t)` first.
  `go test -race -count=10 -run TestSchedulingManager ./internal/service` passes.
- **Existing `service` test helpers: reuse, never redeclare.** Run
  `grep -h '^func [a-z]' internal/service/*_test.go` first. New helpers take a `scheduling`
  prefix.
- No new dependencies. No new env var (ticket).

## Decisions (builder's calls)

1. **API.**
   - **Name clash:** `context.go` declares the interface `SchedulingManager`, and the struct
     should carry Java's name (porting rule 1). Rename the interface to
     `RepairRunCompletionListener` (same single method) in `context.go` only: the field
     `AppContext.SchedulingManager` keeps its name and gets the new interface type, and
     `repair_runner.go` / the tests use the field, not the type, so nothing else changes
     (checked: the only other mentions are comments). Update the `context.go` table row. The
     struct is `type SchedulingManager struct`, with
     `var _ RepairRunCompletionListener = (*SchedulingManager)(nil)`.
   - `func NewSchedulingManager(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *SchedulingManager`
     — `// Java: SchedulingManager.create(context, repairRunDao)`; builds
     `NewRepairRunService(appCtx, repairRunDao)`.
   - Test constructor `newSchedulingManagerWith(appCtx *AppContext, repairRunService repairRunRegistrar, repairRunDao storage.RepairRunDAO) *SchedulingManager`
     — Java's `@VisibleForTesting create(context, Supplier<RepairRunService>, repairRunDao)`.
     `type repairRunRegistrar interface { RegisterRepairRun(ctx, cluster, unit, cause *string, owner string, segmentsPerNode int, parallelism core.RepairParallelism, intensity float64, adaptive bool) (core.RepairRun, error) }`
     (the signature `*RepairRunService.RegisterRepairRun` already has).
   - `Start(ctx context.Context)`, `Stop()` (cancel and wait for the goroutine; Java's Timer is
     never cancelled — Go needs it for tests and RGO-43 shutdown),
     `Run(ctx context.Context)`, `ManageSchedule(ctx, schdle core.RepairSchedule) (bool, error)`,
     `PauseRepairSchedule(ctx, schedule) (core.RepairSchedule, error)`,
     `ResumeRepairSchedule(ctx, schedule) (core.RepairSchedule, error)`,
     `MaybeRegisterRepairRunCompleted(ctx, run core.RepairRun) error` (the interface method),
     unexported `cleanupMetricsRegistry(schedules []core.RepairSchedule)`,
     `currentReaperIsSchedulingLeader() bool`, `lastRepairRunIsOldEnough(ctx, schedule) (bool, error)`,
     `repairRunAlreadyScheduled`, `createNewRunForUnit`, package funcs
     `repairRunComesFromSchedule`, `repairRunBlocksSchedule`, `getCauseName`.
   - Unexported fields for tests: `period time.Duration` (default `60 * time.Second`; Java's
     `period_seconds` system property, no env var) and `initialDelay func() time.Duration`
     (default random in [1000, 2000) ms, `rand.Int64N` from `math/rand/v2`).
2. **Timer semantics.** Java `Timer.schedule(task, delay, period)` is fixed-delay and runs
   on one thread, so runs never overlap. Go: one goroutine, `time.NewTimer(initialDelay)`, then
   after each `Run` reset to `period` (fixed delay). `Stop` cancels and waits. Log
   `Starting new SchedulingManager instance` at Info in `Start`.
3. **Errors in `Run`.** Java catches `IllegalStateException | NoNodeAvailableException` (log
   `Error while scheduling repairs due to a connection problem with the database`) and
   `Throwable` (log `Failed managing repair schedules` or
   `Failed managing repair schedule with id '<id>'`). Go: `ManageSchedule` and the DAO calls
   return errors; an `*IllegalStateError` (errors.As) takes the first log, anything else the
   second; `NoNodeAvailableException` is Cassandra-only (comment `// dropped: Cassandra storage`).
   A panic inside `Run` is recovered and logged like `Throwable` (Java catches Errors too), so
   the goroutine keeps running. `Run` does nothing when `!appCtx.IsRunning.Load()`.
4. **`ManageSchedule` default branch.** Java throws `AssertionError("illegal schedule state in call to manageSchedule(..): <state>")`
   for a state other than ACTIVE/PAUSED; it is caught by `run()`'s `Throwable` branch. Go
   returns an error with that text.
5. **`currentReaperIsSchedulingLeader`** returns true (`// dropped: distributed-only` above
   the removed `isDistributed` branch). Tests: `testCurrentReaperIsSchedulingLeader` reduces
   to "returns true" (record that in a comment); `testCurrentReaperIsNotSchedulingLeader` and
   `testCurrentReaperIsSchedulingLeaderEmptyList` are
   `t.Skip("dropped: distributed-only: needs IDistributedStorage.getRunningReapers")` — the
   ticket's "empty list returns true" is wrong: Java returns false there, in distributed mode
   only.
6. **`percentRepairedCheckIntervalMinutes`** has no env var in the Java image (default 30).
   Add `Config.PercentRepairedCheckIntervalMinutes int` set to 30 by `config.Load` (not read
   from the environment; comment why) unless the field already exists by the time this runs
   (RGO-34 also needs it). Tests set it directly.
7. **`cleanupMetricsRegistry` keeps Java's behaviour exactly**, including that it filters on
   names *starting with* `millisSinceLastRepairForSchedule` and compares the 4th dot-separated
   part (`split("\\.")[3]`) with the schedule ids. Real names start with
   `io.cassandrareaper.service.RepairScheduleService.`, so in production it removes nothing
   (Java bug; keep it, comment it, report it to the user). It needs the registry's names: add
   `Names() []string` to `metrics.Registry` (Noop returns nil; `enginetest.MetricsRegistry`
   already has `Names`), and a "Note from RGO-32" in RGO-41 that the Prometheus registry must
   implement it. Guard the `[3]` index: a matching name with fewer than 4 parts is Java's
   `ArrayIndexOutOfBoundsException` → return an error from `cleanupMetricsRegistry`, which
   `Run` logs via Decision 3.
8. **`manageSchedule` details.**
   - "isBeforeNow" → `schdle.NextActivation.Before(appCtx.Clock.Now())`.
   - Percent metrics: `appCtx.Storage.GetPercentRepairedMetrics(unit.ClusterName, schdle.ID, now.Add(-(interval+1) * time.Minute).UnixMilli())`;
     `max(...)` with `orElse(100)`.
   - The schedule update before `repairRunAlreadyScheduled` ignores the DAO's bool, as Java.
   - `createNewRunForUnit`: cluster from `ClusterDao().GetCluster(unit.ClusterName)` (error
     returned), cause `getCauseName(schedule)`.
   - `ReaperException` from register/start is logged at Error with its message and the
     schedule returns false (Java's catch). Go: an error that is a `*core.ReaperError` →
     log + continue (return false, nil); any other error → returned (Java's RuntimeException
     propagates to `run()`).
   - `nextActivatedSchedule` is a field touched only from `Run`'s goroutine (no lock needed;
     say so in a comment). Its log line in `Run` is Debug.
9. **`lastRepairRunIsOldEnough`**: Java NPEs if the last run has no end time; Go treats a
   zero `EndTime` as... **match Java's observable outcome**: the NPE propagates to `run()` and
   is logged as a failure for that schedule. Return an error
   `last run <id> has no end time` in that case. `isAfter` is strict.
10. **Test translation.** Real SQLite via `newTestContext`; a real `RepairManager`
    (`newRepairManagerForTest(t, ctx, time.Hour)` and `segmentsBusyCluster(t, ctx)` so a
    started runner arms a retry and does nothing). Java's mocked `RepairRunService` → a test
    `repairRunRegistrar` (`schedulingRegistrar`) that stores a NOT_STARTED run for the unit
    with the given cause (`enginetest.AddRunWithSegments` then set cause) and counts calls.
    "`startRepairRun` called once" → the registrar's run is RUNNING in storage and
    `segmentsHasRunner(m, run.ID)`; "never called" → registrar call count 0 and no new
    runner. Schedules and runs are stored through the DAOs (their ids are generated; use the
    returned ones). Times come from `testClock(t, ctx).Now()`.
    - `cleanupMetricsRegistryTest`: register gauges named
      `metrics.Name(MillisSinceLastRepairMetricName, "test", "test", id.String())` (no class
      prefix, as the Java test) for 4 ids, call `cleanupMetricsRegistry` with the schedules of
      ids 2–4 → exactly the first name is gone (`testMetrics(t, ctx).Names()`).
    - `shouldLogErrorAndContinueRunningWhenSchedulingExceptionOccurs`: make
      `GetAllRepairSchedules` fail by closing the context's storage before `Run`
      (`ctx.Storage.Close()`); assert `Run` returns, `IsRunning` stays true, and the log holds
      `Failed managing repair schedules` (capture with `repairRunnerLogs`).

## Review Focus

1. **The scheduling loop itself**: `Start` runs `Run` after the initial delay and then every
   period; `Stop` returns promptly and leaks nothing; a failing `Run` does not stop later
   runs. `TestSchedulingManager_startStopGoExtra` (initialDelay 1 ms, period 10 ms, count
   `Run`s through a schedule with a due activation or a counter hook).
2. **A due ACTIVE schedule** advances `nextActivation` by `daysBetween` days
   (`FollowingActivation`) in storage, even when the run is postponed
   (`manageScheduleDoesNotStartNewRunWhenPreviousRunIsActive`: also assert the stored
   `NextActivation`).
3. **`MaybeRegisterRepairRunCompleted`** sets `lastRun` on the schedule whose cause matches,
   and leaves other schedules of the cluster alone.
   `TestSchedulingManager_maybeRegisterRepairRunCompletedGoExtra`.
4. **Pause/resume** store PAUSED with pause time now / ACTIVE with zero pause time; an unknown
   schedule → `*IllegalStateError` `failed updating repair schedule <id>`.
   `TestSchedulingManager_pauseResumeGoExtra`.
5. **A schedule whose unit was deleted**: `ManageSchedule` returns the DAO's not-found error,
   `Run` logs `Failed managing repair schedule with id '<id>'` and still manages the other
   schedules? — **No**: Java's loop is inside the try, so one failing schedule stops the rest
   of that pass. Keep that; pin it in `TestSchedulingManager_runStopsPassOnErrorGoExtra`.

---

### Task 1: Helpers, leadership, lastRepairRunIsOldEnough, pause/resume, completion

**Files:** create `go/internal/service/scheduling_manager.go`, `scheduling_manager_test.go`;
modify `internal/service/context.go` (Decision 1, if renaming), `internal/config/config.go`
(Decision 6), `internal/metrics/registry.go` (Decision 7).

- [ ] **Step 1: Failing tests**: the three leader cases (Decision 5),
  `lastRepairRunIsOldEnoughTest`, `lastRepairRunIsNotOldEnoughTest`,
  `cleanupMetricsRegistryTest`, Review Focus 3 and 4.
- [ ] **Step 2: Run** — FAIL (undefined).
- [ ] **Step 3: Implement** Decisions 1, 5, 6, 7, 9 and the small methods.
- [ ] **Step 4: Run** `go test -race -count=10 -run TestSchedulingManager ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port SchedulingManager helpers, pause and resume (RGO-32)`.

### Task 2: manageSchedule and run

- [ ] **Step 1: Failing tests**: `manageIncRepairAbovePercentThresholdSchedule`,
  `manageIncRepairBelowPercentThresholdSchedule`, `managePausedRepairSchedule`,
  `manageScheduleStartsNewRunWhenPreviousRunIsDone`,
  `manageScheduleStartsNewRunWhenActiveRunIsFromAnotherCause`,
  `manageScheduleDoesNotStartNewRunWhenPreviousRunIsActive`,
  `shouldLogErrorAndContinueRunningWhenSchedulingExceptionOccurs`; Review Focus 2 and 5.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 3, 4, 8 (`ManageSchedule` with a `// Java:` marker per
  branch block, `repairRunAlreadyScheduled`, `createNewRunForUnit`, `Run`).
- [ ] **Step 4: Run** `go test -race -count=10 -run TestSchedulingManager ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port SchedulingManager.manageSchedule and run (RGO-32)`.

### Task 3: Start/Stop loop

- [ ] **Step 1: Failing test**: Review Focus 1.
- [ ] **Step 2: Implement** Decision 2.
- [ ] **Step 3: Run** `go test -race -count=20 -run TestSchedulingManager ./internal/service` — PASS.
- [ ] **Step 4: Commit** `go/service: run SchedulingManager on a fixed-delay timer (RGO-32)`.

### Task 4: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes; 13 `TestSchedulingManager_<javaName>`
  functions exist.
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria and porting rules.
- [ ] **Step 3: Forward notes** ("Note from RGO-32"):
  - RGO-33: constructor, `Start`/`Stop`, how tests drive `ManageSchedule`, the
    `repairRunRegistrar` seam.
  - RGO-40: `PauseRepairSchedule`/`ResumeRepairSchedule` signatures and errors.
  - RGO-41: `metrics.Registry.Names()`; `cleanupMetricsRegistry` matches no real name (Java
    bug kept).
  - RGO-43: wiring sets `AppContext.SchedulingManager`, calls `Start` after
    `ResumeRunningRepairRuns`, `Stop` at shutdown.
  - RGO-34: `Config.PercentRepairedCheckIntervalMinutes` (if added here).
  Commit `go/docs: forward notes from RGO-32 (RGO-32)`.

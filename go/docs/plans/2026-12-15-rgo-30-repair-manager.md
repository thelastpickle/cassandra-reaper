# RGO-30 RepairManager Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Finish `RepairManager`: `abortSegment`, `updateRepairRunIntensity`,
`countRepairRunnersForCluster`, the second `create`, a bounded `Close`, the
`REAPER_REPAIR_RUN_THREADS` config change, the `RepairManagerTest` ports and a file-DB restart test.

**Architecture:** Everything lands in `internal/service/repair_manager.go` (RGO-25/26 already
ported the registry, executor replacement, resume and the run lifecycle; read the Notes from
RGO-25 and RGO-26 in the ticket). `internal/config` drops `Config.RepairRunThreadCount` and
lists `REAPER_REPAIR_RUN_THREADS` as an ignored variable.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/config`, `internal/storage`,
`internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-30-repair-manager.md` (all "Note from" sections, including the
concurrency-caps note); README "Porting rules", "Ported tests", "Open decisions".

Java sources: `service/RepairManager.java` (72–131 constructors, 359–392 `abortSegment`,
461–468 `updateRepairRunIntensity`, 496–503 `countRepairRunnersForCluster`, 578–580 `close`),
`service/RepairManagerTest.java` (6 cases).

Merged Go code to read first: `internal/service/repair_manager.go` (whole file and its
`// Java:` table), `repair_manager_test.go`, `repair_runner_test.go` (`newRepairRunnerFixture`,
`segmentsBusyCluster`, `segmentsStubRing`, `segmentsRepairs`, `segmentsResumeFixture`),
`harness_test.go` (`newTestContext`, `checkNoGoroutineLeak`), `segment_runner.go`
(`postponeSegment`, the "No value present" convention), `internal/storage/storage.go`
(`NewStorage(dir, Options)`), `internal/config/vars.go`, `validate.go`, `config.go`.

## Global Constraints

- **Branch.** `rgo-30-repair-manager`, created from `go-rewrite`, with this plan committed.
  Commits `go/<area>: ... (RGO-30)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: `// Java: RepairManager.<method>` above each ported method; same branches in
  the same order; extend the `// Java member | Go member | Notes` table at the top of
  `repair_manager.go` and replace its "The rest of RepairManager | (none yet)" row.
- Tests: `TestRepairManager_<javaName>`; Go-only tests end in `GoExtra`. Every test calls
  `checkNoGoroutineLeak(t)` first. `go test -race -count=10 -run TestRepairManager ./internal/service`
  passes.
- **Existing `service` test helpers: reuse, never redeclare.** Run
  `grep -h '^func [a-z]' internal/service/*_test.go` before adding any. Already there and
  relevant: `newTestContext`, `newRepairManagerForTest`, `newRepairRunnerFixture` (and its
  `getRun`, `setRun`, `setRunState`, `newRunner`), `segmentsHasRunner`, `segmentsBusyCluster`,
  `segmentsStubRing`, `segmentsRepairs`, `segmentsRunState`, `segmentsSetRunning`,
  `testClock`, `testMetrics`, `testFacade`, `testFactory`, `resetSegmentRunners`,
  `shortSleeps`. New helpers in this ticket take a `manager` prefix.
- No new dependencies.

## Decisions (builder's calls)

1. **Leader election in `abortSegment` is dropped** (ticket scope: `takeLead`/`renewLead`/
   `releaseLead` and their timers/counters are distributed-only). On single-instance storage
   Java's `takeLead` is always true, so the first branch reduces to "read the unit, postpone the
   segment". Keep the unit read (a missing unit is still an error, as Java's `getRepairUnit`
   throws) and comment the dropped `leaderElectionId`/`takeLead`/`releaseLead` lines and the
   `catch (AssertionError)` with `// dropped: distributed-only`. Java's
   `RepairManager.takeLead`, `renewLead`, `releaseLead` timers and `takeLead.failed`,
   `renewLead.failed` counters therefore do not exist in Go: Task 4 notes this in RGO-41.
   (SegmentRunner kept its own, RGO-23; not touched here.)
2. **Signatures** (exported: RGO-39's resource calls them):
   - `func (m *RepairManager) AbortSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, error)`
     — `// Java: RepairManager.abortSegment`. Missing segment (first or final read) or missing
     run → `&core.ReaperError{Message: "No value present"}` (Java's `Optional.get()`, the
     `segment_runner.go` convention). Branch: `segment.CoordinatorHost == "" || segment.State == core.SegmentStateDone`
     → unit read, then `postponeSegment(ctx, m.appCtx, segment)`; else
     `m.abortSegments(ctx, []core.RepairSegment{segment}, run)`. Returns the segment re-read
     from storage.
   - `func (m *RepairManager) UpdateRepairRunIntensity(ctx context.Context, repairRun core.RepairRun, intensity float64) (core.RepairRun, error)`
     — builds `repairRun.With().WithIntensity(intensity).Build(repairRun.ID)` and stores it with
     the existing `m.updateRepairRun` (false → `failed updating repair run <id>`). Java passes
     `Optional.of(false)` (do not update the segments); the Go DAO has one `UpdateRepairRun`
     that ignores that flag (RGO-09 plan decision 3), so call it plainly and say so in a comment.
   - `func (m *RepairManager) CountRepairRunnersForCluster(clusterName string) int` — counts
     `repairRunnersSnapshot()` entries whose `GetClusterName() == clusterName` (Java reads
     `runner.getCluster().getName()`; the Go runner keeps the same name in `clusterName`).
3. **The ticket is out of date on intensity states.** "Only allowed in certain states. Copy
   them" — current Java's `RepairManager.updateRepairRunIntensity` has no state check; the
   PAUSED-only check is in `RepairRunResource.modifyIntensity` (RGO-39's table says "Only when
   PAUSED (check)"). Port no check here; Task 4 puts a line in RGO-39 saying the resource owns it.
4. **Second constructor.** Java's public `create(context, executor, retryDelay, unit,
   maxParallelRepairs, repairRunDao)` builds the facade from the context. Go:
   `func NewRepairManagerFromContext(appCtx *AppContext, retryDelay time.Duration, maxParallelRepairs int, repairRunDao storage.RepairRunDAO) *RepairManager`
   returns `NewRepairManager(appCtx, appCtx.ClusterFacade, ...)`. `// Java: RepairManager.create (public overload)`.
   No executor, no thread count (concurrency-caps decision).
5. **`Close` waits with a timeout.** Add field `closeTimeout time.Duration`, set to
   `defaultRepairManagerCloseTimeout = 30 * time.Second` (Dropwizard's default
   `shutdownGracePeriod`) in `NewRepairManager`. `Close` keeps its current steps (mark closed,
   cancel, stop timers) and then waits for `m.wg` at most `closeTimeout`; on timeout it logs at
   Warn `Repair manager stopped waiting for its goroutines after <timeout>` and returns. A second
   `Close` must not panic (calling `cancel` and stopping an empty timer map twice is fine; the
   wait helper must not leak a goroutine per call beyond the one waiting on `wg`, which ends when
   `wg` does). Java's `shutdownNow` does not wait at all: this is the ticket's "matching
   Dropwizard's lifecycle stop".
6. **`REAPER_REPAIR_RUN_THREADS` becomes ignored** (concurrency-caps note). In
   `internal/config`: delete `Config.RepairRunThreadCount`, its `requiredInt` load, and its
   `SupportedVars` entry; add `{Name: "REAPER_REPAIR_RUN_THREADS", Default: "15"}` to
   `IgnoredVars` and, in `ignoredReasons`, the reason exactly:
   `Go runs one goroutine per repair and segment runner; concurrency is limited by REAPER_MAX_PARALLEL_REPAIRS and one segment per node`.
   Then a set value other than `15` warns at startup and an invalid value (`x`) no longer fails
   `Load`. Remove the field from `enginetest.TestConfig`, `enginetest/config_test.go` and
   `service/harness_internal_test.go`; remove the env var's rows from `config_test.go`
   (defaults, overrides, invalid values, required list). Remove `envRepairRunThreads` if unused.
7. **Test translation.** Java spies on `abortSegments` and stubs `startRepairRun`; Go has real
   SQLite and no spies, so tests assert on storage instead:
   - Java's mocked `getSegmentsWithState(any, any)` answers the same segment for RUNNING and for
     STARTED, so `abortSegments` runs twice. Go stores two segments (`AddRunWithSegments(..., 2)`),
     one RUNNING and one STARTED, both with coordinator host `127.0.0.1` and a start time.
     "abortSegments invoked twice with a non-empty list" becomes "both segments are NOT_STARTED";
     "never invoked" becomes "both keep their state".
   - Java stubs `startRepairRun` so no runner runs. Go lets the real runner start; call
     `segmentsBusyCluster` first so its first pass arms a retry (1 h) and starts nothing.
   - The two distributed-only cases become `t.Skip("dropped: distributed-only: needs IDistributedStorage leader election")`.
   - `countRepairRunnersPerClusterTest`: Java's loop bound re-draws `random.nextInt(10) + 2` each
     iteration; Go draws each cluster's count once with `rand.IntN(10) + 2` (`math/rand/v2`) and
     comments the change. Runs are stored (`AddRunWithSegments(..., 1)` on a unit per run) and
     started with `StartRepairRun` on a manager with `maxParallelRepairs = 100`. Both clusters'
     runners must stay registered: route every segment to `127.0.0.1` with
     `segmentsBusyCluster`, wait (poll, 5 s) until `pendingRetries()` equals the total number of
     runs, then assert the counts.
8. **Restart test (acceptance criterion).** Uses a file DB: `dir := t.TempDir()`,
   `storage.NewStorage(dir, storage.Options{Clock: clock})`. Phase 1 stores a cluster, a unit
   (`UnitNodes("127.0.0.1")`, `UnitTables("reaper")`, `UnitTimeout(30)`) and a run with one
   segment, the run RUNNING and its segment RUNNING on coordinator `127.0.0.1`, then closes the
   store. Phase 2 opens a new `Storage` on the same `dir` and builds the context with
   `newTestContext(t)` then replaces `ctx.Storage` with it (close it at cleanup), stubs the ring
   with `segmentsStubRing(t, ctx, 0, "127.0.0.1")` and succeeding repairs with
   `segmentsRepairs(t, ctx, 0, nil, "127.0.0.1")`, makes a manager with
   `newRepairManagerForTest(t, ctx, time.Millisecond)` (plus `resetSegmentRunners`,
   `shortSleeps` as `segmentsResumeFixture` does), and calls `ResumeRunningRepairRuns`. Assert:
   right after the call the segment is NOT_STARTED with no coordinator host and a runner is
   registered; then (poll, 10 s) the fake proxy received `TriggerRepair` for it and the run
   reaches DONE. Name: `TestRepairManager_resumeAfterRestartFileDBGoExtra`. If phase 2's
   storage needs its clock to be the context's, build the fake clock first and pass it to both.
9. **Locks.** New code that reads the registry goes through `repairRunnersSnapshot()`; nothing
   new takes `repairRunnersMu` while holding `m.mu` (Note from RGO-26).

## Review Focus

1. **`abortSegment` on a segment with no coordinator** (NOT_STARTED, never run): postponed via
   `postponeSegment` (fail count +1, stays NOT_STARTED), no error.
   `TestRepairManager_abortSegmentGoExtra` row "no coordinator".
2. **`abortSegment` on a DONE segment**: Java takes the first branch and postpones it back to
   NOT_STARTED (that is what the UI's abort button does to a DONE segment). Row "done".
3. **`abortSegment` with an unknown segment or run id**: `*core.ReaperError` "No value
   present", nothing written. Rows "unknown segment", "unknown run".
4. **`Close` with a goroutine that ignores cancellation**: returns after `closeTimeout` with the
   Warn log, does not hang. `TestRepairManager_closeTimeoutGoExtra` (set `m.closeTimeout = 50*time.Millisecond`,
   start a tracked goroutine via `startTrackedLocked` that blocks on a test channel, assert
   `Close` returns within 1 s, then release the channel so the leak check passes).
5. **`REAPER_REPAIR_RUN_THREADS=x`** used to fail startup; it must now load and warn. Config
   test rows (Task 3).

---

### Task 1: abortSegment, updateRepairRunIntensity, countRepairRunnersForCluster

**Files:** `go/internal/service/repair_manager.go`, `repair_manager_test.go`.

**Interfaces:** produces `AbortSegment`, `UpdateRepairRunIntensity`,
`CountRepairRunnersForCluster`, `NewRepairManagerFromContext` (Decisions 2, 4).

- [ ] **Step 1: Failing tests**
  - `TestRepairManager_updateRepairRunIntensityTest`: stored run (intensity 0.5), update to 0.1
    → returned `ID == run.ID`, `Intensity == 0.1`, stored run's intensity 0.1.
  - `TestRepairManager_updateRepairRunIntensityMissingGoExtra`: run never stored → error text
    `failed updating repair run <id>`.
  - `TestRepairManager_countRepairRunnersPerClusterTest` (Decision 7).
  - `TestRepairManager_abortSegmentGoExtra`: table over Review Focus 1–3 plus "running": a
    RUNNING segment with coordinator `127.0.0.1` → NOT_STARTED via `abortSegments`; the returned
    segment equals the stored one.
  - `TestRepairManager_newRepairManagerFromContextGoExtra`: the manager's `clusterFacade` is
    `ctx.ClusterFacade`.
- [ ] **Step 2: Run** `go test -race -run TestRepairManager ./internal/service` — FAIL (undefined).
- [ ] **Step 3: Implement** Decisions 1–4 and 9; extend the `// Java:` table.
- [ ] **Step 4: Run** `go test -race -count=10 -run TestRepairManager ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port RepairManager abortSegment, intensity and runner count (RGO-30)`.

### Task 2: Resume ports, restart test, bounded Close

**Files:** `go/internal/service/repair_manager.go`, `repair_manager_test.go`.

- [ ] **Step 1: Failing/new tests**
  - `TestRepairManager_abortRunningSegmentWithNoLeader`,
    `TestRepairManager_doNotAbortRunningSegmentWithLeader`: skipped (Decision 7).
  - `TestRepairManager_doNotAbortRunningSegmentWithRepairRunnerAndNoDistributedStorage`: runner
    registered with `m.addRunner(&RepairRunner{repairRunID: run.ID, clusterName: ...})`, RUNNING
    run with the RUNNING + STARTED segments → after `ResumeRunningRepairRuns` both segments keep
    their states and the registered runner is the same pointer.
  - `TestRepairManager_abortRunningSegmentWithNoRepairRunnerAndNoDistributedStorage`: same data,
    no runner → both segments NOT_STARTED, runner registered.
  - `TestRepairManager_resumeAfterRestartFileDBGoExtra` (Decision 8).
  - `TestRepairManager_closeTimeoutGoExtra` (Review Focus 4) and
    `TestRepairManager_closeTwiceGoExtra` (second `Close` returns, no panic).
- [ ] **Step 2: Run** them — the port cases may already pass (RGO-26 ported resume); the Close
  tests FAIL (no `closeTimeout`).
- [ ] **Step 3: Implement** Decision 5. If a port case fails, fix the port toward Java.
- [ ] **Step 4: Run** `go test -race -count=20 -run TestRepairManager ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port RepairManagerTest resume cases, file-DB restart test and bounded Close (RGO-30)`.

### Task 3: REAPER_REPAIR_RUN_THREADS ignored

**Files:** `go/internal/config/config.go`, `vars.go`, `validate.go`, `config_test.go`,
`validate_test.go`, `go/internal/testutil/enginetest/config.go`, `config_test.go`,
`go/internal/service/harness_internal_test.go`, the `// Java:` table line in `repair_manager.go`
that mentions `Config.RepairRunThreadCount`.

- [ ] **Step 1: Failing tests** in `validate_test.go`'s `TestIgnoredVarWarnings`: a `warns` row
  `{"REAPER_REPAIR_RUN_THREADS", "4", <Decision 6 reason>}`, a `quiet` row
  `{"RUN_THREADS at default", []string{"REAPER_REPAIR_RUN_THREADS=15"}, memory}`; in
  `config_test.go`, a case that `Load` with `REAPER_REPAIR_RUN_THREADS=x` succeeds.
- [ ] **Step 2: Run** `go test ./internal/config` — FAIL.
- [ ] **Step 3: Implement** Decision 6.
- [ ] **Step 4: Run** `go build ./... && go test ./internal/config ./internal/testutil/... ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/config: ignore REAPER_REPAIR_RUN_THREADS with a warning (RGO-30)`.

### Task 4: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes; `grep -c '^func TestRepairManager_[a-z]' internal/service/repair_manager_test.go`
  counts all 6 Java names.
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria and porting rules.
- [ ] **Step 3: Forward notes**, each a "Note from RGO-30" section:
  - RGO-41: `RepairManager.takeLead`, `renewLead`, `releaseLead` timers and
    `takeLead.failed`/`renewLead.failed` counters do not exist (Decision 1); list them as removed.
  - RGO-39: `UpdateRepairRunIntensity` has no state check — the resource's PAUSED check is the
    only one (Decision 3); `AbortSegment` returns "No value present" `*core.ReaperError` for an
    unknown run/segment, which the resource must map as Java does (check
    `RepairRunResource.abortRepairRunSegment`).
  - RGO-43: wiring builds the manager with `NewRepairManagerFromContext` (or `NewRepairManager`),
    calls `ResumeRunningRepairRuns` at startup, and `Close` at shutdown (bounded by
    `defaultRepairManagerCloseTimeout`); `REAPER_REPAIR_RUN_THREADS` is in `IgnoredVars`.
  - RGO-32/34: `CountRepairRunnersForCluster` and the exported API names, if they use them.
  Commit `go/docs: forward notes from RGO-30 (RGO-30)`.

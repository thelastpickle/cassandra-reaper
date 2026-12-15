# RGO-30: RepairManager

**Estimate:** 2d · **Depends on:** RGO-26 · **Spec:** Architecture → Repair engine; Open question (concurrency caps)

## Scope
Complete `internal/service/repair_manager.go` (`service/RepairManager.java`, 581 lines). RGO-25
already did the executor, runner registry, `scheduleRetry`, `submitSegment`, and `removeRunner`.
- `create(...)`: two constructors. Keep `repairRunThreads` and `maxParallelRepairs` as given
  (README "Open decisions").
- `resumeRunningRepairRuns()`: on startup, resume RUNNING runs and handle PAUSED ones. Drop the
  leader-election paths (`takeLead`/`renewLead`/`releaseLead` and their timers and counters,
  which are distributed-only), but keep the single-instance branches of
  `abortAllRunningSegmentsWithNoLeader` ("no repair runner and no distributed storage" → abort),
  `abortAllRunningSegmentsInKnownPausedRepairRuns`, `resumeUnknownPausedRepairRuns`,
  `abortSegmentsWithNoLeader[Incremental|NonIncremental]`, and `repairUnitIsNonSubrangeIncremental`.
  Comment each dropped branch with `// dropped: distributed-only`.
- `abortSegment(runId, segmentId)`, `abortSegments(segments, run)`
- `startRepairRun(run)`: NOT_STARTED and PAUSED → RUNNING, with the state checks and error messages.
- `startRunner`, `countRepairRunnersForCluster`, `pauseRepairRun`, `abortRepairRun`
- `updateRepairRunIntensity(run, intensity)`: only allowed in certain states. Copy them.
- `clearAllRepairRunners`, `close()`: cancel the runners' contexts and wait for goroutines with a
  timeout, matching Dropwizard's lifecycle stop.

## Tests
Port `RepairManagerTest` (6 cases): `abortRunningSegmentWithNoLeader` and
`doNotAbortRunningSegmentWithLeader` are distributed-only, so skip them with a reason unless they
reduce to the single-instance path. Port `doNotAbortRunningSegmentWithRepairRunnerAndNoDistributedStorage`,
`abortRunningSegmentWithNoRepairRunnerAndNoDistributedStorage`, `updateRepairRunIntensityTest`,
and `countRepairRunnersPerClusterTest`.

## Acceptance criteria
- Ported cases pass under `-race`.
- On restart with a RUNNING run in the DB, the run resumes and its RUNNING segments are aborted,
  then retried. Integration test using a file DB.


## Note from the concurrency-caps decision (2026-12-15)

The user removed the `REAPER_REPAIR_RUN_THREADS` pool (spec "Open question", README "Open
decisions"). Replace "Keep `repairRunThreads` ... as given" in the scope: `create` takes no thread count.
Keep `maxParallelRepairs`. In `internal/config`, move `REAPER_REPAIR_RUN_THREADS` from a parsed
setting (`Config.RepairRunThreadCount`, `requiredInt`) to the ignored variables, with the reason
"Go runs one goroutine per repair and segment runner; concurrency is limited by
REAPER_MAX_PARALLEL_REPAIRS and one segment per node", so a set value warns at startup instead of
failing or being honoured. Update RGO-02/03's tests accordingly. Java's
`InstrumentedScheduledExecutorService` metrics for that pool: keep `submitted`, `running`,
`completed` and `duration` as counters/timer around the goroutines if RGO-41's name list has
them, drop the pool-only ones; note which in RGO-41.

## Note from RGO-25

- `internal/service/repair_manager.go` already holds the subset RepairRunner calls:
  `NewRepairManager(appCtx, clusterFacade, retryDelay, maxParallelRepairs, repairRunDao)`, the
  registry (`repairRunners` under `repairRunnersMu`, `repairRunnersSnapshot`, `addRunner`,
  which puts only if absent, `removeRunner`, `clearAllRepairRunners`), `scheduleRetry`,
  `submitSegment` and `Close`. Add the rest of the class to the same file, and extend its
  `// Java: RepairManager` table.
- Wiring passes `retryDelay = RepairManagerSchedulingIntervalSeconds` seconds, as Java's
  `create` does. `Config.RepairRunThreadCount` is not read. Move its env var to the ignored
  list here.
- Goroutines run under the manager's own context; `Close` cancels it, drops armed retries and
  waits. `AppContext.RepairManager` is the field the engine reads.
- `pendingRetries()` reports the armed retry timers, for tests.

## Note from RGO-26

- Already ported in `internal/service/repair_manager.go` (the RepairRunner tests drive them):
  `ResumeRunningRepairRuns(ctx)` with `abortAllRunningSegmentsWithNoLeader`,
  `resumeUnknownRunningRepairRuns`, `abortAllRunningSegmentsInKnownPausedRepairRuns`,
  `resumeUnknownPausedRepairRuns`, `abortSegmentsWithNoLeader[Incremental|NonIncremental]`,
  `repairUnitIsNonSubrangeIncremental`, `abortSegments`; `StartRepairRun(ctx, run)` and
  `startRepairRunLocked`; `startRunner(ctx, run)` and `startRunnerLocked`; `PauseRepairRun`;
  `AbortRepairRun`; `updateRepairRun` (false → `failed updating repair run <id>`). Also
  `onSegmentDone` (Java's `addCallback` → `handleResult`) and the test-only `submitSegmentHook`.
- Remaining scope: `abortSegment(runId, segmentId)`, `updateRepairRunIntensity`,
  `countRepairRunnersForCluster`, the config change for `REAPER_REPAIR_RUN_THREADS`, the
  `RepairManagerTest` ports and the file-DB restart test. `create`'s constructors and `close` as
  scoped above; `Close` already cancels, drops armed retries and waits (no timeout yet).
- Locks: `startRunnerLocked` takes `m.mu` while holding `repairRunnersMu`. Keep that order:
  never take `repairRunnersMu` while holding `m.mu`.
- Java's lock is reentrant, Go's is not: from a section holding `repairRunnersMu`, call the
  `...Locked` variants.
- Known race kept from Java: `RepairRunner.UpdateLastEvent` reads the run and writes it back,
  so a `PauseRepairRun` landing between the two is overwritten (run back to RUNNING). It did
  not show in 200 `-race` runs of `testTooManyPendingCompactions`; a fix would change storage
  semantics and belongs to a decision, not a port.

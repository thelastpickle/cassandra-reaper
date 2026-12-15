# RGO-34 Heart and PurgeService Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port the single-instance paths of `service/Heart.java` (percent-repaired collection
for incremental schedules), the percent-repaired part of `service/MetricsService.java`, and
`service/PurgeService.java`, with `HeartTest.testBeat_memoryStorage` and the 3
`PurgeServiceTest` cases.

**Architecture:** `internal/service/heart.go`: `Beat` starts one tracked goroutine (unless one
is already updating) that lists clusters and collects per node in plain goroutines (the
ForkJoinPool(64) is removed: concurrency-caps note). `internal/service/metrics_service.go`
holds only `GrabAndStorePercentRepairedMetrics`. `internal/service/purge_service.go` is a
direct translation. Scheduling both on timers is RGO-43's.

**Tech Stack:** Go 1.26 stdlib; `internal/service`, `internal/storage`, `internal/management`,
`internal/config`, `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-34-heart-purge.md` (all "Note from" sections, including the
concurrency-caps note and RGO-17's); README "Porting rules", "Ported tests".

Java sources: `service/Heart.java`, `service/MetricsService.java` (lines 151–186 and
`getNode`), `service/PurgeService.java`, `HeartTest.java` (`testBeat_memoryStorage`; 7
distributed cases), `PurgeServiceTest.java` (3 cases), `ReaperApplicationConfiguration.java`
(`getNumberOfRunsToKeepPerUnit` default 50, `getPurgeRecordsAfterInDays` default 30,
`getPercentRepairedCheckIntervalMinutes` default 30), `src/server/src/main/docker/cassandra-reaper.yml`.

Merged Go code to read first: `internal/service/context.go` (the `ClusterFacade` interface,
`CollectPercentRepairedMetrics`), `repair_unit_service.go` (`GetTablesToRepair`),
`repair_manager.go` (`Close`'s bounded wait pattern), `segment_runner.go` (`javaLong` and other
numeric helpers), `internal/management/factory.go` (`HostConnectionCounters`), `metrics.go`
(`GenericMetric`), `internal/storage/storage.go` (`StorePercentRepairedMetric`,
`GetPercentRepairedMetrics`), `repair_run_dao.go` (`GetRepairRunsForCluster`,
`DeleteRepairRun`), `internal/config/config.go`, `internal/testutil/enginetest/facade.go`,
`harness_test.go`.

## Global Constraints

- **Branch.** `rgo-34-heart-purge`, created from `go-rewrite`, with this plan committed.
  Commits `go/<area>: ... (RGO-34)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: `// Java: <Class>.<method>` markers; same branches in the same order; Java's
  log texts verbatim; a `// Java member | Go member | Notes` table at the top of each file;
  `// dropped: distributed-only` on each removed distributed/collocated/sidecar branch.
- Tests: `TestHeart_<javaName>`, `TestPurgeService_<javaName>`; Go-only tests end in `GoExtra`.
  The 7 `testBeat_distributedStorage_*` cases are `t.Skip("dropped: distributed")`.
  `MetricsServiceTest` is not ported (tpstats, dropped, latencies only): say so in the
  `metrics_service.go` table and the final report. Every test calls `checkNoGoroutineLeak(t)`
  first. `go test -race -count=10 -run 'TestHeart|TestPurgeService|TestMetricsService' ./internal/service` passes.
- **Existing `service` test helpers: reuse, never redeclare.** Run
  `grep -h '^func [a-z]' internal/service/*_test.go` first. New helpers take a `heart` or
  `purge` prefix.
- No new dependencies.

## Decisions (builder's calls)

1. **Heart API.**
   - `func NewHeart(appCtx *AppContext) *Heart` — `// Java: Heart.create(context)`.
     `DEFAULT_MAX_FREQUENCY`, `lastBeat`, `lastMetricBeat` and the
     `create(context, maxBeatFrequencyMillis)` overload only serve distributed paths: dropped
     (comment). Keep `lastPercentRepairedBeat` (`atomic.Int64` of epoch millis, initialised
     to `appCtx.Clock.Now()` minus 1 h) and `updatingNodeMetrics` (`atomic.Bool`).
   - `func (h *Heart) Beat()` — Java's `synchronized`: guard with a `sync.Mutex`. Non-distributed
     branch only: if `!updatingNodeMetrics.Swap(true)`, start a tracked goroutine that times
     `metrics.Name("io.cassandrareaper.service.Heart", "updatingNodeMetrics")` (Timer), lists
     clusters (`appCtx.Storage.ClusterDao().GetClusters(ctx)`), runs
     `updateMetricsForClusters(ctx, appCtx.ClusterFacade, clusters)`, and in a `defer` sets the
     flag back to false. A `GetClusters` error is logged at Error
     `Failed listing clusters for heartbeat` (Java would surface it in the swallowed
     ForkJoinTask; Go must not lose it silently; Go-only log line, recorded as such).
   - `func (h *Heart) isCurrentlyUpdatingNodeMetrics() bool`.
   - `func (h *Heart) Close()` — Java's `shutdown(); awaitTermination(10s); shutdownNow()`:
     mark closed (a later `Beat` does nothing; Java would throw
     `RejectedExecutionException` out of `beat`; record the deviation), wait for the tracked
     goroutines at most `heartCloseTimeout = 10 * time.Second`, then cancel the Heart's
     context. Idempotent. Follow `RepairManager.Close`'s waiter pattern (one waiter goroutine).
2. **`updateMetricsForClusters`** (`// Java: Heart.updateMetricsForClusters`): one goroutine
   per ACTIVE cluster (Java `parallelStream`), each calling `clusterFacade.GetLiveNodes`; error →
   Error log `Couldn't list live nodes in cluster <name>`. Live hostnames filtered by
   `appCtx.ManagementConnectionFactory.GetHostConnectionCounters().GetSuccessfulConnections(h) >= 0`,
   then one goroutine per node (`core.Node{ClusterName: cluster.Name, Hostname: h}`) calling
   `updatePercentRepairedForNode(ctx, node, cluster)`; its error → Error log
   `Couldn't extract metrics for node <host> in cluster <name>`. Wait for all before
   returning. `isDistributedAndCollocated()` is always false: drop the `updateMetricsForNode`
   call with `// dropped: distributed-only`.
3. **`updatePercentRepairedForNode`**: `canPerformBeat(lastPercentRepairedBeat, interval)` is
   `last + interval <= now` (millis, `appCtx.Clock`), interval =
   `Config.PercentRepairedCheckIntervalMinutes` minutes. Then for each schedule of
   `RepairScheduleDao().GetRepairSchedulesForClusterIncremental(ctx, cluster.Name, true)` call
   `metricsService.GrabAndStorePercentRepairedMetrics(ctx, node, sched)`; a `*core.ReaperError`
   → Error log `Couldn't extract % repaired metrics for node <host> in cluster <name>` and go
   on; any other error is returned (Java's RuntimeException reaches the per-node catch). After
   the loop set `lastPercentRepairedBeat = now`. **Keep Java's shared, unsynchronised
   check-then-set**: the beat timestamp is per Heart, not per node, so nodes whose goroutine
   checks after another one's set are skipped until the next interval; comment it. A storage
   error listing schedules is returned.
4. **`Config.PercentRepairedCheckIntervalMinutes`**: RGO-32 added it (default 30, not from the
   environment). If it is missing, add it the same way. Add
   `Config.NumberOfRunsToKeepPerUnit int` = 50 the same way: the Java image's
   `cassandra-reaper.yml` sets neither, so Java always uses the defaults; no env var (ticket's
   "add it to RGO-02 if it isn't there" resolves to a config field without a variable; say so
   in a comment and in the RGO-02 ticket's forward note).
5. **MetricsService.**
   `type MetricsService struct { appCtx *AppContext; repairUnitService *RepairUnitService }`,
   `func NewMetricsService(appCtx *AppContext) *MetricsService`,
   `func (s *MetricsService) GrabAndStorePercentRepairedMetrics(ctx context.Context, node core.Node, sched core.RepairSchedule) error`.
   `getNode(Optional)` collapses to the given node (the empty Optional is sidecar-only:
   dropped). Steps as Java: unit from the DAO; `tables := GetTablesToRepair(ctx, cluster, unit)`
   (cluster from `ClusterDao().GetCluster(node.ClusterName)`, Java's `node.getCluster().get()`);
   `appCtx.ClusterFacade.CollectPercentRepairedMetrics(ctx, node, unit.KeyspaceName)`; Debug log
   `Grabbed the following percent repaired metrics: <metrics>`; keep metrics whose
   `MetricScope` is in `tables`; the minimum `Value` (stable: first of equal values, as Java's
   sorted-then-`reduce((a, b) -> a)`); if found, `Storage.StorePercentRepairedMetric` with
   cluster/keyspace from the unit, table = the metric's scope, node hostname, schedule id, and
   percent = Java's `(int) double` cast (NaN → 0, saturating at int32 bounds; add
   `javaIntFromDouble(f float64) int32` next to `javaLong` if no helper exists).
6. **PurgeService.** `func NewPurgeService(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *PurgeService`,
   `func (s *PurgeService) PurgeDatabase(ctx context.Context) (int, error)`, unexported
   `purgeRepairRunsByHistoryDepth`, `purgeRepairRunsByDate`; `purgeMetrics` dropped
   (distributed/sidecar only, comment). Runs listed once per cluster with
   `GetRepairRunsForCluster(ctx, name, 0)` (0 → 1000, Java's `Optional.empty()` →
   `limit.orElse(1000)`). Keep Java exactly:
   - by date: terminated runs whose `EndTime` is strictly before `now - purgeRecordsAfterInDays`
     days (`AddDate(0, 0, -n)`), deleted in list order;
   - by depth: terminated runs grouped by unit; each group sorted by `EndTime` descending
     (stable sort); delete from index `numberOfRunsToKeepPerUnit` on;
   - both passes use the **same** list, so a run deleted by date may be "deleted" again by
     depth: Java counts it twice. Keep counting every `DeleteRepairRun` call (ignore the found
     flag); comment it. Group iteration order (Java `HashMap` of UUIDs) does not affect the
     count or the deleted set: plain map iteration is fine.
   - Java's `getEndTime().compareTo` NPEs on a terminated run without end time; Go treats a
     zero `EndTime` as the oldest (sorts last, and is "before" any date). Record as a deviation
     (only reachable with hand-edited data).
7. **Test translation.**
   - `TestHeart_testBeat_memoryStorage`: `newTestContext`, an ACTIVE cluster `test` stored;
     `Beat()` then `Close()`; assert the facade's `GetLiveNodes` was called once for it
     (`testFacade(t, ctx).CallCount("GetLiveNodes") == 1`; Java verifies `getClusters()` once).
   - Acceptance test `TestHeart_percentRepairedGoExtra`: cluster `test`, incremental unit on
     keyspace `ks` with tables `t1`, `t2`; an incremental schedule; facade stubs:
     `GetLiveNodesFn` → `127.0.0.1`, `127.0.0.2`; `CollectPercentRepairedMetricsFn` returns,
     per node, metrics for `t1`, `t2` and a table `other` not in the unit (e.g. 127.0.0.1:
     t1 80, t2 40.7, other 10); tables via whatever `GetTablesToRepair` reads (stub
     `GetTablesForKeyspaceFn`). After `Beat`/`Close`: `GetPercentRepairedMetrics(test, schedID, 0)`
     holds, per node, table `t2` with percent `40` (min, truncated), node hostname, schedule id.
     Hosts counted < 0 in `HostConnectionCounters` are skipped (one sub-case).
   - `TestHeart_beatWhileUpdatingGoExtra`: a blocking `GetLiveNodesFn`; a second `Beat` while
     the first runs starts nothing (`GetLiveNodes` count stays 1); release; `Close`.
   - `TestHeart_closeTimeoutGoExtra`: as RGO-30's close-timeout test (set the timeout field to
     50 ms; a `GetLiveNodesFn` that ignores ctx and blocks on a test channel).
   - Purge tests: real SQLite. Store cluster `test`, a unit per run (`testPurgeByDate`,
     `testSkipPurgeOngoingRuns`) or one unit (`testPurgeByHistoryDepth`), and the runs with the
     Java start/end/pause times relative to the fake clock. Config: by-date test
     `PurgeRecordsAfterInDays = 1` (and `NumberOfRunsToKeepPerUnit` stays 50); by-depth test
     `NumberOfRunsToKeepPerUnit = 5` and `PurgeRecordsAfterInDays = 30` (the Java test's
     `new ReaperApplicationConfiguration()` default; runs end 0–19 days ago, so the by-date
     pass purges none and the 15 all come from depth);
     skip-ongoing: `PurgeRecordsAfterInDays = 1`, PAUSED runs → 0. Assert the returned counts
     (9, 15, 0) and that exactly those runs are gone from storage.

## Review Focus

1. **Both purge settings at 0**: nothing listed, nothing deleted, returns 0.
   `TestPurgeService_disabledGoExtra`.
2. **Runs of several units under one cluster with depth 2**: each unit keeps its 2 latest
   terminated runs; RUNNING and NOT_STARTED runs are never deleted.
   `TestPurgeService_depthPerUnitGoExtra`.
3. **A node whose metrics call fails** (`CollectPercentRepairedMetricsFn` error for one host):
   the other node's metric is still stored, the failure is logged, the Heart is free for the
   next beat (`isCurrentlyUpdatingNodeMetrics()` false after). Part of
   `TestHeart_percentRepairedGoExtra`.
4. **Percent check interval**: a second `Beat` right after the first completed stores
   nothing new (interval 30 min not elapsed); after advancing the fake clock 30 min it does.
   `TestHeart_percentRepairedIntervalGoExtra`.
5. **Non-incremental schedules and non-ACTIVE clusters** are ignored (no metrics call).
   `TestHeart_skipsNonIncrementalGoExtra`.

---

### Task 1: PurgeService

**Files:** create `go/internal/service/purge_service.go`, `purge_service_test.go`; modify
`internal/config/config.go` (+ its test) for `NumberOfRunsToKeepPerUnit`.

- [ ] **Step 1: Failing tests**: the 3 Java cases, Review Focus 1–2, a config test that
  `Load` yields `NumberOfRunsToKeepPerUnit == 50`.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 4 (purge field) and 6.
- [ ] **Step 4: Run** `go test -race -count=10 -run TestPurgeService ./internal/service && go test ./internal/config` — PASS.
- [ ] **Step 5: Commit** `go/service: port PurgeService (RGO-34)`.

### Task 2: MetricsService percent repaired and Heart

**Files:** create `go/internal/service/metrics_service.go`, `heart.go`, `heart_test.go`
(MetricsService is exercised through Heart; add `metrics_service_test.go` only for the cast
helper if one is added).

- [ ] **Step 1: Failing tests**: `testBeat_memoryStorage`, the 7 skipped distributed cases,
  the acceptance test and Review Focus 3–5, `beatWhileUpdating`, `closeTimeout`.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 1, 2, 3, 4 (interval field if missing), 5.
- [ ] **Step 4: Run** `go test -race -count=20 -run 'TestHeart|TestMetricsService' ./internal/service` — PASS.
- [ ] **Step 5: Commit** `go/service: port Heart percent-repaired collection and MetricsService (RGO-34)`.

### Task 3: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes.
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria and porting rules.
- [ ] **Step 3: Forward notes** ("Note from RGO-34"):
  - RGO-41: Heart's `runningThreadCount`, `activeThreadCount`, `queuedTaskCount`,
    `queuedSubmissionCount` gauges removed (ForkJoinPool gone); `Heart.updatingNodeMetrics`
    timer kept.
  - RGO-43: `NewHeart`, `Beat` at a fixed rate of 10 s from 0, `Close` at shutdown (≤ 10 s);
    `NewPurgeService(...).PurgeDatabase` at a fixed delay of 1 h from 0, logging
    `Purged <n> repair runs from history`.
  - RGO-39: `POST /repair_run/purge` calls `PurgeDatabase`.
  - RGO-02: `NumberOfRunsToKeepPerUnit` and `PercentRepairedCheckIntervalMinutes` are config
    fields with Java's defaults and no env var (the image never sets them).
  Commit `go/docs: forward notes from RGO-34 (RGO-34)`.

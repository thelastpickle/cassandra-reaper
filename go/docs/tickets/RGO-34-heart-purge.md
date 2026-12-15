# RGO-34: Heart (percent repaired) and PurgeService

**Estimate:** 2d · **Depends on:** RGO-17, RGO-30 · **Spec:** Architecture → Repair engine (`Heart`, `PurgeService`)

## Scope
### Heart (`service/Heart.java`, 335 lines)
Single instance with SQLite storage, so only the non-distributed path stays:
- `beat()`: if not already updating (an atomic flag), run in a goroutine with the
  `updatingNodeMetrics` timer: load clusters and run `updateMetricsForClusters`.
- `updateMetricsForClusters`, then `updatePercentRepairedForNode`: for incremental schedules,
  collect `collectPercentRepairedMetrics(node, keyspace)` through ClusterFacade and store
  `PercentRepairedMetric` (min %repaired across tables) in RGO-11's in-memory store. Port the
  parts of `service/MetricsService.java` this path calls (the percent-repaired logic), but not
  tpstats, dropped, or latencies.
- Java runs these in a ForkJoinPool. Keep its parallelism as a semaphore of the same size.
- `close()`: wait up to 10s.
- Dropped: `saveHeartbeat`, `isDistributed` detection, `updateMetricsForCollocatedModes`, and the
  `registerGauges` thread-pool gauges (`runningThreadCount`, `activeThreadCount`,
  `queuedTaskCount`, `queuedSubmissionCount`). These describe a ForkJoinPool that no longer exists.
  List them in RGO-41 as intentionally removed metrics.
- Scheduling, done in RGO-43: at a fixed rate of 10s starting at 0
  (`ReaperApplication.scheduleHeartbeat`), with `maxBeatFrequency` 60s (`DEFAULT_MAX_FREQUENCY`).

### PurgeService (`service/PurgeService.java`, 153 lines)
- `purgeDatabase()`: by date (`purgeRecordsAfterInDays`) and by history depth (check the config
  key Java uses, e.g. `numberOfRunsToKeepPerUnit`, and add it to RGO-02 if it isn't there). Never
  purge ongoing runs. Returns the count.
- `purgeMetrics()`: distributed/sidecar only, so drop it.
- Scheduling, done in RGO-43: fixed delay 1h starting at 0, logging `Purged {} repair runs from history`.
  `POST /repair_run/purge` calls the same method (RGO-39).

## Tests
- Port `HeartTest.testBeat_memoryStorage`. The 7 `distributedStorage` cases are skipped with
  `dropped: distributed`.
- Port `PurgeServiceTest` (3 cases).
- `MetricsServiceTest` covers only dropped features (tpstats, dropped, latencies). Skip it
  entirely, and note that in the PR.

## Acceptance criteria
- Ported cases pass.
- With an incremental schedule and a fake metrics proxy, a beat stores the expected percent-repaired metric.

## Note from RGO-17
`HttpMetricsProxy.collectGenericMetrics` is not ported: Java's HTTP proxy returns an empty list,
and Heart's percent-repaired path doesn't call it. If a ported Heart method needs it, return an
empty slice. Percent repaired comes from `management.MetricsProxy.CollectPercentRepairedMetrics`
(see RGO-19's note).


## Note from the concurrency-caps decision (2026-12-15)

The user removed the `REAPER_REPAIR_RUN_THREADS` pool (spec "Open question", README "Open
decisions"). Replace "Keep its parallelism as a semaphore of the same size" in the scope: Heart's
ForkJoinPool(64) is removed; collect per node in plain goroutines and wait for them. The dropped
thread-pool gauges listed above stay dropped.

## Note from RGO-32

- `config.Config.PercentRepairedCheckIntervalMinutes` exists and is always 30 (no `REAPER_*`
  variable maps to it in the Java image); Heart reads it for its percent-repaired interval.
  `SchedulingManager` reads the metrics through `Storage.GetPercentRepairedMetrics`.

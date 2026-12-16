# RGO-48: End-to-end full and incremental repair

**Estimate:** 1.5d · **Depends on:** RGO-44 · **Spec:** Verification → End-to-end

## Scope
`go/e2e/`, with the build tag `e2e`, run in a CI job (nightly plus manual dispatch).
1. Environment: 3 Cassandra nodes in one DC with the Management API, using the same compose base
   as RGO-45. Pin the Cassandra version k8ssandra uses by default, plus a 4.1 or 5.0 variant if
   CI time allows. Create a keyspace with RF=3 and a few tables with data
   (`cassandra-stress` or a small generator).
2. Go Reaper image with storage on a volume, plus optionally TLS to the Management API using
   keystores generated as in RGO-14.
3. Scenarios:
   - add the cluster, then run a **full subrange repair** with intensity 1.0 and
     `segmentCountPerNode` 4 to DONE. Check all segments are DONE. Check `/prometheusMetrics`
     shows `segmentsDone == segmentsTotal` for the run.
   - **incremental repair** (non-subrange) to DONE. One segment per node.
   - **pause, resume**: pause mid-run, check no segment starts while paused, resume, run to DONE.
   - **restart mid-run**: kill the Go container with SIGKILL while segments run, start it again,
     and check the run resumes and reaches DONE (RGO-30 resume logic).
   - **schedule**: create a schedule with a trigger time in the past and check that a run
     starts within one SchedulingManager period (60s).
   - **TLS** (if configured): the same full-repair scenario over mTLS.
4. Optional differential check: run the same full repair on Java Reaper against the same cluster,
   one after the other, and compare the segment token boundaries. They must be identical (Goal 2).

## Acceptance criteria
- All scenarios pass in CI.
- The differential check, if done, shows identical segments.

## Note from RGO-41
The family to check is `io_cassandrareaper_service_RepairRunner_segmentsDone` (and
`..._segmentsTotal`) with labels `cluster`, `keyspace` and `repairid`. As in Java, `repairid` is
the **repair unit** id, not the run id (RGO-25). Parse the scrape with `expfmt` rather than by
string matching: number formatting differs from Java (`3` not `3.0`).

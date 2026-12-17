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

## Note from RGO-44
- Build the image with `make -C go image VERSION=<v> IMAGE=<tag>` (runs `make ui` first). Storage
  on a volume: mount it at `/var/lib/cassandra-reaper` (the image's `VOLUME`; `reaper.db` goes in
  `storage/`), owned by 1001:1001, the image's user.
- The binary is PID 1 and handles signals itself: `docker kill -s KILL` for the restart scenario,
  `docker stop` for a clean stop (exits 0 within 30 s).
- No shell or `curl` in the image: poll `/ping` from outside (see
  `go/internal/tools/imagecheck/smoke.sh`), and register clusters through the API or with the
  image's own `register-clusters <host:port,...> <reaperHost> [reaperPort]` command
  (`docker run --rm --network <net> <image> register-clusters ...`).
- TLS keystores: the operator mounts them under `/etc/encryption/{mgmt,server}`; any path works,
  the image only needs it readable by its uid.

## Note from batch 8 (manual testing, 2026-12-17)

Running the server by hand against one local node found three bugs the unit tests missed (fixed
in `c228459f`, `d11d4b37`, `b6b0d161`). Add scenarios that would have caught them:

- **No overlap of runs on one repair unit.** With a manual run of a unit RUNNING (then PAUSED),
  a due schedule on the same unit logs "postponing current schedule trigger" and starts no run;
  once the manual run is DONE or ABORTED, the schedule fires. At no point are two runs of the
  unit RUNNING.
- **Clean logs.** Fail a scenario on any `level=ERROR` line from the Go container that the
  scenario does not expect, in particular "illegal multiple 'COMPLETE'" and
  "RepairRun FAILURE, scheduling retry" after a run reaches DONE.
- **Keep one RF=1 case.** On RF=1 (or a one-node cluster) Cassandra answers `repair-0` for
  every segment ("Nothing to repair for segment"): run one schedule through several runs there
  and check the logs stay clean. The RF=3 scenarios cover real repair sessions.

## Note from RGO-45
- "Same compose base as RGO-45": `go/contract/compose.yaml` (project `reaper-contract`). Its
  `cassandra` service is `k8ssandra/cass-management-api:4.1.12` pinned by digest with
  `USE_MGMT_API=true`, `MAX_HEAP_SIZE=500M`, `HEAP_NEWSIZE=100M`, the Management API on 8080 published
  on a random `127.0.0.1` port; one node only. For three nodes, give `go/e2e/` its own compose file
  (or a compose override) with `CASSANDRA_SEEDS` pointing at the first node, and register the
  cluster with `seedHost=<first service name>` from Reaper on the same network.
- No compose `healthcheck:` for the Go image (no shell): `go/contract/env_test.go` shows the
  host-side wait (`docker compose port`, readiness probe 200, `/ping` 204) and stops waiting as soon
  as any container exits.
- The Go image for tests is built by `make -C go image VERSION=contract IMAGE=cassandra-reaper:contract-go`.

## Note from RGO-46
- Do **not** set `USE_MGMT_API` on the Management API nodes (RGO-46 removed it from
  `go/contract/compose.yaml`): with it the image's entrypoint skips its whole cassandra.yaml setup,
  so `listen_address` stays `localhost`, `CASSANDRA_SEEDS` is ignored, and the node gossips as
  127.0.0.1. Reaper connects to the gossip address, so it reached itself (`/api/v0/...` 404, "no
  host could be reached through HTTP") and every repair failed. Without it the node listens and
  broadcasts on its container address and `CASSANDRA_SEEDS` works for a 3-node ring.
- On one node, RF 1, segments end at once ("nothing to repair"); a run of 70 segments at
  intensity 0.1 lasts about a minute and a half. `go/contract/suite_client_go_*` shows the
  waits (`Request.Until`, `waitRunState`, `waitStartedSegment`).
- Segments of the same run are identical in Java and Go on the same ring (token ranges and
  replicas compared in the `run-segments` contract case): the differential check of scope item 4
  holds on one node already.

## Note from RGO-47
- Pause, resume and abort as the UI sends them (`PUT /repair_run/{id}/state/{PAUSED|RUNNING|ABORTED}`,
  `PUT …/intensity/{i}` on a PAUSED run) behave the same on Java and Go; a run is PAUSED right
  after the PUT, and `PUT …/intensity` on a RUNNING run is refused (both).
- `DELETE /repair_run/{id}?owner=` is accepted on a PAUSED run (202, both servers; the UI only
  shows the button for runs that are neither RUNNING nor PAUSED) and refused on a RUNNING one
  (409). A scenario that cleans up a paused run does not need to abort it first.
- `POST /repair_schedule/start/{id}` starts the schedule's run at once (the run is RUNNING within
  a few seconds, cause `scheduled run (schedule id …)`): a quicker trigger than waiting a
  SchedulingManager period, if the schedule scenario only needs a scheduled run.
- `go/e2e/webui/check.spec.js` takes `LIST_TEXT` (default `reaper_test`), the text the run and
  schedule lists must show; `go/contract/webui_playwright_test.go` shows how to run it in the
  pinned Playwright image on a compose network (`CONTRACT_PLAYWRIGHT=1`).

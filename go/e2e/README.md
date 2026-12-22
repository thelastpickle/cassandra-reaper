# End-to-end repairs

Real repairs on a real cluster: three Cassandra nodes with the Management API and the Go Reaper
image, driven through Reaper's REST API. The scenarios judge behaviour on the running cluster
(runs reach DONE, segments do not start while paused, schedules do not overlap manual runs, the
log stays clean), not agreement with the Java port.

## Running it

```sh
cd go
make e2e                    # build the Go image, then run the scenarios (about 45 minutes)
make e2e E2E_SKIP_IMAGE=1   # reuse the image already tagged cassandra-reaper:e2e-go
```

Needs Docker with Compose v2 and about 5 GiB of memory for Docker (three nodes with a 500 MB
heap each). `make e2e` runs `make image VERSION=e2e IMAGE=cassandra-reaper:e2e-go` (skipped with
`E2E_SKIP_IMAGE=1`), then `go test -tags e2e -count=1 -timeout 60m -v ./e2e` (not the
[`tls/`](tls/README.md) subpackage, which has its own target).

`TestMain` ([env_test.go](env_test.go)) runs `docker compose down -v`, then `up -d` on
[compose.yaml](compose.yaml) (project `reaper-e2e`), waits for each node's readiness probe, for
every node to see three nodes `UN` in `nodetool status`, and for Reaper's `/ping` 204, loads the
data, logs in and registers the cluster with `seedHost=cassandra-1`. It then runs the scenarios
in file order and takes the stack down. On a failure the last log lines of every service are
printed.

| Variable | Effect |
|---|---|
| `E2E_GO_IMAGE` | Go image (default `cassandra-reaper:e2e-go`) |
| `E2E_CASSANDRA_IMAGE` | Cassandra image (default `k8ssandra/cass-management-api:4.1.12`, digest pinned) |
| `E2E_KEEP=1` | leave the stack up after the run (`docker compose -p reaper-e2e port reaper 8080` gives the address) |
| `E2E_PLAYWRIGHT=1` | also run `TestWebUI` ([webui_test.go](webui_test.go)), the browser check [webui/check.spec.js](webui/check.spec.js) in the pinned Playwright image on the compose network, against `reaper` (access control on) and `reaper-noauth` (off; compose profile `webui`, started by the test). Playwright's npm package is cached in the Docker volume `reaper-e2e-playwright`. Alone: `E2E_PLAYWRIGHT=1 go test -tags e2e -count=1 -run TestWebUI ./e2e/` |
| `E2E_REUSE=1` | keep the running Cassandra nodes (from an `E2E_KEEP=1` run) and their data; recreate only Reaper, with empty storage. Saves the three-node bootstrap (about 4 minutes) when iterating |

There is no "use this Reaper URL" mode: the scenarios kill and start the Reaper container and
read its log through `docker compose`.

The untagged files (REST client, poll helper, log checker, metrics parser) are ordinary unit
tests in `make test`; `make lint` vets and staticchecks the `e2e` tag too.

CI: [`.github/workflows/go-e2e.yml`](../../.github/workflows/go-e2e.yml) runs `make e2e`
nightly, by hand, and on pushes to `go` touching this directory. On a failure the
compose logs are uploaded as the `e2e-logs` artifact.

## The environment

| Service | Image | Notes |
|---|---|---|
| `cassandra-1..3` | `k8ssandra/cass-management-api:4.1.12` (digest pinned) | one DC, 16 vnodes each, `CASSANDRA_SEEDS=cassandra-1`, 500 MB heap; they bootstrap one at a time (a compose healthcheck on `nodetool netstats` mode `NORMAL`); no `USE_MGMT_API` (RGO-46: with it the nodes gossip as 127.0.0.1); cluster `Test Cluster` (`testcluster` in Reaper) |
| `reaper` | `cassandra-reaper:e2e-go` | memory storage on the volume `reaper-storage` at `/var/lib/cassandra-reaper` (kept across the restart scenario), HTTP management, auth `admin`/`admin`, `TZ=UTC`, `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS=10` (default 30, shortens the waits) |

Ports are published on `127.0.0.1` with random host ports; Reaper's are read again after it
restarts.

**Data** ([data_test.go](data_test.go)): one keyspace per scenario, so no two scenarios share a
repair unit: `e2e_full`, `e2e_incr`, `e2e_pause`, `e2e_restart`, `e2e_sched`, `e2e_overlap`
(`SimpleStrategy` RF 3, tables `t1`, `t2`, `t3` `(id int PRIMARY KEY, v text)`) and `e2e_rf1`
(RF 1, `t1`). Every table gets 2000 rows (cqlsh `COPY FROM` a generated CSV on `cassandra-1`;
the image ships `cassandra-stress`, but its fixed schema does not fit). Then, so repair sessions
have something to stream, 200 more rows go to every RF 3 table while `cassandra-3` misses them:
`nodetool disablehandoff` on `cassandra-1`, `nodetool disablegossip` on `cassandra-3`, wait until
`cassandra-1` sees it `DN`, insert at `CONSISTENCY ONE` with cqlsh on `cassandra-1` (cqlsh sends
every statement to its own node, so `cassandra-1` coordinates all of them and, seeing
`cassandra-3` down without hints, never sends them there), then re-enable gossip and hints and
flush every node.

## The scenarios

Durations on Docker Desktop (12 CPUs, 7.75 GiB), fresh stack: bootstrap 4m24s, data 1m55s,
`full` 2m36s, `incremental` 47s, `pause_resume` 9m8s, `restart` 8m34s, `schedule` 3m6s,
`no_overlap` 5m21s, `rf1_clean_logs` 5m39s; 41.6 minutes in all (`go test -timeout 60m`).
Runs of 16 segments per node (48 segments) take about 9 minutes: Reaper starts one segment per
RepairManager interval (10 s here), as Java does.

Each scenario logs its duration and fails on any `level=ERROR` line (or Go `panic:`) that
Reaper wrote during the scenario. No ERROR line is expected in any scenario so far; an expected
one must be listed in the scenario with its reason.

| Test | What it proves |
|---|---|
| `Test01_environment` | `GET /cluster/testcluster` lists the three nodes, each `NORMAL - UP` |
| `Test02_full` | full subrange repair, `segmentCountPerNode=4`, intensity 1.0, to DONE within 10 minutes; every segment DONE; `/prometheusMetrics` (admin port, parsed with `expfmt`) has `io_cassandrareaper_service_RepairRunner_segmentsDone == ..._segmentsTotal` == the segment count, labels `cluster`, `keyspace`, `repairid` = the repair **unit** id (RGO-41) |
| `Test03_incremental` | incremental (not subrange) repair: one segment per node, DONE |
| `Test04_pause_resume` | 16 segments per node, intensity 0.5; paused once a segment is DONE; for three scheduling intervals the run stays PAUSED and no segment that was `NOT_STARTED` at pause time leaves it; resumed, DONE |
| `Test05_restart` | `docker compose kill -s KILL reaper` once a segment is DONE and the run RUNNING, then `start`: the run resumes from the stored state (RGO-30) and reaches DONE. Only the log written after the restart is checked |
| `Test06_schedule` | a schedule with a trigger time one minute in the past starts a run by itself (the SchedulingManager, not `POST /repair_schedule/start`) within one period (60 s + 10 s slack); the run reaches DONE |
| `Test07_no_overlap` | batch 8: a due schedule on the repair unit of a manual run (5 segments per node) logs "postponing current schedule trigger until next scheduling" while the manual run is RUNNING and again while it is PAUSED, and starts nothing; never two runs of the unit RUNNING (polled every 2 s). The postponed trigger stays due (Go deviation, decision 2026-12-18: Java moves it by `scheduleDaysBetween` and skips a cycle): once the manual run is ABORTED, the schedule fires within one period and its run reaches DONE |
| `Test08_rf1_clean_logs` | batch 8: on RF 1 every segment is Cassandra's "nothing to repair" (`repair-0`); one schedule started three times with `POST /repair_schedule/start/{id}` (which sets the next activation to now, as Java: the SchedulingManager starts the run within a period), each run to DONE; 30 s later the log has no "illegal multiple 'COMPLETE'" and no "RepairRun FAILURE, scheduling retry" at any level, and no ERROR at all |

## Not covered here

- **TLS to the Management API.** Its own suite, [`tls/`](tls/README.md) (`make e2e-tls`): two
  nodes whose Management API requires mutual TLS, repairs with global and per-cluster stores,
  and refusal of untrusted client and server certificates. (The operator suite, RGO-49, does not
  set up the Management API's mTLS: its `check.sh` reports TLS as SKIP.)
- **Cassandra 5.0.** CI runs 4.1 only (CI time). For a 5.0 run, point `E2E_CASSANDRA_IMAGE` at a
  `k8ssandra/cass-management-api:5.0.x` image: `E2E_CASSANDRA_IMAGE=k8ssandra/cass-management-api:5.0.2 make e2e`.

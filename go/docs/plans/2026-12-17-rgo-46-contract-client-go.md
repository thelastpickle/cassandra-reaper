# RGO-46 Contract cases for every reaper-client-go call Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every HTTP call `github.com/k8ssandra/reaper-client-go` makes is listed in
`go/contract/client_go_calls.md`, has a contract case (plus its main error case) that passes
against Java and Go, and is exercised by the real client in a client-level test against both
servers, so a JSON parsing break shows up as a test failure.

**Architecture:** cases live in `go/contract/suite_client_go_test.go` (build tag `contract`) and use
the RGO-45 harness (`Case`, `Request`, `CompareOpts`, the shared runner). A shared schema
helper creates a test keyspace on the compose node. The client-level test
(`suite_client_go_client_test.go`, tag `contract`) imports reaper-client-go as a test-only
dependency and runs every `Client` method against each server.

**Tech Stack:** RGO-45 harness; `github.com/k8ssandra/reaper-client-go v0.4.0` (test-only).

**Spec:** `go/docs/tickets/RGO-46-contract-client-go.md` (and its notes), RGO-45's ticket
notes (tolerated deviations), `go/contract/README.md` (how to write a case).

## Global Constraints

- A Go-vs-Java difference is a finding, not a test to bend. Undecided user-visible
  difference → report `blocked` with both responses. A recorded decision (tickets README
  "Open decisions", "Note from" sections, `go/README.md`) is asserted as `ExpectDifferent`
  with the decision named in `Reason`.
- New module only `github.com/k8ssandra/reaper-client-go` (and what it pulls in), justified
  here: the ticket asks for the operator's own client as a test-only import. It must be
  imported only from `_test.go` files with the `contract` tag.
- `make lint test build` stays green without Docker.

## Decisions (builder's calls)

1. **Client version: v0.4.0**, the version `k8ssandra-operator` v1.35.0 (latest release,
   2026-12-17) pins in its `go.mod`. The operator itself calls only `Login`, `AddCluster`
   (PUT) and `GetClusterNames` (`pkg/reaper/manager.go`); mark those three in the inventory
   as "used by the operator". `AddCluster` is sent on every reconcile, so a second PUT of an
   existing cluster is a case of its own.
2. **Inventory** (`client_go_calls.md`), one row per method: method, HTTP method and path,
   query/form params (exact names and encoding), `Accept` header (the client always sends
   `application/json;q=0.9,text/plain`), statuses the client accepts, the JSON fields it
   parses and their Go types, and the case names that cover it. Facts read from v0.4.0
   (verify each against the source, `go mod download` then read it in the module cache):
   - `IsReaperUp`: `HEAD /ping`, 204;
   - `Login`: `POST /login` form `username`, `password`, `rememberMe=false`; if the response
     sets a `JSESSIONID` cookie the client calls `GET /jwt` (which neither server has), else it
     reads `{token, username, roles}`. A case asserts **no `Set-Cookie: JSESSIONID`** on either;
   - `GetClusterNames`: `GET /cluster` 200 `[]string`; `GetCluster`: `GET /cluster/{name}`
     (path-escaped) 200, parses `name`, `jmx_username`, `jmx_password_is_set`, `seed_hosts`,
     `nodes_status.endpointStates[].{sourceNode, endpointNames, totalLoad, endpoints:
     dc→rack→[{endpoint, dc, rack, hostId, status, severity, releaseVersion, tokens, load}]}`;
     `GetClusters`/`GetClustersSync` are those two calls;
   - `AddCluster`: `PUT /cluster/{name}?seedHost=` accepts 200, 201, 204;
     `DeleteCluster`: `DELETE /cluster/{name}` 202;
   - `RepairRuns`: `GET /repair_run?cluster_name=&keyspace_name=&state=A,B` (states
     **comma-joined in one value**); `RepairRun`: `GET /repair_run/{id}`; both parse the
     `RepairRun` fields `id, cluster_name, owner, keyspace_name, column_families, cause, state,
     intensity, incremental_repair, total_segments, repair_parallelism, segments_repaired,
     last_event, duration, nodes, datacenters, blacklisted_tables, repair_thread_count,
     repair_unit_id` (note `duration` is a string: `null` must stay acceptable);
   - `CreateRepairRun`: `POST /repair_run` with **query** params `clusterName`, `keyspace`,
     `owner`, and options `tables`, `blacklistedTables` (comma-joined), `cause`,
     `segmentCountPerNode` **and** `segmentCount` (both sent), `repairParallelism`,
     `intensity`, `incrementalRepair`, `nodes`, `datacenters`, `repairThreadCount`; 201, parses
     `id`;
   - `UpdateRepairRun`: `PUT /repair_run/{id}/intensity/{fmt.Sprint(float)}` 200;
     `Start`/`Resume`: `PUT …/state/RUNNING`, `Pause`: `…/state/PAUSED`, `Abort`:
     `…/state/ABORTED`, each 200 or 204;
   - `RepairRunSegments`: `GET /repair_run/{id}/segments` 200, parses `id, runId,
     repairUnitId, tokenRange{baseRange{start,end}, tokenRanges[], replicas}, failCount,
     state, coordinatorHost, replicas, startTime, endTime` — **`startTime`/`endTime` as epoch
     millis numbers** (`int64`) and token bounds as JSON numbers (`big.Int`); a segment that has
     started must be part of a case so a string date would break the client test;
   - `AbortRepairRunSegment`: `POST /repair_run/{id}/segments/abort/{segmentId}` 200;
   - `DeleteRepairRun`: `DELETE /repair_run/{id}?owner=` 202 (falls back to GET 404 on 500);
   - `PurgeRepairRuns`: `POST /repair_run/purge` 200, body parsed with `strconv.Atoi`:
     exact plain integer, no whitespace;
   - `RepairSchedules`: `GET /repair_schedule`; `RepairSchedulesForCluster`:
     `GET /repair_schedule/cluster/{name}`; parse `id, owner, state, intensity, cluster_name,
     keyspace_name, repair_parallelism, incremental_repair, repair_thread_count,
     repair_unit_id, scheduled_days_between` and **`creation_time`, `pause_time`,
     `next_activation` into `time.Time`** (RFC 3339 or `null`).
3. **Schema.** A shared helper `ensureSchema(t)` (in `schema_test.go`, tag `contract`, run
   once per process) runs `docker compose exec -T cassandra cqlsh -e …` creating keyspace
   `contract_ks` (SimpleStrategy RF=1) with tables `t1`, `t2` (`id int PRIMARY KEY, v text`).
   RGO-47 reuses it. When the harness runs against external servers (RGO-45 decision 11),
   skip schema creation and say so in the log. The node's cluster name is fixed by the
   image (read it once with `GET /cluster` after a first registration, or from the RGO-45
   README); use it as a constant `clusterName` in the cases, seed `cassandra`.
4. **Runs that stay RUNNING.** One node, RF=1: each segment is "nothing to repair" and ends
   at once. To keep a run RUNNING long enough for pause/resume/abort-segment cases, create
   it with `segmentCountPerNode=64` and `intensity=0.1`; pause right after start. State-
   dependent reads (`GET /repair_run/{id}` after start/resume) mask `state`,
   `segments_repaired`, `last_event`, `duration`, `estimated_time_of_arrival` and compare the
   rest; transitions compare status code and the response body with those keys masked. Add
   to the harness (`runner.go`, untagged, unit-tested) `Request.Until *Until{Path string;
   Values []string; Timeout time.Duration}` (`Path` is a dotted path, as in `Capture`): repeat the request every 500 ms on that server
   until the captured key holds one of `Values`, or fail. Use it to wait for PAUSED and for
   at least one segment `RUNNING` or `DONE` (so a started segment with `startTime` exists).
5. **Segments: token boundaries are compared, not masked.** Both servers talk to the same
   ring, so Goal 2 says their segments must be identical. RGO-45 masks `baseRange` and
   `tokenRanges` by default (`viewMaskedKeys` in `normalize.go`): add
   `CompareOpts.UnmaskKeys []string` (removes keys from the default mask set for that case,
   unit-tested) and use it on the segments case.
   Segment list order: compare as `UnorderedRoot` after masking ids, times, `state`,
   `failCount`, `coordinatorHost` and `hostID`.
6. **Error cases** (one per call, status + body per RGO-45 rules unless a note says status
   only): login with a wrong password; PUT of an unknown cluster name with an unresolvable
   seed (`seedHost=nosuchhost.invalid`); second PUT of the same cluster (decision 1); GET of an
   unknown cluster; `GET /repair_run?state=BOGUS` (status only, RGO-39 note); GET of an unknown
   run id; POST `/repair_run` on an unknown keyspace; intensity change on a RUNNING run;
   `PUT …/state/PAUSED` on a NOT_STARTED run; abort of an unknown segment; DELETE of a RUNNING
   run; DELETE with the wrong owner; `GET /repair_schedule/cluster/<unknown>`; DELETE of a
   cluster that has a RUNNING run — **expected different** if Java answers 202 and Go 409
   (Java bug fixed, decision 2026-12-16, RGO-38) — and DELETE of an unknown cluster.
7. **Order** (RGO-45 state rule: both servers see the same sequence): ping, login(+error),
   cluster names (empty), add cluster, add again, add-error, get cluster(+error), schedules
   list (empty) and for cluster, create a schedule (setup via `POST /repair_schedule`, not a
   client call) and list again, create run(+error), list runs with filters, get run(+error),
   update intensity, start, pause (Until PAUSED), resume, segments (Until one started),
   abort segment, intensity-on-running error, delete-running error, delete-cluster-with-run
   (expected different), abort run, delete run(+errors), purge, delete schedule (setup),
   delete cluster, delete unknown cluster.
8. **Client-level test** (`TestClientGo`, tag `contract`): for each of Java and Go, a fresh
   `reaper.NewClient(baseURL)` with `Login("admin","admin")`, then every `Client` method in
   decision 7's order on its own cluster/keyspace state, asserting: `IsReaperUp` true;
   names contain the cluster; `GetCluster` has ≥1 gossip state with an endpoint whose
   `Status` is non-empty; `CreateRepairRun` returns a non-nil id; `RepairRun` round-trips
   cluster, keyspace, owner, intensity and state; segments map non-empty, every `TokenRange`
   non-nil, and at least one segment with a non-nil `StartTime` after start; schedules parse
   with a non-zero `Created`; `PurgeRepairRuns` returns a number ≥ 0; `DeleteCluster` succeeds
   at the end. Run it against Java too: a failure on Java means the test is wrong, a failure
   on Go only is a finding. It runs after the contract cases (own subtest order) and cleans
   up what it creates.

## Tasks

### Task 1: inventory
- [ ] Add the module (`go get github.com/k8ssandra/reaper-client-go@v0.4.0`), read its
  source, write `client_go_calls.md` (decision 2). Commit `go/contract: reaper-client-go call
  inventory (RGO-46)`.

### Task 2: harness additions
- [ ] Tests first for `Request.Until` (and `CompareOpts.Unmask` if needed) with `httptest`
  servers; implement; `make test` green. Commit `go/contract: wait-until requests (RGO-46)`.

### Task 3: contract cases
- [ ] `schema_test.go` (decision 3) and `suite_client_go_test.go` (decisions 4–7). **File
  names matter:** `go test` runs top-level tests in file-name order and `TestSmoke`
  (`smoke_test.go`) expects no cluster, so RGO-46's files are named `suite_client_go_*.go` to
  sort after it (RGO-47 will use `suite_webui_*.go`), and every test leaves no cluster, run
  or schedule behind (delete in the last cases, and in `t.Cleanup` on failure). Run
  `make contract` until every case passes or a finding stops you. Run it twice more to show
  it is not flaky. Commit `go/contract: a case for every reaper-client-go call (RGO-46)`.

### Task 4: client-level test, docs, gate
- [ ] `suite_client_go_client_test.go` (decision 8); `make contract` green. Update the inventory's
  "covered by" column and `go/contract/README.md` (schema helper, `Until`). `make lint test
  build`. Self-review against the acceptance criterion. Commit `go/contract: reaper-client-go
  client-level test (RGO-46)`. Report every difference found and how it was classified.

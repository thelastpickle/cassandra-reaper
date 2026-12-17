# HTTP calls of `reaper-client-go`

Every call `github.com/k8ssandra/reaper-client-go` **v0.4.0** makes (the version
k8ssandra-operator v1.35.0 pins in its `go.mod`), read from the module source (`reaper/*.go`).
The operator itself calls only `Login`, `AddCluster` and `GetClusterNames`
(`pkg/reaper/manager.go`), on every reconcile; those rows are marked **operator**.

Common to every request (`reaper/http.go`):

- `Accept: application/json;q=0.9,text/plain`; `User-Agent` only with `WithUserAgent`;
- after `Login`, `Authorization: Bearer <token>`, or `Cookie: JSESSIONID=...` if the login
  answer set that cookie;
- query and form values are built with `url.Values.Encode` (keys sorted, `+` for spaces); list
  options are **comma-joined into one value** (`go-querystring` `comma` tag), path segments with
  `url.PathEscape` (cluster names) or `fmt.Sprint` (UUIDs, intensity);
- an answer whose status is not in the accepted list becomes an error; its message is the JSON
  `message` when `Content-Type` is exactly `application/json` and the body parses, else the raw
  body (or the status text when empty). Bodies are decoded with `encoding/json` (unknown fields
  ignored, a JSON `null` leaves the Go zero value, a type mismatch fails the call).

Cases are in [suite_client_go_cases_test.go](suite_client_go_cases_test.go) (`TestClientGoCalls`,
case names below); every method is also run by the real client against both servers in
[suite_client_go_client_test.go](suite_client_go_client_test.go) (`TestClientGo`).

| Method | HTTP call | Params | Accepted status | Parsed | Cases |
|---|---|---|---|---|---|
| `IsReaperUp` | `HEAD /ping` | — | any; `true` iff 204 | — | `is-reaper-up` |
| `Login` **operator** | `POST /login` | form `username`, `password`, `rememberMe=false` | any (no check) | `Set-Cookie: JSESSIONID` → then `GET /jwt` (neither server has it, so neither may set the cookie); else JSON `{token string, username string, roles []string}`, fails if `token` is empty | `login-form`, `login-wrong-password` |
| `GetClusterNames` **operator** | `GET /cluster` | — | 200 | `[]string` | `cluster-names-empty`, `cluster-names`, `cluster-names-after-force`, `cluster-names-after-delete` |
| `GetCluster` | `GET /cluster/{name}` | — | 200 | `name string`, `jmx_username string`, `jmx_password_is_set bool`, `seed_hosts []string`, `nodes_status.endpointStates[]`: `sourceNode string`, `endpointNames []string`, `totalLoad float64`, `endpoints map[dc]map[rack][]{endpoint, dc, rack, hostId, status, releaseVersion, tokens string; severity, load float64}` | `cluster-get`, `cluster-get-unknown` |
| `GetClusters`, `GetClustersSync` | `GET /cluster`, then `GET /cluster/{name}` per name (up to 5 at once) | — | 200 | as above | (the two calls above); `TestClientGo` calls both |
| `AddCluster` **operator** | `PUT /cluster/{name}` | query `seedHost` | 200, 201, 204 | — | `cluster-add`, `cluster-add-existing`, `cluster-add-unresolvable-seed`, `cluster-add-other-name`, `cluster-add-again` |
| `DeleteCluster` | `DELETE /cluster/{name}` | — | 202 | — | `cluster-delete`, `cluster-delete-unknown`, `cluster-delete-with-schedule-and-run`; `cluster-delete-force-running-run` (with `force=true`, which the client never sends: expected different, RGO-38) |
| `RepairRuns` | `GET /repair_run` | query `cluster_name`, `keyspace_name`, `state` (states comma-joined: `state=RUNNING,PAUSED`), each omitted when empty | 200 | `[]RepairRun` (below), keyed by `id` | `runs-list-filtered`, `runs-list-bad-state` |
| `RepairRun` | `GET /repair_run/{id}` | — | 200 | `RepairRun` | `run-get`, `run-get-unknown`, `run-get-paused`, `run-get-running` |
| `CreateRepairRun` | `POST /repair_run` | **query** `clusterName`, `keyspace`, `owner`, then the options, each omitted when zero: `tables`, `blacklistedTables` (comma-joined), `cause`, `segmentCountPerNode` and the same value again as `segmentCount`, `repairParallelism`, `intensity`, `incrementalRepair`, `nodes`, `datacenters` (comma-joined), `repairThreadCount`; no body | 201 | `RepairRun`, only `id` used | `run-create`, `run-create-unknown-keyspace` |
| `UpdateRepairRun` | `PUT /repair_run/{id}/intensity/{fmt.Sprint(float64)}` (e.g. `0.5`) | — | 200 | — | `run-intensity`, `run-intensity-paused`, `run-intensity-running` |
| `StartRepairRun`, `ResumeRepairRun` | `PUT /repair_run/{id}/state/RUNNING` | — | 200, 204 | — | `run-start`, `run-resume` |
| `PauseRepairRun` | `PUT /repair_run/{id}/state/PAUSED` | — | 200, 204 | — | `run-pause`, `run-pause-not-started`, `run-pause-paused` |
| `AbortRepairRun` | `PUT /repair_run/{id}/state/ABORTED` | — | 200, 204 | — | `run-abort` |
| `RepairRunSegments` | `GET /repair_run/{id}/segments` | — | 200 | `[]RepairSegment`, keyed by `id`: `id, runId, repairUnitId` (UUID), `tokenRange {baseRange {start, end}, tokenRanges [{start, end}], replicas map[string]string}` (bounds as JSON **numbers** into `*big.Int`), `failCount int`, `state string`, `coordinatorHost string`, `replicas map[string]string`, `startTime`, `endTime` as **epoch millis numbers** (`int64`, `null` = not set) | `run-segments`, `run-segments-unknown` |
| `AbortRepairRunSegment` | `POST /repair_run/{id}/segments/abort/{segmentId}` | no body | 200 | — | `segment-abort`, `segment-abort-unknown` |
| `DeleteRepairRun` | `DELETE /repair_run/{id}` | query `owner` | 202; on 500 it sends `GET /repair_run/{id}` and succeeds on 404 | — | `run-delete`, `run-delete-running`, `run-delete-wrong-owner`, `run-delete-unknown` |
| `PurgeRepairRuns` | `POST /repair_run/purge` | no body | 200 | body read as text and parsed with `strconv.Atoi`: a plain integer, no whitespace or newline | `runs-purge` |
| `RepairSchedules` | `GET /repair_schedule` | — | 200 | `[]RepairSchedule`: `id, owner, state, cluster_name, keyspace_name, repair_parallelism, repair_unit_id string`, `intensity float64`, `incremental_repair bool`, `repair_thread_count, scheduled_days_between int`, `creation_time`, `pause_time`, `next_activation` as `time.Time` (RFC 3339 string or `null`) | `schedules-empty`, `schedules` |
| `RepairSchedulesForCluster` | `GET /repair_schedule/cluster/{name}` | — | 200 | as above | `schedules-cluster-empty`, `schedules-cluster`, `schedules-cluster-unknown` |

`RepairRun` (decoded by `RepairRuns`, `RepairRun`, `CreateRepairRun`): `id` (UUID),
`cluster_name, owner, keyspace_name, cause, state, repair_parallelism, last_event string`,
`duration string` (Reaper sends `null` before the run starts; a non-string would fail),
`column_families, nodes, datacenters, blacklisted_tables []string`, `intensity float64`,
`incremental_repair bool`, `total_segments, segments_repaired, repair_thread_count int`,
`repair_unit_id` (UUID).

## What the cases showed

Java 5.2.1 and Go answer every call alike (status, compared headers, body), with these notes:

- A second `AddCluster` of a registered cluster is **204** with `Location` in both (the operator
  sends it on every reconcile). An unknown seed, or a seed of another cluster, is 400 with a
  plain message.
- Most errors are a plain message under `Content-Type: application/json` in both (the client
  then shows the raw body); the unknown-segment abort is a JSON 500 with a random log id.
- `DELETE /cluster/{name}` without `force` (as the client sends it) is 409 in both while the
  cluster has a schedule or runs. With `force=true` and a RUNNING run, Java deletes it (202) and
  Go refuses (409): the recorded RGO-38 decision; the client is not affected.
- `GET /repair_run?state=<unknown>` is 400 in both, Jetty's HTML page in Java, JSON in Go
  (RGO-39 note): the client's error message differs, nothing else.
- `DELETE /repair_run/{id}` of an unknown run is 404 `Repair run %s<id> not found` in both
  (Java's format bug, kept); the client's 500 fallback is never needed.
- `POST /repair_run/purge` is the bare integer (`0`) under `application/json` in both.

# RGO-38 Cluster, node tokens and datacenterAvailability endpoints Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the first REST resources. `internal/api/cluster.go` ports `ClusterResource`, and
`internal/api/reaper.go` ports `ReaperResource` plus the tokens endpoint of `NodeStatsResource`.
Status codes, content types and bodies match Java (captured from a live Java Reaper) on every
path in the ticket table. This ticket also adds the query-parameter helpers and the way
resources get the engine (`api.Options.App`), which RGO-39 and RGO-40 reuse.

**Architecture:** `api.Options` gains `App *service.AppContext`. When it is non-nil, `api.New`
builds the resources' services once and registers their routes; when it is nil, no resource is
registered and existing tests are unchanged. Handlers are methods on a small `clusterResource`
struct that holds `appCtx`, the `ClusterRepairScheduler` and the `RepairScheduleService`. A new
`params.go` holds Jersey's parameter rules: `Optional<String>`, `Optional<Integer>`,
`Optional<Boolean>`, query versus form, and the 404/400 on a conversion failure.

**Tech Stack:** Go 1.26 `net/http`, existing `internal/api`, `internal/api/view`,
`internal/service`, `internal/storage` and `internal/testutil/enginetest`. No new dependency.

**Spec:** `go/docs/tickets/RGO-38-api-cluster.md`, including all of its "Note from" sections
(RGO-08/11, 19, 35, 36, 37). Read them first.

Java sources: `resources/ClusterResource.java`, `resources/ReaperResource.java`,
`resources/NodeStatsResource.java` (`listTokens` only), and the tests
`resources/ClusterResourceTest.java` and `resources/ReaperResourceTest.java`.

Merged Go code to read first: `internal/api/server.go` (`New`, `HandleApp`, `Auth()`),
`internal/api/errors.go` (`writeText`, `writeError`, `writeStatusError`, `writeJSON`,
`internalErrorMessage`), `internal/api/capture_test.go` (`loadJavaCapture`, `serve`,
`assertLikeCapture`), `internal/api/view/cluster_status.go`,
`internal/service/context.go` (`AppContext`, `ClusterFacade`),
`internal/service/cluster_repair_scheduler.go`, `internal/service/repair_schedule_service.go`
(`NewRepairScheduleService`, `DeleteRepairSchedule`), `internal/storage/cluster_dao.go`,
`internal/storage/repair_run_dao.go` (`GetClusterRunStatuses`, `RepairRunStatusRow`),
`internal/storage/repair_schedule_dao.go` (`GetClusterScheduleStatuses`),
`internal/core/cluster.go` (`Compare`, `ToSymbolicName`) and
`internal/testutil/enginetest/facade.go` (`FakeClusterFacade` with `…Fn` overrides).

Test helpers already declared in `internal/api` tests (reuse them and never redeclare them):
`adminMux assertLikeCapture corsRequest get hasVaryOrigin keys loadJavaCapture loginToken
methodSet newAuthServer newTestServer newTestStorage pingMux readPEM routed serve
serverKeystore startServer stubMux testConfig testPing`. Run
`grep -h '^func ' go/internal/api/*_test.go` again before adding a helper.

## What Java does (captured 2026-12-16, `go/internal/api/testdata/java/cluster/`)

Setup: `testdata/java/live.sh start`, with one Cassandra 4.1 node (Management API) and Java
Reaper on 18080, no auth, `enableDynamicSeedList: true`. The node names its cluster `Test
Cluster`, so Reaper stores it as `testcluster`. Every string error body is plain text with
`Content-Type: application/json`. Java also sends `Vary: Accept-Encoding`, which Go does not
(RGO-35 decision 14: no gzip). Don't compare that header.

| Capture | Request | Java |
|---|---|---|
| `get-clusters-empty.txt` / `get-clusters.txt` | `GET /cluster` | 200 `[]` / `["testcluster"]` |
| `get-clusters-seed.txt` / `-seed-ip.txt` | `?seedHost=127.0.0.1` / `?seedHost=172.17.0.2` | exact match on the stored seed hosts: `["testcluster"]` / `[]` |
| `post-no-seed.txt`, `put-no-seed.txt`, `post-empty-seed.txt` | no `seedHost`, or `seedHost=` | 400 `query parameter "seedHost" required` (an empty value counts as absent) |
| `post-unresolvable.txt` | `seedHost=nosuchhost.invalid` | 400 `no cluster  with seed host nosuchhost.invalid` (two spaces: empty name) |
| `post-bad-seed.txt` / `post-ok.txt` / `post-again.txt` | first add / same seed again | 201 with an empty body and `Location: http://127.0.0.1:18080/cluster/testcluster`; then 204 with the same `Location` and no body |
| `post-at-name.txt` | `seedHost=127.0.0.1@foo` | 204 (the `@foo` suffix is stripped from seeds; the name hint is ignored once the node answers) |
| `post-two-seeds.txt` | `seedHost=127.0.0.1, nosuchhost.invalid` (after a delete) | 201. With dynamic seeds, the stored seeds become the live nodes (`["127.0.0.1"]`) |
| `put-same.txt` / `put-other-name.txt` | `PUT /cluster/testcluster` / `PUT /cluster/other` | 204 + `Location` / 400 `POST/PUT on cluster resource other called with seedHost 127.0.0.1 belonging to different cluster testcluster` |
| `post-auth.txt` / `put-auth.txt` | form `seedHost=127.0.0.1` | 204 + `Location` |
| `post-auth-jmx.txt` | form with non-blank `jmxUsername` and `jmxPassword` | 400 `Unable to store JMX Credentials without first enabling encryption in the reaper configuration` |
| `post-auth-bad-port.txt` | form `jmxPort=abc` | 400 `{"code":400,"message":"HTTP 400 Bad Request"}` |
| `post-jmxport-bad.txt`, `get-cluster-limit-bad.txt` | query `jmxPort=abc`, `limit=abc` | **404** `{"code":404,"message":"HTTP 404 Not Found"}` (Jersey: a query parameter that fails conversion is a 404) |
| `delete-force-bad.txt` | `DELETE /cluster/nope?force=maybe` | 202 (`Boolean.valueOf`: anything but `true`, case-insensitive, is false) |
| `get-cluster.txt`, `get-cluster-limit.txt`, `get-cluster-with-run.txt` | `GET /cluster/testcluster[?limit=N]` | 200 `ClusterStatus` (RGO-37 view) |
| `get-cluster-mixed-case.txt` | `GET /cluster/TestCluster` | 200, the same cluster (names go through the symbolic name) |
| `get-cluster-missing.txt` | `GET /cluster/nope` | 404 `Cluster with name "nope" not found` |
| `get-tables.txt` | `GET /cluster/testcluster/tables` | 200 map keyspace → table names (every keyspace, system ones too) |
| `get-tables-missing.txt` | `GET /cluster/nope/tables` | 500 Dropwizard `{"code":500,"message":"There was an error processing your request. It has been logged (ID …)."}` |
| `delete-missing.txt` | `DELETE /cluster/nope` | **202** (an unknown cluster is deleted without error) |
| `delete-with-schedule.txt` | `DELETE /cluster/testcluster` with a schedule | 409 `cluster "testcluster" cannot be deleted, as it has repair schedules` |
| `delete-force.txt` | `?force=true` with a schedule and a run | 202. Schedules, runs and the cluster are gone |
| `delete-mixed-case.txt` | `DELETE /cluster/TESTCLUSTER` | 202 and the cluster is gone |
| `dc-availability.txt` | `GET /reaper/datacenterAvailability` | 200 `{"datacenterAvailability":"ALL"}` |
| `tokens.txt` | `GET /node/tokens/testcluster/127.0.0.1` | 200 JSON array of token strings (Java hash order) |
| `tokens-unknown-host.txt` | a host not in the ring | **200 with an empty body and no `Content-Type`** (a null entity) |
| `tokens-unknown-cluster.txt` | `GET /node/tokens/nope/…` | 500, text `Cannot invoke "io.cassandrareaper.core.Cluster.getSeedHosts()" because "cluster" is null` |

When a case is not in the table, check the running Java first: `live.sh start` (about 2
minutes) or `live.sh restart`, then `curl -si`. Commit any new capture next to the others, and
stop with `live.sh stop` at the end. If Docker isn't running, `open -a Docker` and retry.

## Global Constraints

- **Branch.** `rgo-38-api-cluster`, created from `go-rewrite` with this plan and the captures
  committed. Commit messages are `go/<area>: ... (RGO-38)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Every route is wrapped with its Java `@RolesAllowed` (RGO-36 note): reads take
  `RolesAllowed("user", "operator")`, writes take `RolesAllowed("operator")`.
- Error bodies follow RGO-35's rules: a resource's String entity goes through `writeText(w,
  status, "application/json", msg)`, and Jersey or Dropwizard errors go through
  `writeError`/`writeStatusError`. JSON bodies go through `writeJSON`.
- Port the Java test names as `TestClusterResource_<javaName>` and `TestReaperResource_<javaName>`.
  Go-only tests end in `GoExtra` (existing convention).
- `make lint test build` passes in `go/`.

## Decisions (builder's calls)

1. **Wiring.** `api.Options.App *service.AppContext`. In `New`, when `App != nil`, call
   `registerResources(s, opts.App)`, which builds the shared services and returns an error that
   `New` returns. This ticket registers the cluster and reaper routes; RGO-39 and RGO-40 add theirs
   in the same function. Services: `service.NewClusterRepairScheduler(context.Background(), app,
   app.Storage.RepairRunDao())` and `service.NewRepairScheduleService(context.Background(), app,
   app.Storage.RepairRunDao())`, built once, as Java does per resource. The facade is
   `app.ClusterFacade`. Handlers use `r.Context()`.
2. **`params.go`** holds Jersey's parameter rules, shared with RGO-39 and RGO-40. Each helper
   returns the value, whether it is present, and whether it parsed:
   - `optString(v url.Values, name) (string, bool)`: absent **or empty** means absent (captured
     for `seedHost`). Take the first value.
   - `optInt(v, name) (int, present, ok bool)`: `strconv.Atoi` on the raw value. Absent or empty
     means not present (captured: `jmxPort=` → 204, `post-jmxport-empty.txt`; `limit=%2B1` is accepted). A failed parse is `!ok`. The
     caller answers `writeStatusError(w, 404)` for a query parameter and
     `writeStatusError(w, 400)` for a form parameter (both captured). Java's `Integer` overflow is
     also a failure: use 32-bit range.
   - `optBool(v, name) (bool, present)`: `strings.EqualFold(raw, "true")`, which is
     `Boolean.valueOf`. It never fails.
   - Form endpoints: `r.ParseForm()`, then read `r.PostForm` only (Jersey's `@FormParam` reads
     the body). If `ParseForm` fails, answer 400 with `writeStatusError`.
   - Unit-test each helper, including empty values, `+12`, ` 12`, `2147483648` and `TRUE`.
     Check against Java what `Integer.valueOf` accepts: it accepts `+12` and rejects ` 12`.
3. **Seed hosts** (`parseSeedHosts`, `parseSeedHost`, `parseClusterNameFromSeedHost`): split on
   `,`, trim each part, cut at the first `@`. The result is a set, so deduplicate and sort it.
   The cluster name hint is the text after the first `@` of the first host, up to the next `@`
   (Guava `Splitter` index 1). Port the three Java tests.
4. **`findClusterWithSeedHost(ctx, seedHost string) (core.Cluster, bool)`**: build the probe
   cluster with name = the hint or `""` and `SeedHosts = [seedHost]` (the raw string, as Java
   does). Call `GetClusterName`, `GetPartitioner` and `GetLiveNodesEndpoints(ctx, probe, seeds)`
   in Java's order (the Go name of Java's `getLiveNodes(cluster, seedHosts)`). With
   `cfg.EnableDynamicSeedList` and at least one live node, the seeds become the live nodes. The
   result is ACTIVE with `LastContact` = today (`appCtx.Clock`), truncated to a date as Java's
   `LocalDate.now()`. Use whatever `core.Cluster` expects, and check how storage writes it. Log any
   facade error (`failed to find cluster with seed hosts: …`) and return false. `jmxPort` is
   parsed (so the 404 holds) and then ignored. Go's `core.Cluster` has no JMX port.
5. **Add or update** (`addOrUpdateCluster`), in Java's order:
   1. no seed host → 400;
   2. JMX credentials: non-blank `jmxUsername` **and** `jmxPassword` (form endpoints) → 400
      `Unable to store JMX Credentials without first enabling encryption in the reaper
      configuration`. This is what Java answers with no `cryptograph` configured, which is the
      only case Go has. Comment that it is Java's no-encryption path. Otherwise the JMX fields
      are ignored;
   3. not found → 400 `no cluster <name or ""> with seed host <seedHost>`;
   4. name mismatch with the PUT path name → 400 (message above, logged at Info);
   5. an existing cluster is matched with `strings.EqualFold` on names, over `GetClusters`. With
      dynamic seeds, run `updateClusterSeeds`: 204 if the seeds did not change, 200 if they did,
      and 500 plain text with the error message on failure. Without dynamic seeds, 204. Both
      carry `Location`;
   6. new cluster → `AddCluster`. With `cfg.AutoScheduling.Enabled`, call
      `ScheduleRepairs`; on error answer 500 `failed to automatically schedule repairs for
      cluster <name or ""> with seed host <seedHost>`. Otherwise 201 + `Location`, empty body.
   - `Location`: `<scheme>://<r.Host>/cluster/<url.PathEscape(name)>`, with scheme `https` when
     `r.TLS != nil`. Java builds it from the request's base URI.
   - `updateClusterSeeds`: previous = `GetLiveNodes(ctx, cluster)`, live =
     `GetLiveNodesEndpoints(ctx, cluster, newSeeds)`. When they don't overlap, it is Java's
     `checkArgument`, an `IllegalArgumentException` that `addOrUpdateCluster` does not catch,
     so the answer is Dropwizard's 500. Copy the message `Trying to update a different cluster
     using the same name: %s. No nodes overlap between %s and %s` into the log. When seeds differ
     (compare as sets), store ACTIVE + today. A facade error wraps as `failed to update cluster <name>
     from new seed hosts <seeds>` → 500 text.
6. **`GET /cluster`**: `GetClusters`, filtered on exact membership of `seedHost` in
   `SeedHosts` when present, sorted with `core.Cluster.Compare`, names only. Always a JSON array
   (`[]` not `null`).
7. **`GET /cluster/{cluster_name}`**:
   - not found (`errors.Is(err, storage.ErrNotFound)`) → 404 `Cluster with name "<path value>"
     not found`;
   - otherwise, per RGO-37's note, `limit` (query `optInt`, 404 on a bad value) defaults to
     `math.MaxInt32`. Runs come from `GetClusterRunStatuses(name, limit)`. Set
     `row.Run.SegmentCount = row.TotalSegments`, then call `view.NewRepairRunStatus(row.Run,
     row.Unit, row.SegmentsRepaired, now)`, with `now` from `appCtx.Clock`. Schedules come from
     `GetClusterScheduleStatuses`. Nodes come from `ClusterFacade.GetNodesStatus`;
   - Body: `view.NewClusterStatus(cluster, "", false, runs, schedules, nodes)`;
   - A facade or storage error is Java's `ReaperException`. Java answers 500 with the exception
     serialised as an entity, a large Jackson dump of a Throwable that no client reads. Go answers
     500 `writeText` with the error message. This is a deviation: comment it and list it in the
     report.
8. **`GET /cluster/{cluster_name}/tables`**: `GetCluster`. Not found, or any error, gives
   Dropwizard's 500: log it with an ID and answer `internalErrorMessage`, as captured (Java's
   memory DAO throws inside `getCluster` there). Otherwise `ListTablesByKeyspace` → `writeJSON`
   (Go map keys come out sorted; Java's order is a hash order, so compare as JSON). If an existing
   helper writes Dropwizard's 500 with an ID, use it. Otherwise add `writeInternalError(w,
   logger, err)` in `errors.go` and use it everywhere an uncaught exception is meant.
9. **`DELETE /cluster/{cluster_name}`** (`force` via `optBool`):
   - without force: schedules for the cluster → 409 `cluster "<name>" cannot be deleted, as it
     has repair schedules`; runs (`GetRepairRunsForCluster(name, -1 or whatever means "all"; check
     the DAO)`) → 409 `… as it has repair runs`. Java's third check (diagnostic event
     subscriptions) is dropped with the events feature: comment it;
   - **Java bug fixed** (decision 2026-12-16, the "Java bugs in the engine" row of the tickets
     README): Java's running-run check compares the literal string `"clusterName"` with each
     run's cluster name, so it never fires. Go compares the run's cluster name with
     `core.ToSymbolicName(name)` and answers 409 `cluster "<name>" cannot be deleted, as it has
     running repairs. Stop them first.` even with `force`. Mark it with `Deviation (decision
     2026-12-16)` and add a test of the correct behaviour;
   - then `repairScheduleService.DeleteRepairSchedule` for each schedule, then
     `ClusterDao().DeleteCluster`. Answer 202 with an empty body, also for an unknown cluster
     (captured). A storage error gives Dropwizard's 500.
   - `<name>` in messages is the path value as given, not the symbolic name (Java).
10. **`GET /reaper/datacenterAvailability`**: `map[string]string{"datacenterAvailability":
    <config value as Java names it>}` through `writeJSON`. This matches RGO-37's golden
    `datacenter_availability.json`.
11. **`GET /node/tokens/{clusterName}/{host}`**:
    - `GetCluster`. On not found, answer 500 `writeText` with Java's NPE text verbatim: `Cannot
      invoke "io.cassandrareaper.core.Cluster.getSeedHosts()" because "cluster" is null` (it is
      what clients see). Any other error → 500 `writeText` with the message. Both are logged at
      Error;
    - `GetTokensByNode`; a missing host → **200, empty body, no Content-Type** (Java's null
      entity): `w.WriteHeader(200)` with `Content-Length: 0`;
    - otherwise the list through `writeJSON`. **Token order: numeric ascending**, as the facade
      returns it, where Java uses hash order. *The user decided* (2026-12-16) to keep the numeric
      sort. Record it in the tickets README "Open decisions" table and in the RGO-45 contract
      ticket (compare as sets), and in a comment at the handler.
12. **Route patterns** (Go 1.22 mux): `GET /cluster`, `POST /cluster`, `POST /cluster/auth`,
    `GET /cluster/{cluster_name}`, `PUT /cluster/{cluster_name}`, `DELETE
    /cluster/{cluster_name}`, `GET /cluster/{cluster_name}/tables`, `PUT
    /cluster/auth/{cluster_name}`, `GET /reaper/datacenterAvailability`, `GET
    /node/tokens/{clusterName}/{host}`. Check that `PUT /cluster/auth/x` doesn't collide with `PUT
    /cluster/{cluster_name}` (different segment counts), and that `GET /cluster/auth` hits
    `GET /cluster/{cluster_name}` as in Java (404 `Cluster with name "auth" not found`, captured in
    `get-cluster-auth.txt`). The dropped `/node/tpstats|dropped|…` routes stay with RGO-35's router.

## Tasks

### Task 1: params.go and the wiring

- [ ] Failing tests for the `params.go` helpers (decision 2), then implement them.
- [ ] Add `Options.App` and `registerResources` (decision 1), plus a test that `New` with `App`
  nil registers no `/cluster` route (JSON 404) and with `App` set does. The test builds the
  AppContext with `newTestStorage`, `enginetest.TestConfig()` and a `FakeClusterFacade`.
- [ ] Add a resource test helper `newResourceServer(t, opts…)` that returns the `*Server` (or
  its `AppHandler()`), the `*service.AppContext` and the fake facade, so the following tasks
  drive requests through the real chain (router, auth, CORS). Commit.

### Task 2: seed parsing, add, update

- [ ] Port `testParseSeedHost`, `testParseSeedHostWithClusterName` and
  `testParseClusterNameInSeedHost`.
- [ ] Port `testAddCluster`, `testAddExistingCluster`, `testAddExistingClusterWithClusterName`,
  `testFailAddingJmxCredentialsWithoutEncryptionConfigured`, `testModifyClusterSeeds`,
  `testModifyClusterSeedsWithClusterName` and
  `addingAClusterAutomaticallySetupSchedulingRepairsWhenEnabled`. Java's Mockito stubs
  (`getClusterName`, `getPartitioner`, `getLiveNodes`) become `FakeClusterFacade` `…Fn`
  overrides. Implement decisions 3–5. Commit.

### Task 3: reads

- [ ] Port `testGetNonExistingCluster`, `testGetExistingCluster` and the `testGetClusters_*`
  family (all, specified, only_specified_first/second, multiple, ordered_by_name,
  ordered_by_state, fail_persisting_unknown, fail_persisting_two_clusters_same_name).
  Implement decisions 6–8. Commit.

### Task 4: delete

- [ ] Port `testClusterDeleting`. Add Go tests for 409 schedules, 409 runs, force, unknown → 202,
  mixed case, and the fixed running-run check (`GoExtra`). Implement decision 9. Commit.

### Task 5: reaper and tokens

- [ ] Port `testGetDatacenterAvailability` (`ReaperResourceTest`). Add tokens tests: known
  host (numeric order), unknown host (200 empty, no Content-Type), unknown cluster (500 text).
  Implement decisions 10–11. Commit.

### Task 6: captures, auth, docs

- [ ] `cluster_capture_test.go`: for each capture in the table whose body doesn't depend on the
  live node, replay the request against the Go server and compare status, `Content-Type`,
  `Location` (scheme and host rewritten to the test request's) and body. Text bodies compare
  byte for byte, except the 500 ID, which is matched by pattern. Set up the fake facade so that
  it answers like the node: cluster name `Test Cluster`, partitioner, live nodes `127.0.0.1`.
  `get-cluster*.txt`, `get-tables.txt` and `tokens.txt` are compared as JSON with the facade
  primed from the capture (tables map, nodes_status from the capture's endpoint states if
  practical; otherwise compare the top-level keys and the `seed_hosts`/`repair_runs`/
  `repair_schedules` values and say so in the report).
- [ ] Auth: with access control on, `GET /cluster` without a token → 401. A `user` token on
  `POST /cluster` → 403. An `operator` token → the handler (RGO-36 helpers).
- [ ] Docs: in `go/docs/tickets/README.md` "Open decisions", add a row for the token order
  (**decided by the user, 2026-12-16**: numeric ascending, contract suite compares as sets;
  RGO-19, RGO-38, RGO-45). Add a "Note from RGO-38" to RGO-39 and RGO-40 (`Options.App`,
  `registerResources`, `params.go` helpers, the 404-on-bad-query-int rule, `writeInternalError`
  if added, `live.sh`). Add one to RGO-43 (pass `App` in `api.Options`). Add one to RGO-45 (token
  order compared as sets; no `Vary: Accept-Encoding`). Commit.
- [ ] `make lint test build` in `go/`, then self-review against the ticket's acceptance criteria
  and this plan's decisions. Report.

## Review Focus

1. Every error path in the table has a test: same status, same body text, same content type.
2. A bad `limit`/`jmxPort` gives a 404 JSON error, not a 400.
3. Unknown host on tokens: 200 with an empty body and no `Content-Type`.
4. The fixed running-run check in DELETE, with its `Deviation (decision 2026-12-16)` comment.
5. Nothing writes `null` where Java writes `[]`.

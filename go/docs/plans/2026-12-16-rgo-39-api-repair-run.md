# RGO-39 Repair run endpoints Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `internal/api/repair_run.go` ports `RepairRunResource`: creating, listing, reading,
starting, pausing, resuming and aborting runs, changing their intensity, listing and aborting
segments, deleting runs, and purging. Status codes, content types and bodies match Java,
captured from a live Java Reaper.

**Architecture:** this follows RGO-38. Routes are registered in `registerResources` (when
`Options.App` is set) on a `repairRunResource` struct that holds `appCtx`, a
`*service.RepairRunService`, a `*service.RepairUnitService` and the run DAO. Parameters go
through RGO-38's `params.go` helpers. `checkRequestForAddRepair` is a package function,
because RGO-40's `RepairScheduleResource` calls the same static Java method.

**Tech Stack:** Go 1.26 `net/http`, `internal/api`, `internal/api/view`, `internal/service`,
`internal/storage`, `internal/testutil/enginetest`. No new dependency.

**Spec:** `go/docs/tickets/RGO-39-api-repair-run.md`, including every "Note from" section (RGO-09,
22, 30, 34, 35, 36, 37, 38). Read them first. **Where the ticket and current Java disagree,
follow Java** (for example, the ticket's 304/405 codes don't exist; Java answers 204, 400 and
409, captured below).

Java sources: `resources/RepairRunResource.java` and `resources/RepairRunResourceTest.java`.

Merged Go code to read first: everything RGO-38 added (`internal/api/cluster.go` with
`writeLocation`/`requestBaseURI`, `params.go` with `optString`/`optInt`/`optBool`/`formValues`,
`resources.go` with `registerResources`, `errors.go` with `writeInternalError`, and the test
helpers `newResourceServer`/`resourceEnv.do` in `resources_test.go` and `newCaptureEnv`/`jsonEqual`
in `cluster_capture_test.go`), `internal/api/errors.go`,
`internal/api/view/repair_run_status.go` and `repair_segment.go`,
`internal/service/repair_run_service.go` (`RegisterRepairRun`, `GetTableNamesBasedOnParam`,
`GetNodesToRepairBasedOnParam`, `GetDatacentersToRepairBasedOnParam`, `SortByRunState`),
`internal/service/repair_unit_service.go` (`GetOrCreateRepairUnit`),
`internal/service/repair_manager.go` (`StartRepairRun`, `PauseRepairRun`, `AbortRepairRun`,
`UpdateRepairRunIntensity`, `AbortSegment`), `internal/service/purge_service.go`,
`internal/storage/repair_run_dao.go` and `repair_segment_dao.go`, and
`internal/management/proxy.go` (`VersionCompare`).

Test helpers already declared in `internal/api` tests (reuse them and never redeclare them):
`` `adminMux` `assertLikeCapture` `corsRequest` `deleteFixture` `get` `hasVaryOrigin` `jsonEqual` `keys` `loadJavaCapture` `loginToken` `methodSet` `modifyClusterSeeds` `newAuthServer` `newCaptureEnv` `newClusterResourceEnv` `newResourceServer` `newTestServer` `newTestStorage` `pingMux` `readPEM` `routed` `serve` `serverKeystore` `startServer` `stubAutoScheduling` `stubMux` `testConfig` `testPing` `tlsClient` `tlsConfig` `wantLocationEnds` `wantStatus` `withBearer` `withCountingClusters`. Run `grep -h '^func ' go/internal/api/*_test.go` again before adding one.

## What Java does (captured 2026-12-16, `go/internal/api/testdata/java/repair_run/`)

Setup: `testdata/java/live.sh` (RGO-38), with cluster `testcluster` and keyspace
`reaper_test` holding `t_stcs` (STCS) and `t_twcs` (TWCS, blacklisted by
`blacklistTwcsTables: true`). Config defaults: `segmentCountPerNode: 16`, intensity 0.9,
`DATACENTER_AWARE`, `hangingRepairTimeoutMins: 30`. Every string error body is plain text with
`Content-Type: application/json`. A query integer that doesn't parse gives **404**
`{"code":404,"message":"HTTP 404 Not Found"}` (RGO-38). So does a path UUID that doesn't parse.

`POST /repair_run` (base query `clusterName=testcluster&keyspace=reaper_test&owner=me`):

| Capture | Query | Java |
|---|---|---|
| `post-no-cluster/keyspace/owner.txt` | one missing | 400 `clusterName argument missing` / `keyspace …` / `owner …` |
| `post-segcount-bad.txt` / `-nan.txt` | `segmentCountPerNode=1001` / `abc` | 400 `invalid query parameter "segmentCountPerNode", maximum value is 100000` (sic) / 404 |
| `post-parallelism-bad.txt` | `repairParallelism=foo` | 400 `invalid repair parallelism given "foo", must be one of: [sequential, parallel, dc_parallel]` (the enum's `toString` is lower case) |
| `post-intensity-zero.txt` / `-nan.txt` | `intensity=0` / `abc` | 400 `query parameter "intensity" must be in range (0.0, 1.0]: 0` / `invalid value for query parameter "intensity": abc` |
| `post-incremental-bad.txt` / `post-subrange-bad.txt` | `=yes` | 400 `invalid query parameter "incrementalRepair", expecting [True,False]` / `… "subrangeIncrementalStr" …` (sic) |
| `post-unknown-cluster.txt` | `clusterName=nope` | 404 `Cluster "nope" not found` |
| `post-dc-and-nodes.txt` | both | 400 `Parameters "datacenters" and "nodes" are mutually exclusive.` |
| `post-tables-and-blacklist.txt` | both | 400 `invalid to specify a table list and a blacklist` |
| `post-force-bad.txt` / `post-timeout-zero.txt` | `force=yes` / `timeout=0` | 400 `invalid query parameter "force", expecting [True,False]` / `invalid query parameter "timeout", should be higher than 0` |
| `post-unknown-keyspace.txt` / `-table.txt` / `-node.txt` | | 404 `no column families found for keyspace` / `keyspace doesn't contain a table named "nope"` / `cluster "testcluster" doesn't contain a node named "10.9.9.9"` |
| `post-unknown-dc.txt` | `datacenters=nodc` | **201** (datacenters aren't checked) |
| `post-ok.txt`, `post-ok-default.txt`, `post-incremental.txt` | | 201, `Location: http://127.0.0.1:18080/repair_run/<id>`, `RepairRunStatus` body with `segments_repaired` 0. The default run has `column_families: ["t_stcs"]` (TWCS blacklisted) |
| `post-incremental-conflict.txt` | same tables, other incremental flags | 409 `A repair unit <id> already exist for the same cluster/keyspace/tables but with a different incremental repair value. Requested value false \| Existing value: true` |

Other routes (`R1` is a NOT_STARTED run, `00000000-…` an unknown id):

| Capture | Request | Java |
|---|---|---|
| `get-run.txt` / `-missing.txt` / `-baduuid.txt` | `GET /repair_run/{id}` | 200 status / 404 `repair run <id> doesn't exist` / 404 JSON |
| `get-segments.txt` / `-missing.txt` | `GET …/segments` | 200 array of `RepairSegment` / 404 text as above |
| `state-same.txt` | `PUT …/state/NOT_STARTED` on NOT_STARTED | **204 with `Location`, no body** (Java sets an entity on a 204; Jersey drops it) |
| `state-bad.txt` | `…/state/foo` | 400 `invalid "state" argument: foo` |
| `state-missing-run.txt` | unknown run | 404 text |
| `state-unsupported.txt` | NOT_STARTED → PAUSED | 409 `Transition NOT_STARTED->PAUSED not supported.` |
| `state-start.txt`, `state-pause.txt`, `state-resume.txt`, `state-abort.txt` | transitions | 200, `Location`, **no body** |
| `state-start-same-unit.txt` | start a second run of a unit with a RUNNING run | 409 `repair unit already has run <unit id> in RUNNING state` |
| `state-from-aborted.txt` | ABORTED → RUNNING | 409 `Transition ABORTED->RUNNING not supported.` |
| `state-lowercase.txt` | `…/state/aborted` on a NOT_STARTED run | **500** Dropwizard. The state parses case-insensitively, but Java's `RepairRun.Builder` refuses ABORTED without a start time (`IllegalStateException`) |
| `intensity-ok.txt` (NOT_STARTED), `intensity-paused.txt` | `PUT …/intensity/0.7` | 200, `Location`, no body. **NOT_STARTED is allowed too** (current Java; the RGO-30 note says PAUSED only) |
| `intensity-running.txt` | RUNNING | 409 `repair run must first be paused` |
| `intensity-bad.txt` / `intensity-missing-run.txt` | `2` / unknown run | 400 range message / 404 text. **The intensity is parsed before the run is read** |
| `abort-seg-notrunning.txt` | run NOT_STARTED | 409 `Cannot abort segment on repair run with status NOT_STARTED` |
| `abort-seg-paused.txt` | run PAUSED | 200, one `RepairSegment` |
| `abort-seg-unknown.txt` | unknown segment of a PAUSED run | 500 Dropwizard (`NoSuchElementException`, RGO-30 note) |
| `abort-seg-missing-run.txt` / `abort-seg-baduuid.txt` | | 404 text / 404 JSON |
| `delete-no-owner.txt` / `-wrong-owner.txt` / `-running.txt` / `-missing.txt` / `-ok.txt` | `DELETE /repair_run/{id}[?owner=]` | 400 `required query parameter "owner" is missing` / 409 `Repair run <id> is not owned by the user you defined other` / 409 `Repair run with id "<id>" is currently running, and must be stopped before deleting` / 404 `Repair run %s<id> not found` (sic, literal `%s`) / 202 empty (owner compared case-insensitively: `owner=ME` deletes `me`'s run) |
| `purge.txt` | `POST /repair_run/purge` | 200, `Content-Type: application/json`, body `0` (a bare integer) |
| `list-all.txt`, `list-state.txt` | `GET /repair_run[?state=NOT_STARTED,running]` | 200 array. States are matched case-insensitively when validated and **case-sensitively when filtered** (`running` is valid but matches nothing; check `RunState.name()`) |
| `list-state-bad.txt` | `?state=foo` | 400 **with no entity**: Jetty's HTML error page |
| `list-cluster-missing.txt` / `list-cluster-all.txt` | `?cluster_name=nope` / `=all&limit=1` | 404 `Cluster "nope" not found` / 200, one run |
| `list-keyspace.txt` | `?keyspace_name=nope` | 200 `[]` |
| `list-limit-bad.txt` / `-zero.txt` / `-neg.txt` | `limit=x` / `0` / `-1` | 404 JSON / 200 `[]` / 500 Dropwizard |
| `cluster-runs*.txt` | `GET /repair_run/cluster/testcluster[?limit=1\|0\|-1]`, `/cluster/nope` | 200 array / 1 run / `[]` / 500 Dropwizard / 200 `[]` |

When a case is not in the tables, check the running Java (`live.sh restart` gives fresh
storage; then re-add `testcluster` with `POST /cluster?seedHost=127.0.0.1`). Commit new captures
with the others. The orchestrator stops the setup at the end of the batch: don't run `live.sh
stop`.

## Global Constraints

- **Branch.** `rgo-39-api-repair-run`, created from `go-rewrite` with this plan and the captures
  committed. Commit messages are `go/<area>: ... (RGO-39)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Roles: `POST`, `PUT` and `DELETE` take `RolesAllowed("operator")`, and `GET` takes `("user",
  "operator")`, copied from each Java annotation.
- RGO-35's body rules, RGO-38's `params.go` helpers and the 404 for a bad query integer.
- Port the Java tests as `TestRepairRunResource_<javaName>`. Go-only tests end in `GoExtra`.
- `make lint test build` passes in `go/`.

## Decisions (builder's calls)

1. **Path UUIDs.** Add a helper `pathUUID(w, r, name) (core.UUID, bool)` in `params.go` (or reuse
   one if RGO-38 added it). It parses with `core.ParseUUID` (check the name) and, on failure,
   answers `writeStatusError(w, 404)`. Auth runs first (RGO-36 note).
2. **`checkRequestForAddRepair(ctx, appCtx, q url.Values) (status int, msg string, ok bool)`**
   is a package function, shared with RGO-40. It checks in Java's exact order: clusterName,
   keyspace and owner present (`optString`: an empty value counts as absent, captured
   `post-owner-empty.txt`). Then `segmentCountPerNode` outside 0..1000,
   then parallelism (`strings.ToUpper` + parse against Java's enum names; the message lists
   Java's `toString` values in lower case), then intensity (`parseIntensity`, Java's
   `Double.parseDouble`: accept what `strconv.ParseFloat(strings.TrimSpace(s), 64)` accepts and
   check `1e-1`, `0x1p-1`, `NaN` against Java where it matters; at least `NaN` and `Infinity`
   must fail the range check as in Java), then the incremental and subrange strings
   (`TRUE`/`FALSE` case-insensitively), then the cluster lookup (404 `Cluster "<name>" not
   found`), then datacenters with nodes, then the version checks for subrange (< 4.0.0) and
   incremental (< 2.1.0): 400 with Java's message, or 500 text `find version of cluster <name>
   failed` on a facade error. Then tables with blacklist, `force` (`TRUE`/`FALSE`), and
   `timeout == 0`. The integer parameters (`segmentCountPerNode`, `repairThreadCount`,
   `timeout`) are parsed first by the caller: a failure is a 404, before any of these checks
   (Jersey converts parameters before the method runs).
3. **`POST /repair_run`** follows Java's flow after the check:
   - tables, blacklist and nodes go through the `RepairRunService` parsers. An
     `*service.IllegalArgumentError` gives 404 with its message. Other errors give 500 text with
     the message (`ReaperException` → `serverError().entity(e.getMessage())`);
   - datacenters go through `GetDatacentersToRepairBasedOnParam`;
   - the defaults are `timeout`, `hangingRepairTimeoutMins`, `force` = `strings.EqualFold(v,
     "true")`, and incremental and subrange from the query (`EqualFold`) or else from the
     config. `repairThreadCount` defaults to `cfg.RepairThreadCount` (check the Go config name);
   - `GetOrCreateRepairUnit(ctx, cluster, builder, force)`: when not found, 409 `An existing
     repair unit conflicts with your repair run.` When the unit's incremental **and** subrange
     flags both differ (Java's `&&`), 409 with the message above;
   - parallelism comes from the query or the config, and is forced to PARALLEL when incremental
     or subrange. Intensity comes from the query (Java's `Double.parseDouble`) or the config.
     Segments use `getSegments` (Java's logic, RGO-22 note: config `segmentCountPerNode`, the
     query value unless incremental without subrange, then -1);
   - `RegisterRepairRun(ctx, cluster, unit, cause (nil when absent), owner, segments,
     parallelism, intensity, false)`. On error, 500 text with the message;
   - 201, `Location: <base>/repair_run/<id>` (reuse RGO-38's `writeLocation(w, status, requestBaseURI(r)+"/repair_run/"+id)`), and the body
     `view.NewRepairRunStatus(run, unit, 0, now)`.
4. **`PUT /repair_run/{id}/state/{state}`** follows Java's order: read the run (404 text) →
   parse the state (`strings.ToUpper`, 400 `invalid "state" argument: <raw>`) → same state: 204
   with `Location` and no body → start, resume or retry while another run of the unit is RUNNING
   (`GetRepairRunsForUnit`): 409 → then start, pause, resume/retry or abort through
   `appCtx.RepairManager`. Success is 200 with `Location` and no body. Any other transition is
   409 `Transition A->B not supported.` An engine error (for example aborting NOT_STARTED,
   when Go's builder refuses it too) gives Dropwizard's 500 (`writeInternalError`), matching
   `state-lowercase.txt`. **Don't fix the abort-NOT_STARTED crash here.** It lives in
   `RepairRun.Builder`, and whether a run should be abortable before it starts is a product
   question: list it in the report.
5. **`PUT /repair_run/{id}/intensity/{intensity}`**: parse first (400), then read the run (404),
   then require PAUSED or NOT_STARTED (409 `repair run must first be paused`), then
   `UpdateRepairRunIntensity`. Success is 200 with `Location` and no body.
6. **`GET /repair_run/{id}`**: `view.NewRepairRunStatus(run, unit, doneSegments, now)` (RGO-37
   note). **`GET /repair_run/{id}/segments`**: `[]view.RepairSegmentJSON` in DAO order (`[]` when
   empty). **`POST …/segments/abort/{segment_id}`**: run missing → 404 text. A run that is not
   RUNNING or PAUSED → 409 `Cannot abort segment on repair run with status <STATE>`.
   `AbortSegment`: on a `*core.ReaperError` "No value present", Dropwizard's 500 (RGO-30 note).
   Any other engine error → 409 `Cannot abort segment <message>`. Success → 200 with one
   `RepairSegmentJSON`.
7. **Lists.**
   - `GET /repair_run/cluster/{clusterName}`: `limit` absent → the DAO default (1000, RGO-09
     note), 0 → `[]`, negative → Dropwizard 500 (Java's `subList` throws). Then
     `GetRepairRunsForClusterPrioritiseRunning` and a status per run as in `GET
     /repair_run/{id}`. An unknown cluster gives `[]`.
   - `GET /repair_run`: `splitStateParam` (Guava's `Splitter.on(',').trimResults(CharMatcher.anyOf(" ()[]\"'")).omitEmptyStrings()`,
     `RepairRunService.COMMA_SEPARATED_LIST_SPLITTER`; reuse the Go port if RGO-22 exported one). Any
     invalid chunk → **400 `writeStatusError`** (Java sends Jetty's HTML page; deviation like
     RGO-35's admin 404 and RGO-42's 405, so comment it). The desired states keep the raw chunk
     case, so filtering is case-sensitive on `state.String()`. `cluster_name` present and not
     `all` → `GetCluster` (not found → 404 `Cluster "<name>" not found`; another storage error →
     500 text `Failed find cluster <name>`). Otherwise all clusters. Per cluster,
     `GetRepairRunsForClusterPrioritiseRunning(name, limit)` with the same limit rules (0 → none,
     negative → 500), then `service.SortByRunState`, then the first `min(len, limit or 1000)`,
     then `getRunStatuses` (skip states not desired; `segmentsRepaired` = `run.SegmentCount`
     when DONE, else the DONE count), then the keyspace filter. `[]` when empty.
8. **`DELETE /repair_run/{id}`**: owner missing → 400. A known run: RUNNING → 409, owner differs
   (`strings.EqualFold`) → 409, running segments > 0 → 409 `Repair run <id> has running
   segments, which must finish before deleting`, otherwise `DeleteRepairRun` and 202 with an
   empty body. An unknown run: call `DeleteRepairRun` anyway and ignore any error (Java), then
   404 `Repair run %s<id> not found`, literal `%s` included (captured).
9. **`POST /repair_run/purge`**: `service.NewPurgeService(appCtx, dao).PurgeDatabase(ctx)` →
   200, `Content-Type: application/json`, body `strconv.Itoa(n)`. An error gives Dropwizard's 500.
10. **Clock.** `now` is `appCtx.Clock.Now()` everywhere a status is built.

## Tasks

### Task 1: parameters and validation
- [ ] `pathUUID` (if not already present). Port `testSplitStateParam`, `testGetIncrementalRepair`,
  `testGetSubrangeIncrementalRepair` and `testGetIntensity`, plus a Go table test of
  `checkRequestForAddRepair` covering every message above, in order (`GoExtra`). Implement
  decision 2. Commit.

### Task 2: add
- [ ] Port `testAddRepairRun`, `doesNotDisplayBlacklistedCompactionStrategies`,
  `displaysExplicitBlacklistedCompactionStrategies`, `testAddRunClusterNotInStorage`,
  `testAddRunMissingArgument` and `testAddRunMalformedForceParam`. Implement decision 3. Commit.

### Task 3: state and intensity
- [ ] Port `testTriggerNotExistingRun`, `testTriggerAlreadyRunningRun`,
  `testTriggerNewRunAlreadyRunningRun`, `testPauseNotRunningRun`, `testPauseNotExistingRun` and
  `testModifyIntensity`. Add Go tests for the same state (204), a bad state, ABORTED → RUNNING,
  and intensity on RUNNING / NOT_STARTED / bad value / unknown run. Implement decisions 4–5.
  Engine tests of this kind use `-race -count=10` on the ticket's tests. Commit.

### Task 4: reads, segments, lists
- [ ] Port `testGetSegments`. Add Go tests for `GET /repair_run/{id}` (missing, bad UUID),
  segment abort (not running, paused OK, unknown segment 500), both lists with every limit
  case, state filter, unknown cluster, `all`, and the keyspace filter. Implement decisions 6–7.
  Commit.

### Task 5: delete, purge, captures, auth, docs
- [ ] Delete and purge tests (decisions 8–9).
- [ ] `repair_run_capture_test.go`: replay every capture whose body doesn't depend on live
  data, and compare status, `Content-Type`, `Location` (host rewritten) and text body bytes (the
  500 ID matched by pattern). Compare JSON bodies (`post-ok.txt`, `get-run.txt`,
  `get-segments.txt`) as JSON with ids, dates and tokens masked: the same keys, value types and
  `null`s.
- [ ] Auth: a `user` token on `POST /repair_run` → 403; with no token, `GET
  /repair_run/notauuid` → 401 (RGO-36 note).
- [ ] Docs: add a "Note from RGO-39" to RGO-40 (`checkRequestForAddRepair`, `pathUUID`, location
  helper) and to RGO-45 (the Jetty HTML 400 deviation; `abort NOT_STARTED` → 500 as Java). Add a
  tickets README "Open decisions" row only if the user must decide something. Commit.
- [ ] `make lint test build` in `go/`, then self-review against the ticket's acceptance criteria
  ("every row in the table has a Go test for its success code and at least one error code") and
  this plan. Report.

## Review Focus
1. The order of validation in `POST /repair_run` matches Java message for message.
2. 204, 200 and 201 responses carry `Location`. Only 201 has a body.
3. Limit 0 and negative on both lists.
4. `Repair run %s<id> not found` is copied verbatim.
5. No `null` where Java writes `[]`.

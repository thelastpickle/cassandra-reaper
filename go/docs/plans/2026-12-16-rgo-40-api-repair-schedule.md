# RGO-40 Repair schedule endpoints Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `internal/api/repair_schedule.go` ports `RepairScheduleResource`, and `internal/api`
ports the PATCH body validation (`EditableRepairScheduleValidator`, `NullOrNotBlank`, and the
bean-validation `@Min`/`@Max` checks). Schedules can be created, listed, read, paused, resumed,
patched, triggered, deleted, and have their percent-repaired metrics read. Statuses, content
types and bodies match Java (captured live), except for one decided fix to PATCH.

**Architecture:** this follows RGO-38 and RGO-39 (read their "Note from" sections in the ticket:
`checkRequestForAddRepair` returns `(status, msg, err)`; call `queryIntsParse` first; reuse
`parseIntensity`, `checkRepairParallelismString`, `isJavaBooleanString`,
`defaultRepairThreadCount`, `writeJSONText`, `writeLocation`/`requestBaseURI`; Go's mux pattern
conflicts are handled as `registerRepairRunResource` does): a `repairScheduleResource` registered in
`registerResources`, RGO-38's `params.go` helpers and location helper, and RGO-39's
`checkRequestForAddRepair` and `pathUUID`. The PATCH body is decoded into
`core.EditableRepairSchedule` (pointer fields) by a small Jackson-compatible decoder in
`internal/api`.

**Tech Stack:** Go 1.26 `net/http`, `encoding/json`, `internal/api`, `internal/api/view`,
`internal/service`, `internal/storage`, `internal/core`. No new dependency.

**Spec:** `go/docs/tickets/RGO-40-api-repair-schedule.md`, including every "Note from" section
(RGO-31, 32, 35, 36, 37, 38, 39). Read them first. Where the ticket and current Java disagree,
follow Java.

Java sources: `resources/RepairScheduleResource.java`, `core/EditableRepairSchedule.java`,
`validators/*`. Tests: `resources/RepairScheduleResourceTest.java`,
`core/EditableRepairScheduleTest.java`, `validators/EditableRepairScheduleValidatorTest.java` and
`validators/NullOrNotBlankValidatorTest.java`.

Merged Go code to read first: RGO-38's and RGO-39's API files (`cluster.go`, `repair_run.go`,
`params.go`, `registerResources`, their test helpers and capture tests), `internal/api/errors.go`,
`internal/api/view/repair_schedule_status.go`, `internal/core/repair_schedule.go`
(`EditableRepairSchedule`, builder), `internal/service/repair_schedule_service.go`
(`IdenticalRepairUnit`, `ConflictingRepairSchedule`, `StoreNewRepairSchedule`,
`DeleteRepairSchedule`), `internal/service/scheduling_manager.go` (`PauseRepairSchedule`,
`ResumeRepairSchedule`), `internal/service/repair_unit_service.go` (`GetOrCreateRepairUnit`),
`internal/storage/repair_schedule_dao.go`, `internal/storage/storage.go`
(`GetPercentRepairedMetrics`) and `internal/service/context.go`. Note that
`AppContext.SchedulingManager` is an interface: the resource needs the concrete
`*service.SchedulingManager`, so see decision 1.

Test helpers already declared in `internal/api` tests (reuse them and never redeclare them):
`` `addRepairEnv` `adminMux` `assertLikeCapture` `blacklistTables` `compareRunCapture` `corsRequest` `deleteFixture` `get` `hasVaryOrigin` `jsonEqual` `jsonShape` `keys` `listEnv` `listIDs` `loadJavaCapture` `loginToken` `maskUUIDs` `methodSet` `modifyClusterSeeds` `newAuthServer` `newCaptureEnv` `newClusterResourceEnv` `newRepairRunEnv` `newResourceServer` `newRunCaptureEnv` `newTestServer` `newTestStorage` `pingMux` `readPEM` `routed` `rrQuery` `runStatus` `serve` `serverKeystore` `shapeOf` `startServer` `stubAutoScheduling` `stubMux` `testConfig` `testPing` `tlsClient` `tlsConfig` `wantLocationEnds` `wantStatus` `withBearer` `withCountingClusters`. Run `grep -h '^func ' go/internal/api/*_test.go` again before adding one.

## What Java does (captured 2026-12-16, `go/internal/api/testdata/java/repair_schedule/`)

Setup: `testdata/java/live.sh`, cluster `testcluster`, keyspaces `reaper_test` (`t_stcs`,
`t_twcs`) and `reaper_inc` (`t1`). The JVM runs in UTC. Every string error body is plain text
with `Content-Type: application/json`. A query integer or path UUID that doesn't parse gives a
404 JSON error (RGO-38, RGO-39).

`POST /repair_schedule` (base query `clusterName=testcluster&keyspace=reaper_test&owner=me`).
The checks shared with `POST /repair_run` (`checkRequestForAddRepair`) run first and give the
same messages:

| Capture | Query | Java |
|---|---|---|
| `post-no-owner.txt`, `post-unknown-cluster.txt`, `post-unknown-table.txt` | | 400 `owner argument missing` / 404 `Cluster "nope" not found` / 404 `keyspace doesn't contain a table named "nope"` |
| `post-days-bad.txt` | `scheduleDaysBetween=x` | 404 JSON |
| `post-trigger-bad.txt` | `scheduleTriggerTime=tomorrow` | 400 `invalid schedule_trigger_time` |
| `post-trigger-past.txt` | `2020-01-01T00:00:00` | 400 `given schedule_trigger_time is too far in the past: 2020-01-01T00:00:00Z` |
| `post-no-days.txt` | no `scheduleDaysBetween` | 400 `missing required parameter: scheduleDaysBetween`. **Checked after the trigger time** |
| `post-incremental-seq.txt` | `incrementalRepair=true&repairParallelism=SEQUENTIAL` | 400 `Incremental repairs only supports PARALLEL parallelism mode.` |
| `post-threshold-full.txt` | `percentUnrepairedThreshold=10`, not incremental | 400 `Triggering schedules on % unrepaired threshold is only allowed for incremental repairs.` |
| `post-ok.txt` | `scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00&intensity=0.75&segmentCountPerNode=8` | 201, `Location: …/repair_schedule/<id>`, **empty body** |
| `post-identical.txt` | the same unit again | 204 + `Location` of the existing schedule |
| `post-conflict.txt` | `scheduleDaysBetween=3&tables=t_stcs` | 409 + `Location` of the existing one, `A repair schedule already exists for cluster "testcluster", keyspace "reaper_test", and column families: [t_stcs]` |
| `post-conflict-same.txt` | conflicting unit, same days, owner and parallelism | 204 + `Location` of the existing one |
| `post-incremental-ok.txt` | `keyspace=reaper_inc&incrementalRepair=true&repairParallelism=PARALLEL&percentUnrepairedThreshold=10&adaptive=true&scheduleTriggerTime=2030-01-01` | 201. `get-s2.txt` shows `next_activation` `2030-01-01T00:00:00Z`, threshold 10, adaptive true, `segment_count_per_node` 0 |
| `post-trigger-offset.txt` → `get-s3.txt` | `2030-01-01T10:00:00+02:00` | `next_activation` `2030-01-01T08:00:00Z` |
| `post-trigger-default.txt` → `get-s4.txt` | no trigger time | `next_activation` = tomorrow 00:00 in the JVM zone (UTC) |

Other routes (`S1` reaper_test schedule, `S2` reaper_inc, `S3`, `S4`):

| Capture | Request | Java |
|---|---|---|
| `get-s*.txt`, `get-missing.txt`, `get-baduuid.txt` | `GET /repair_schedule/{id}` | 200 status / 404 `repair schedule with id <id> doesn't exist` / 404 JSON |
| `list-*.txt` | `GET /repair_schedule[?clusterName][&keyspace]` | 200 arrays (cluster+keyspace, cluster, keyspace, or all); an unknown cluster gives `[]` |
| `cluster-schedules*.txt` | `GET /repair_schedule/cluster/{name}` | 200 array; an unknown cluster gives `[]` |
| `put-no-state.txt` / `put-bad-state.txt` / `put-missing.txt` | `PUT /repair_schedule/{id}[?state=]` | 400 `"state" argument missing` / 400 `invalid "state" argument: foo` / 404 `repair schedule with id <id> not found`. **The schedule is read before the state is parsed** |
| `put-same.txt` | `state=active` on ACTIVE | 204 + `Location` (case-insensitive) |
| `put-pause.txt`, `put-resume*.txt` | PAUSED / ACTIVE | 200 + `Location`, no body |
| `put-deleted.txt` | `state=DELETED` | **400** `Transition PAUSED->DELETED not supported.` (400 here, 409 for runs) |
| `start.txt` / `start-missing.txt` | `POST /repair_schedule/start/{id}` | 200 with the status (`next_activation` = now) / 404 `repair schedule with id <id> doesn't exist` |
| `delete-active.txt` / `-no-owner.txt` / `-wrong-owner.txt` / `-missing.txt` | `DELETE /repair_schedule/{id}` | 409 `Repair schedule <id> currently running. Must be first stopped` / 400 `required query parameter "owner" is missing` / 409 `Repair schedule <id> is not owned by bob` / 404 `Repair schedule with id "<id>" not found`. **The owner is checked before the schedule is read** |
| `percent*.txt` | `GET /repair_schedule/{cluster}/{id}/percent_repaired` | 200 `[]` (also for unknown ids); 404 JSON for a bad UUID |

PATCH (`Content-Type: application/json`):

| Capture | Body | Java |
|---|---|---|
| `patch-ok.txt` | owner `" bob "`, intensity, days, segments, parallelism | 200 status; owner **trimmed** to `bob` |
| `patch-owner-only.txt` | `{"owner":"me"}` on S2 (adaptive, threshold 10) | 200, but Java **resets adaptive to false and the threshold to -1** (see decision 6) |
| `patch-threshold-only.txt`, `patch-adaptive-only.txt`, `patch-empty-object.txt`, `patch-camel.txt` | only threshold / only adaptive / `{}` / `{"daysBetween":5}` | 422 `{"errors":["The request body must contain at least one valid field value"]}`. Threshold and adaptive don't count, and unknown names are ignored |
| `patch-blank-owner.txt` | `{"owner":"  "}` | 422 `{"errors":["owner must not be empty if it is provided"]}` |
| `patch-ranges.txt` | intensity 2, days 32, segments -1, threshold 100 | 422, every violation, **sorted**: `daysBetween must be less than or equal to 31`, `intensity must be less than or equal to 1`, `percentUnrepairedThreshold must be less than or equal to 99`, `segmentCountPerNode must be greater than or equal to 0` |
| `patch-unknown-field.txt` | `{"owner":"x","foo":1}` | 200 (unknown fields ignored) |
| `patch-bad-enum.txt`, `patch-bad-json.txt` | `"nope"` parallelism / truncated JSON | 400 `{"code":400,"message":"Unable to process JSON"}` |
| `patch-lower-enum.txt` | `"parallel"` | 200 (case-insensitive enum) |
| `patch-string-int.txt`, `patch-float-int.txt` | `"5"`, `5.5` for days | 200, days 5 (Jackson coerces both) |
| `patch-no-body.txt`, `patch-null-body.txt` | none / `null` | 422 `{"errors":["The request body must not be null"]}` |
| `patch-text.txt` | `Content-Type: text/plain` | 415 `{"code":415,"message":"HTTP 415 Unsupported Media Type"}` |
| `patch-no-content-type.txt`, `patch-json-charset.txt` | no Content-Type / `application/json; charset=utf-8` | 415 / 200 |
| `patch-owner-number.txt`, `patch-adaptive-*.txt`, `patch-intensity-string.txt`, `patch-days-bool.txt`, `patch-array.txt` | type coercions | see decision 6 |
| `patch-missing.txt` / `patch-baduuid.txt` | unknown id / bad UUID | 404, **empty body, no Content-Type** / 404 JSON |

When a case is not in the tables, check the running Java (`live.sh restart` gives fresh
storage; re-add `testcluster` with `POST /cluster?seedHost=127.0.0.1`). Commit new captures.
Don't run `live.sh stop`.

## Global Constraints

- **Branch.** `rgo-40-api-repair-schedule`, created from `go-rewrite` with this plan and the
  captures committed. Commit messages are `go/<area>: ... (RGO-40)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Roles are copied from each Java annotation: `GET` takes `("user", "operator")`, everything
  else `("operator")`.
- RGO-35's body rules, RGO-38's parameter helpers, RGO-39's shared validation.
- Port the Java test names (`TestRepairScheduleResource_…`, `TestEditableRepairSchedule_…`,
  `TestEditableRepairScheduleValidator_…`, `TestNullOrNotBlankValidator_…`). Go-only tests end
  in `GoExtra`.
- `make lint test build` passes in `go/`.

## Decisions (builder's calls)

1. **Scheduling manager.** `PUT` needs `PauseRepairSchedule`/`ResumeRepairSchedule` on the
   concrete `*service.SchedulingManager`. Add `Options.SchedulingManager
   *service.SchedulingManager` (or a narrow interface `schedulePauser` with those two methods,
   which is preferred if it keeps the tests simple) to `api.Options`. A nil value answers
   Dropwizard's 500 on PUT (logged), and the RGO-43 note says to pass it. Don't type-assert
   `appCtx.SchedulingManager`.
2. **Trigger time** (`getNextActivationTime`). Absent → tomorrow at 00:00 in `time.Local`
   (Java: the JVM's default zone; the image runs in UTC), from `appCtx.Clock.Now()`. Present →
   a Joda `ISODateTimeFormat.dateTimeParser()` subset: `yyyy[-MM[-dd]]` optionally followed by
   `T` and `HH[:mm[:ss[.SSS…]]]`, optionally followed by `Z`, `±HH:mm`, `±HHmm` or `±HH`.
   Without an offset, use `time.Local`. Anything else gives 400 `invalid schedule_trigger_time`.
   Week dates (`2030-W01-1`) and ordinal dates (`2030-001`), which Joda accepts, are rejected:
   this is a deviation to comment and report. Then, `nextActivation` earlier than now minus 15
   minutes gives 400 `given schedule_trigger_time is too far in the past: <view's
   dateTimeToIso8601>` (UTC `Z`; reuse the view helper, exporting it if needed). The order is
   the shared checks, then the trigger time, then `scheduleDaysBetween` present.
3. **POST flow after the checks**, in Java's order: get the cluster, then tables, blacklist and
   nodes through the `RepairRunService` parsers (404 with the message on
   `*IllegalArgumentError`), then datacenters. `incremental` = `isIncrementalRepair(incremental)
   || isIncrementalRepair(subrange)`, where each is `EqualFold("true")` when present and the
   config value otherwise. Parallelism comes from the query or the config; not PARALLEL with
   incremental gives 400. Threshold (`optInt`, default -1) > 0 without incremental gives 400.
   `force` and `adaptive` are `EqualFold("true")`. `timeout` defaults to the config's hanging
   timeout. Build the unit, then: `IdenticalRepairUnit` found → 204 + `Location`.
   `ConflictingRepairSchedule` found → 204 when days, owner (`==`, case-sensitive) and
   parallelism are equal; otherwise without `force` → 409 + `Location` + message (RGO-31's
   note: the column families come from the builder, Java's `Set.toString`, sorted in Go).
   Then `GetOrCreateRepairUnit(…, force)`: not found → **204 with no body** (Java sets an
   entity on a 204; Jersey drops it, so verify on Java if you can produce the case). Found →
   check the two `checkState`s (a failure gives Dropwizard's 500), then `StoreNewRepairSchedule`
   with days (`getDaysBetween`), owner, segments (`getSegmentCount`: the query value or **0**),
   parallelism, intensity, force, adaptive, threshold. Any error gives 500 text with the
   message, except `*service.IllegalArgumentError`, which is Java's uncaught Guava
   `IllegalArgumentException`: check what Java answers there (probably Dropwizard's 500) and
   match it. Success is 201 + `Location`, with an **empty body**.
4. **`PUT /repair_schedule/{id}`**: state missing → 400, then read the schedule (404), then
   parse the state (`ToUpper`, 400), then same → 204 + `Location`. ACTIVE → PAUSED pauses and
   PAUSED → ACTIVE resumes, each 200 + `Location` with no body. Anything else → **400**
   `Transition A->B not supported.` A manager error gives Dropwizard's 500 (Java ignores the
   return value; an `IllegalStateException` there is uncaught).
5. **Reads.** `GET /repair_schedule/{id}` → `view.NewRepairScheduleStatus(schedule, unit)`.
   `GET /repair_schedule` uses Java's `getScheduleList` branches (cluster+keyspace, cluster,
   keyspace, all). `GET /repair_schedule/cluster/{cluster_name}` uses the cluster DAO. All of
   them write `[]` when empty. `POST /repair_schedule/start/{id}` sets `next_activation =
   appCtx.Clock.Now()`, updates and answers 200 with the status. `GET
   /repair_schedule/{clusterName}/{id}/percent_repaired` →
   `storage.GetPercentRepairedMetrics(cluster, id, now-1h in ms)` written as a JSON array of
   `{"cluster","node","repairScheduleId","keyspaceName","tableName","percentRepaired"}` (Java's
   getter names; add a small view type in `internal/api/view` with a test), `[]` when empty.
6. **PATCH.**
   - Content type: when the request's media type (`mime.ParseMediaType`) is not
     `application/json` (parameters such as `charset` allowed), answer 415 with
     `writeStatusError`. A missing `Content-Type` is also 415 (captured
     `patch-no-content-type.txt`).
   - Body: empty or `null` → 422 `{"errors":["The request body must not be null"]}`.
     Otherwise decode into a Jackson-like struct: unknown fields are ignored; the JSON names
     are `owner`, `repair_parallelism`, `intensity`, `scheduled_days_between`,
     `segment_count_per_node`, `percent_unrepaired_threshold`, `adaptive`. Integers accept JSON
     numbers (truncated toward zero, `5.5` → 5) and numeric strings (`"5"`). The enum accepts
     any case. Malformed JSON or a bad enum gives 400 `{"code":400,"message":"Unable to process
     JSON"}` (`writeError`). Captured Jackson coercions: a JSON number for `owner` becomes its
     text (`1` → `"1"`); `"adaptive":"true"` is accepted and `"yes"` → 400; `"intensity":"0.5"`
     is accepted; a boolean for an integer → 400; a top-level array → 400
     (`patch-*.txt`).
   - Validation → 422 `{"errors":[…]}`, the messages sorted as Dropwizard sorts them:
     `@NullOrNotBlank` owner (`owner must not be empty if it is provided`); `@Min`/`@Max` with
     `<field> must be greater than or equal to <n>` / `less than or equal to <n>`, using the
     Java field names `intensity` (0..1), `daysBetween` (0..31), `segmentCountPerNode`
     (0..1000) and `percentUnrepairedThreshold` (-1..99); and the class-level check (at least one
     of owner, repair_parallelism, intensity, days, segments is non-null): `The request body
     must contain at least one valid field value`. Write `errors.go`'s `writeValidationErrors(w,
     msgs)` with `Content-Type: application/json`.
   - Then the schedule: unknown → **404 with an empty body and no Content-Type**. Update via
     `applyRepairPatchParams`. When the DAO answers false → 500 with an empty body. Success → 200
     with the status of the patched schedule.
   - **Decided fix (the user, 2026-12-16):** in `applyRepairPatchParams`, an omitted
     `adaptive` or `percent_unrepaired_threshold` keeps the stored value. Java sets adaptive to
     false and the threshold to -1. Mark it `Deviation (decision 2026-12-16)`, test it, and add
     the decision to the tickets README "Open decisions" table (the "Java bugs" row lists the
     fixes, so append it there). `testApplyRepairPatchParams*` ports keep Java's assertions
     except where the fix changes them; say which in the test.
7. **DELETE**: owner missing → 400, then read (404 `Repair schedule with id "<id>" not found`),
   then ACTIVE → 409, then owner differs (`EqualFold`) → 409, then
   `RepairScheduleService.DeleteRepairSchedule` → 202 with an empty body.

## Tasks

### Task 1: PATCH body, validators, view
- [ ] Port `EditableRepairScheduleTest` and the two validator tests. Write the decoder and
  validation (decision 6, without the handler), `writeValidationErrors`, and the
  percent-repaired view type. Commit.

### Task 2: add
- [ ] Trigger time parser with a table test (every accepted form, offsets, past check, and the
  rejected week/ordinal forms). Then the POST handler (decisions 2–3) with tests for every
  capture row in the POST table, including identical, conflict, same and force. Commit.

### Task 3: state, reads, start, delete, percent
- [ ] Decisions 1, 4, 5 and 7 with tests for each row. Commit.

### Task 4: PATCH handler
- [ ] Port `testPatchRepairSchedule*` and `testApplyRepairPatch*`. Add Go tests for 415, null,
  422 sorting, unknown fields, coercions, a missing schedule (empty 404), and the decided fix.
  Commit.

### Task 5: captures, auth, docs
- [ ] `repair_schedule_capture_test.go`: replay the captures whose body doesn't depend on live
  data, and compare status, `Content-Type`, `Location` and text body bytes. Compare JSON bodies
  as JSON with ids and dates masked.
- [ ] Auth: a `user` token on `PATCH` → 403; no token → 401.
- [ ] Docs: tickets README (decision 6's row). Add a "Note from RGO-40" to RGO-43 (pass the
  scheduling manager in `api.Options`) and to RGO-45 (week/ordinal dates, PATCH fix, 422 shape).
  Commit.
- [ ] `make lint test build` in `go/`, then self-review against the ticket's acceptance criteria
  ("every row has a success-code and an error-code test") and this plan. Report.

## Review Focus
1. The order of checks in POST, PUT and DELETE matches Java (the captures show where Java reads
   before validating, and the reverse).
2. PATCH 422 messages and their order.
3. POST success has an empty body; 204s and 409 carry `Location`.
4. The decided PATCH fix, and nothing else, deviates.

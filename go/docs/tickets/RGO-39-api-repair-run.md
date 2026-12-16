# RGO-39: Repair run endpoints

**Estimate:** 2d · **Depends on:** RGO-30, RGO-36, RGO-37 · **Spec:** REST API scope (Repair runs); Must-not-break list

## Scope
`internal/api/repair_run.go`, porting `resources/RepairRunResource.java` (973 lines):

| Method and path | Params | Roles |
|---|---|---|
| `POST /repair_run` | query: `clusterName`, `keyspace`, `tables`, `owner`, `cause`, `segmentCountPerNode`, `repairParallelism`, `intensity`, `incrementalRepair`, `subrangeIncrementalRepair`, `nodes`, `datacenters`, `blacklistedTables`, `repairThreadCount`, `force`, `timeout` | operator. **201** with the `RepairRunStatus` body (`id` used by reaper-client-go) and a `Location` header |
| `GET /repair_run` | `state`, `cluster_name`, `keyspace_name`, `limit` | user, operator |
| `GET /repair_run/{id}` | | user, operator |
| `GET /repair_run/cluster/{clusterName}` | `limit` | user, operator |
| `PUT /repair_run/{id}/state/{state}` | | operator. RUNNING / PAUSED / ABORTED transitions through RepairManager; the 304 / 405 / 409 codes as Java |
| `PUT /repair_run/{id}/intensity/{intensity}` | | operator. Only when PAUSED (check) |
| `GET /repair_run/{id}/segments` | | user, operator |
| `POST /repair_run/{id}/segments/abort/{segment_id}` | | operator |
| `DELETE /repair_run/{id}` | `owner` | operator. **202** (reaper-client-go); refuses running runs; owner check |
| `POST /repair_run/purge` | | operator. **Plain-text integer** body (reaper-client-go parses it) |

Port all the validation in `addRepairRun`: missing params; parallelism parsing (and the forced
switch to PARALLEL for incremental); intensity in (0,1]; incremental version checks; `force`
semantics for conflicting units; and the `checkRequiredParameters` messages. Port the state
machine helpers (`isPausing`, `isStarting`, `isResuming`, `isAborting`, or whatever they are
called) and their status codes.

An invalid UUID in the path: Jersey returns 404 for `UUID` path params that don't parse. Match that.

## Tests
Port `resources/RepairRunResourceTest.java`.

## Acceptance criteria
- Ported tests pass.
- Every row in the table has a Go test for its success code and at least one error code.

## Notes from the storage tickets (RGO-09)
- `RepairRunDAO.GetRepairRunsForClusterPrioritiseRunning` maps `limit <= 0` to 1000. Java's
  `GET /repair_run/cluster/{name}?limit=0` returns `[]`, because `subList(0, 0)` is empty, and a
  negative limit throws. Handle an explicit 0 or a negative value in the handler, before the DAO
  call, so the response matches Java.
- `GetClusterRunStatuses` passes `limit` straight to SQL: 0 gives `LIMIT 0`, and a negative value
  gives no limit.

## Note from RGO-22

- `RepairRunService` exports `RegisterRepairRun` (cause `*string`, nil means "no cause specified"),
  `GetTableNamesBasedOnParam`, `GetNodesToRepairBasedOnParam`, `GetDatacentersToRepairBasedOnParam`,
  `SortByRunState` and `DefaultSegmentCountPerNode`. The parsers return `*service.IllegalArgumentError`
  with Java's exact texts; facade errors come back unchanged.
- The "segments per node" default lives in `RepairRunResource.getSegments` (Java, around lines
  512–522), not in the service: port it here.
- Keep rejecting `segmentCountPerNode < 0 || > 1000` with 400 as Java does: the Go
  `SegmentGenerator` errors on a total segment count ≤ 0 (RGO-06 deviation).

## Note from RGO-30

- `RepairManager.UpdateRepairRunIntensity(ctx, run, intensity)` has no state check, as Java's
  `RepairManager.updateRepairRunIntensity`: the PAUSED-only check in
  `RepairRunResource.modifyIntensity` is the only one, so port it here.
- `RepairManager.AbortSegment(ctx, runID, segmentID)` returns the segment as stored. A run or
  segment it can't find is a `*core.ReaperError` "No value present": in Java that is a
  `NoSuchElementException` from `Optional.get()`, which `abortRepairRunSegment` does not catch
  (it catches only `ReaperException` → 409 "Cannot abort segment ..."), so Java answers 500
  there. The resource checks the run first (404/409 as Java); map "No value present" to what
  Java's uncaught exception gives, not to 409.

## Note from RGO-34

- `POST /repair_run/purge` calls `service.NewPurgeService(appCtx, repairRunDao).PurgeDatabase(ctx)`
  and answers with the returned count. Unlike Java, each run is counted once (the Java bug of
  counting a run deleted by date and again by depth was fixed, decision 2026-12-16).

## Note from RGO-35
- Register handlers with `api.Server.HandleApp("GET /cluster/{name}", …)`; path values come
  from `r.PathValue`, already unescaped. A trailing slash is ignored and `%2F` / `//` are
  rejected before routing.
- Errors a resource returns as a String entity (`Response.status(…).entity("…")`, e.g.
  `Cluster with name "x" not found`) are sent by Java as plain text with the resource's
  `@Produces` type: use `writeText(w, status, "application/json", msg)`. Errors Dropwizard or
  Jersey generate (bean validation, `WebApplicationException` without entity) use
  `writeError(w, status, msg)` / `writeStatusError(w, status)` (`{"code":…,"message":…}`). JSON
  bodies use `writeJSON` (Jackson-like: no HTML escaping, no trailing newline).
- Unmatched routes (JSON 404), wrong methods (JSON 405 with `Allow`) and OPTIONS are handled by
  the router; a handler's own 404 passes through untouched.
- An uncaught panic becomes Dropwizard's 500 (`There was an error processing your request. It
  has been logged (ID …).`).

## Note from RGO-36
- Wrap every route with its Java `@RolesAllowed` roles:
  `s.HandleApp("GET /x/{id}", s.Auth().RolesAllowed("user", "operator")(h))`. Reads take
  `"user", "operator"`, writes `"operator"`; copy each annotation from the Java resource.
  `s.Auth()` is nil when access control is off, and the wrapper then passes everything through,
  so write each route once.
- Auth runs before the handler, so before path-parameter parsing: Java answers 401 before 404
  for a bad id (`GET /repair_run/notauuid` without credentials → 401). Unknown paths, wrong
  methods and OPTIONS are answered by the router first, without auth, as in Java.
- A `user` may only GET/HEAD/OPTIONS whatever the route roles say; `operator` may do
  everything. Roles come from the user store, not the token.
- The authenticated user (Java `@Auth User`) is `auth.UserFrom(r.Context())`.
- 401 is `text/plain` with `WWW-Authenticate: Bearer realm="realm"`; 403 is
  `{"code":403,"message":"User not authorized."}`. Both come from `auth`; handlers write
  neither.

## Note from RGO-37
- Every run body is `view.NewRepairRunStatus(run, unit, segmentsRepaired, now)` with `now` the
  server clock at request time (Java calls `DateTime.now()` in the constructor):
  - `POST /repair_run` (201): `segmentsRepaired` 0.
  - `GET /repair_run/{id}`, `PUT .../state/...`, `PUT .../intensity/...`: DONE segment count
    (`RepairRunResource.getRepairRunStatus`).
  - Lists (`getRunStatuses`): `segmentsRepaired` = `run.SegmentCount` when the run is DONE, else
    the DONE segment count.
- `GET /repair_run/{id}/segments`: a `[]view.RepairSegmentJSON` (`view.NewRepairSegmentJSON(seg)`
  per segment). `POST /repair_run/{id}/segments/abort/{segId}` returns one `RepairSegmentJSON`.
  Segment dates are epoch-millisecond numbers (Dropwizard default), unlike the ISO strings of
  `RepairRunStatus`; tokens are JSON integers of any size; `coordinatorHost`, `hostID` and unset
  dates are `null`.
- `intensity` goes through Java's float rounding: 0.9 is written `0.8999999761581421`, 1.0 is
  `1.0`. `duration` and `estimated_time_of_arrival` are `null` (present) when not computable; the
  ETA is set for DONE runs (= now). A negative duration (clock skew) is `0 seconds` in Go where
  Java answers 500.
- Through `writeJSON`, U+2028/U+2029 in `cause`/`owner` are escaped (JSON-equal). Sets are sorted.

## Note from RGO-38
- Wiring: `api.Options.App *service.AppContext` (its `Config`, `Storage`, `ClusterFacade`, `Clock`
  must be set). `api.New` calls `registerResources(s, app)` in `internal/api/resources.go`, which
  builds the shared `ClusterRepairScheduler` and `RepairScheduleService` once and registers each
  resource. Add your `register…Resource(s, …)` call there (pass the shared services you need
  rather than building new ones). With `App` nil no resource is registered.
- `internal/api/params.go` holds Jersey's parameter rules, checked against live Java: `optString`
  (first value; missing **or empty** is absent), `optInt` (`Integer.valueOf`: `+12` ok, ` 12`,
  `1.5` and out-of-int32 fail), `optBool` (`Boolean.valueOf`, never fails) and `formValues`.
  **A `@QueryParam` that fails conversion is a 404** `{"code":404,"message":"HTTP 404 Not Found"}`
  (`writeStatusError(w, 404)`), a `@FormParam` one is a 400. Form endpoints read the body only
  (`r.PostForm`) and answer 415 without an `application/x-www-form-urlencoded` Content-Type.
- `writeInternalError(w, logger, err)` (errors.go) is Dropwizard's 500 with a logged ID, for any
  exception the Java resource does not catch (storage `RuntimeException`s included).
- Tests: `newResourceServer(t, opts…)` (resources_test.go) returns a `*resourceEnv` with the
  server, the `AppContext`, the `FakeClusterFacade` (zero answers, Mockito-mock style) and the
  fake clock; `e.do(method, target, body, headers…)` sends through the whole chain. Capture
  replay helpers: `newCaptureEnv`, `jsonEqual` (cluster_capture_test.go). Java's
  `Vary: Accept-Encoding` is never compared.
- Live Java captures: `internal/api/testdata/java/live.sh` (start/restart/stop) runs Java Reaper
  on 127.0.0.1:18080 with one Cassandra node (`testcluster`); capture with `curl -si` and drop
  the `Date` header. `POST /cluster` returns 201 + `Location` with no body; reuse
  `writeLocation(w, status, location)` and `requestBaseURI(r)` (cluster.go) for `Location`.

# RGO-40: Repair schedule endpoints

**Estimate:** 2d · **Depends on:** RGO-32, RGO-36, RGO-37 · **Spec:** REST API scope (Schedules)

## Scope
`internal/api/repair_schedule.go`, porting `resources/RepairScheduleResource.java` (790 lines)
and `validators/*` (`EditableRepairScheduleValidator`, `NullOrNotBlank`):

| Method and path | Params | Roles |
|---|---|---|
| `POST /repair_schedule` | query: `clusterName`, `keyspace`, `tables`, `owner`, `segmentCountPerNode`, `repairParallelism`, `intensity`, `incrementalRepair`, `subrangeIncrementalRepair`, `scheduleDaysBetween`, `scheduleTriggerTime`, `nodes`, `datacenters`, `blacklistedTables`, `repairThreadCount`, `force`, `timeout`, `adaptive`, `percentUnrepairedThreshold` | operator; 201 plus `Location` |
| `GET /repair_schedule` | `clusterName`, `keyspace` | user, operator |
| `GET /repair_schedule/{id}` | | user, operator |
| `GET /repair_schedule/cluster/{cluster_name}` | | user, operator |
| `PUT /repair_schedule/{id}` | `state` (ACTIVE / PAUSED) | operator |
| `PATCH /repair_schedule/{id}` | JSON body `EditableRepairSchedule` (owner, repair_parallelism, intensity, scheduled_days_between, segment_count_per_node, adaptive, percent_unrepaired_threshold, …), validated | operator |
| `POST /repair_schedule/start/{id}` | | operator; starts a run now |
| `DELETE /repair_schedule/{id}` | `owner` | operator |
| `GET /repair_schedule/{clusterName}/{id}/percent_repaired` | | user, operator; list of `PercentRepairedMetric` from RGO-11's store |

Port the `scheduleTriggerTime` parsing (format and timezone), the next-activation computation,
conflict and identical-unit detection (409 / 204 / 304 semantics: copy exactly), the adaptive and
incremental constraints, and the validator messages for PATCH. Content type for PATCH:
`application/json`. Unknown fields: match Java's `FAIL_ON_UNKNOWN_PROPERTIES` setting.

## Tests
Port `resources/RepairScheduleResourceTest.java` and `core/EditableRepairScheduleTest` (if not done
in RGO-04), plus validator tests.

## Acceptance criteria
- Ported tests pass.
- Every row has a success-code and an error-code test.

## Note from RGO-31

- `RepairScheduleService.StoreNewRepairSchedule(ctx, cluster core.Cluster, repairUnit
  core.RepairUnit, daysBetween int, nextActivation time.Time, owner string, segmentCountPerNode
  int, repairParallelism core.RepairParallelism, intensity float64, force, adaptive bool,
  percentUnrepairedThreshold int) (core.RepairSchedule, error)` — Java's parameter order, with
  `ctx` first. Without `force`, a conflicting schedule is an `*IllegalArgumentError` with
  Guava's text: `A repair schedule already exists for cluster "<cluster>", keyspace "<ks>", and
  column families: [t1, t2]` (Java's `Set.toString`; Go sorts the column families). With `force`
  the conflict check is skipped entirely.
- `ConflictingRepairSchedule(ctx, cluster, unitBuilder)` / `IdenticalRepairUnit(ctx, cluster,
  unitBuilder)` return `(core.RepairSchedule, found bool, error)`; `*IllegalStateError` when a
  stored schedule's unit is on another cluster or keyspace (Java's `checkState`).
- `DeleteRepairSchedule(ctx, id) error` unregisters the gauges then deletes; an unknown id is a
  no-op returning nil.
- Build the service with `NewRepairScheduleService(ctx, appCtx, appCtx.Storage.RepairRunDao())`.

## Note from RGO-32

- `(*SchedulingManager).PauseRepairSchedule(ctx, schedule) (core.RepairSchedule, error)` stores
  PAUSED with pause time `appCtx.Clock.Now()`; `ResumeRepairSchedule` stores ACTIVE with a zero
  pause time. When the schedule is not stored (DAO answers false) both return
  `*IllegalStateError` `failed updating repair schedule <id>` (Java's IllegalStateException);
  DAO errors are returned as is.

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
- Every schedule body is `view.NewRepairScheduleStatus(schedule, unit)` (`GET /repair_schedule/{id}`,
  lists, `PATCH`, `POST /repair_schedule/start/{id}`); no clock is involved. There is no
  `run_history` property (the ticket's list predates the Java code). `percent_unrepaired_threshold`
  is -1 when unset; `intensity` uses Java's float rounding (0.75 stays `0.75`, 0.9 becomes
  `0.8999999761581421`).
- Java's order of `creation_time`, `pause_time` and `next_activation` changes between JVM runs;
  Go writes one fixed order. Compare bodies as JSON, not as text.
- Through `writeJSON`, U+2028/U+2029 in `owner` are escaped (JSON-equal). Sets are sorted.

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

## Note from RGO-39
- `checkRequestForAddRepair(ctx, appCtx, q url.Values) (status int, msg string, err error)`
  (`internal/api/repair_run.go`) is Java's static method, checked message for message against
  live Java. `status` 0 means the request passes; otherwise answer
  `writeJSONText(w, status, msg)` (plain text, `application/json`). `err` is a storage failure:
  `writeInternalError`. It reads the query itself; call `queryIntsParse(q, …)` (params.go)
  first with every `Optional<Integer>` parameter and answer `writeStatusError(w, 404)` on false
  (Jersey converts parameters before the method runs). Java's `RepairScheduleResource` passes
  its own `scheduleDaysBetween` etc. separately; the shared parameters keep the same names.
- Also in repair_run.go: `parseIntensity` (Java's `Double.parseDouble`, ported as
  `javaParseDouble`; refuses NaN, a decision-2026-12-16 deviation, since Java accepts it),
  `checkRepairParallelismString`, `isJavaBooleanString` (the `toUpperCase()` TRUE/FALSE check),
  `defaultRepairThreadCount` (1, Java's `getRepairThreadCount()` fallback; the Go config has no
  field), `writeJSONText` and `repairRunURI`.
- `pathUUID(w, r, name)` (params.go) parses a `@PathParam UUID` and answers Jersey's 404 on
  failure. `Location` headers: `writeLocation(w, status, requestBaseURI(r)+…)`; a 204 with a
  Java entity also keeps `Content-Type: application/json` (set it before `writeLocation`).
- `registerResources` now requires `App.RepairManager`; `newResourceServer` builds one (closed
  at cleanup). `newRepairRunEnv`, `setTables`, `setRunState`, `setSegmentState`, `storedRun`,
  `runStatus` and the capture helpers `newRunCaptureEnv`, `maskUUIDs`, `jsonShape`,
  `compareRunCapture` are test helpers you can reuse.
- Go's mux refuses two patterns where neither is more specific (e.g.
  `/repair_run/cluster/{name}` next to `/repair_run/{id}/segments`). Register the broader one
  with a wildcard and answer 404 inside when the literal segment does not match (see
  `registerRepairRunResource`); check Jersey's choice on the live Java first.

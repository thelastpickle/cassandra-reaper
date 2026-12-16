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

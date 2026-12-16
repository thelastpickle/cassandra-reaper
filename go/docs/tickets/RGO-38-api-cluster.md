# RGO-38: Cluster, node tokens, datacenterAvailability endpoints

**Estimate:** 2d · **Depends on:** RGO-19, RGO-21, RGO-36, RGO-37 · **Spec:** REST API scope (Clusters, Misc)

## Scope
`internal/api/cluster.go`, porting `resources/ClusterResource.java` (548 lines), and
`internal/api/reaper.go` for `ReaperResource` and the tokens endpoint of `NodeStatsResource`.

| Method and path | Params | Roles | Notes |
|---|---|---|---|
| `GET /cluster` | `seedHost` (query, optional) | user, operator | list of cluster names, filtered by seed host |
| `GET /cluster/{cluster_name}` | `limit` (query) | user, operator | `ClusterStatus` with `nodes_status`; `limit` applies to runs |
| `GET /cluster/{cluster_name}/tables` | | user, operator | map keyspace → tables |
| `POST /cluster` | `seedHost`, `jmxPort` (query) | operator | `jmxPort` accepted and ignored |
| `POST /cluster/auth` | form: `seedHost`, `jmxPort`, `jmxUsername`, `jmxPassword` | operator | JMX fields accepted and ignored. Keep the endpoint: the UI posts here |
| `PUT /cluster/{cluster_name}` | `seedHost`, `jmxPort` (query) | operator | **must return 200/201/204 as Java does** (reaper-client-go) |
| `PUT /cluster/auth/{cluster_name}` | form, as above | operator | |
| `DELETE /cluster/{cluster_name}` | `force` (query) | operator | **202** on success (reaper-client-go). Refuses while schedules or runs exist unless `force`; copy the messages |
| `GET /reaper/datacenterAvailability` | | user, operator | `{"datacenterAvailability": "ALL"}`; check the exact shape in `ReaperResource` |
| `GET /node/tokens/{clusterName}/{host}` | | user, operator | token list for a node via `ClusterFacade.getTokensByNode` |

Logic to port from `ClusterResource`: seed-host parsing (comma-separated, `host:port`?), cluster
name discovery and symbolic-name conversion, `findClusterWithSeedHost`, the add-or-update
flow (updating seeds of an existing cluster, `enableDynamicSeedList`), the
`Location` header on 201, and every status code and message (400 missing seed host, 403/409 on
conflicts, 404 unknown cluster, 500 unreachable). Drop the `Cryptograph` use: it only encrypts
JMX passwords.

## Tests
Port `resources/ClusterResourceTest.java` and `resources/ReaperResourceTest.java`. Use the fake
connection factory.

## Acceptance criteria
- Ported tests pass.
- Status codes and bodies match the table and Java for every error path in the test file.

## Notes from the storage tickets (RGO-08, RGO-11)
- `ClusterDAO.GetClusters` and `GetRepairUnitsForCluster` return a nil slice when nothing is
  found. Write `[]` in JSON where Java does.
- `GetCluster` returns `storage.NotFoundError` (`errors.Is(err, storage.ErrNotFound)`). Java's
  DAO returned `null`.
- A cluster whose `last_contact` is `LocalDate.MIN` is stored as Java's overflowed long and
  reads back as a date in year 169108099, the same as in Java. Render it as Java does.

## Note from RGO-19
- `ClusterFacade.GetTokensByNode(ctx, cluster)` returns each node's tokens sorted numerically
  ascending. Java groups a `HashMap`, so its lists are in hash order (deterministic, not
  meaningful). **The token order in `GET /node/tokens/{clusterName}/{host}` (NodeStatsResource)
  therefore differs from Java**: the contract suite must compare those lists as sets. This is a
  user-visible difference awaiting the user's confirmation. A nil token map (endpoint states
  unreadable, Java NPE) comes back as an error.
- `GetTablesForKeyspace` and `GetRangeToEndpointMap` are cached 60 s per (cluster name, keyspace)
  and return shared values: do not modify them.
- `NodeIsDirectlyAccessible(nodeDc, host)` drives `datacenterAvailability`; the SIDECAR disjunct is
  dropped (refused at startup).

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
- `GET /cluster/{name}`: `view.NewClusterStatus(cluster, "", false, runs, schedules, nodes)`.
  Java passes `jmx_username` `""` and `jmx_password_is_set` `false` with the HTTP management
  connection, so Go always passes those. `runs` mirrors `MemoryRepairRunDao.getClusterRunStatuses`:
  for each run, `segmentsRepaired` = DONE segments and the total = the run's segment count in
  storage (set `run.SegmentCount` to it before `view.NewRepairRunStatus(run, unit, done, now)`).
  `schedules` is `view.NewRepairScheduleStatus(schedule, unit)` per schedule of the cluster.
  `nodes` is `view.NewNodesStatusFromEndpointStates` (from the ClusterFacade). nil lists are
  written `[]`.
- `now` is the server clock at request time (Java's `DateTime.now()` in the constructor).
- `GET /cluster` returns the sorted names as a plain `[]string`; `GET /reaper/datacenterAvailability`
  returns `map[string]string{"datacenterAvailability": "<ALL|LOCAL|EACH|SIDECAR name>"}`. Both are
  byte-equal to Java through `writeJSON` (goldens `cluster_names.json`, `datacenter_availability.json`).
  `POST`/`PUT /cluster` have no body (201/200 with `Location`).
- Through `writeJSON`, U+2028/U+2029 inside strings are escaped (encoding/json always does it,
  Jackson does not): JSON-equal. Write a view's `MarshalJSON` bytes directly if byte-exactness ever
  matters.
- Sets (seed hosts, tables, nodes...) and map keys (`nodes_status` dcs/racks) come out sorted;
  Java writes hash order. Documented in `internal/api/view/testdata/javaviews/README.md`.

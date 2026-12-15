# Reaper in Go — Design

Date: 2026-12-07
Status: draft, pending approval

## Intent and why

Rewrite Cassandra Reaper in Go, restricted to the parts needed for a single-instance
deployment managed by k8ssandra-operator.

Why:
- **Fewer CVEs, easier patching.** The Java server drags in the JVM, Dropwizard, Jersey,
  Jackson, the DataStax driver, JMX/CXF, EclipseStore and their transitive trees. Each CVE in
  that tree is a release. A Go binary with a handful of direct dependencies and a
  distroless/scratch image shrinks that surface and makes a patch a `go get -u` + rebuild.
- **Smaller footprint, better efficiency.** No JVM heap; goroutines instead of thread pools
  so one instance can handle larger deployments (more clusters, more concurrent segments).
- **Simplification.** Much of the Java codebase is bloat (JMX, Cassandra storage, distributed
  coordination, sidecar mode, features nobody in the target deployment uses). A rewrite is
  the chance to drop it.

Target: a single Reaper instance, SQLite-backed, talking to Cassandra only through the
Management API, deployed by k8ssandra-operator and used by people through the existing web UI.

## Goals

1. **Drop-in replacement for k8ssandra-operator**: swapping the container image is enough.
   No operator change required.
2. **Repair engine ported as-is.** Same logic, same decisions in the same order, so given
   the same cluster and settings it repairs exactly what Java Reaper would.
3. **REST API compatible** for every endpoint kept (paths, methods, query/form params,
   status codes, JSON field names and shapes, error bodies with `message`).
4. **Existing data carries over**: an existing `reaper.db` written by Java Reaper (SQLite
   storage) is opened and used as-is.
5. **Existing web UI keeps working**, embedded in and served by the Go binary, with dropped
   features hidden.
6. Minimal dependency tree; static binary; small image.

## Non-goals

- Cassandra storage backend, EclipseStore storage, and the EclipseStore→SQLite migration.
- JMX (all of it: proxy, credentials, ports, `REAPER_JMX_*` config).
- Multiple Reaper instances / leader election / distributed segment locks; sidecar mode.
- Snapshots (`/snapshot/*`), diagnostic events (`/diag_event/*`, SSE), node stats other than
  tokens (`/node/tpstats|dropped|clientRequestLatencies|compactions`), `/crypto/encrypt`.
- `spreaper` CLI.
- Rewriting the web UI.

## Anti-goals (would be a failure even if it "works")

- Any change in repair behavior: which segments are generated, when they run, how failures,
  timeouts, hangs, intensity, pending compactions, busy hosts and topology changes are
  handled, how schedules activate (including adaptive and auto-scheduling).
- Requiring an operator change to deploy.
- Breaking any call `reaper-client-go` makes, or any JSON field it parses.
- Losing clusters, schedules or run history on upgrade from Java Reaper with SQLite storage.
- Re-growing a large dependency tree (e.g. a web framework, an ORM, a DI container).

## Constraints

- Single instance only. SQLite is the only store.
- Configuration comes from the same `REAPER_*` environment variables the current Docker
  image accepts (the operator sets env vars; it does not write YAML). Variables tied to
  dropped features (`REAPER_CASS_*`, `REAPER_JMX_*`, `REAPER_HEAP_SIZE`, …) are accepted and
  ignored, with a one-line warning at startup if set.
- Management API TLS configuration arrives as Java keystores
  (`REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH`, `REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH`,
  `REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR`) and must be read as-is.
- Ports/paths stay: app port (`REAPER_SERVER_APP_PORT`, default 8080), admin port
  (`REAPER_SERVER_ADMIN_PORT`, default 8081), `/webui`, `/prometheusMetrics` on the admin port.
- SQLite database at `${REAPER_MEMORY_STORAGE_DIRECTORY}/reaper.db`, schema from
  `src/server/src/main/resources/db/sqlite/001_init_schema.sql` (plus any later migrations
  in that directory at the time of the port).

## Approaches considered

1. **Split port in a fresh Go module (chosen).** Repair engine translated close to
   file-for-file so it can be reviewed side by side with the Java and verified by porting
   the Java tests; everything else (HTTP, config, storage, Management API access) written
   fresh in idiomatic Go, which is where the simplification lands. Parity proven by a
   black-box contract suite run against both servers.
2. **Idiomatic redesign of everything, including the repair engine.** Rejected: violates
   "repair logic unchanged" and makes equivalence unverifiable.
3. **Line-by-line transliteration of the whole codebase.** Rejected: carries over the
   bloat the rewrite is meant to remove.

Location: in-tree, new top-level `go/` directory next to `src/server` (decided). Keeps the
Java code at hand as reference and lets the contract tests drive both servers from one tree.

Management API TLS: read PKCS12/JKS keystores directly with a small library (decided, option
"a"), so the image swap stays a pure drop-in. PEM support may be added alongside.

## Deployment scope and startup guards

"Drop-in" covers k8ssandra-operator deployments that run a **single Reaper instance with
local storage (`REAPER_STORAGE_TYPE=memory`, SQLite) and HTTP management
(`REAPER_HTTP_MANAGEMENT_ENABLE=true`)**. Other operator configurations (Cassandra storage,
JMX, `PER_DC` / multiple instances, `SIDECAR`) are out of scope.

*Builder's call (proposed, not yet confirmed):* the binary **refuses to start** with a clear
error, never silently runs on an empty database, when it sees:
- `REAPER_STORAGE_TYPE` other than `memory`/`sqlite`;
- `REAPER_HTTP_MANAGEMENT_ENABLE` not `true` (JMX implied);
- `REAPER_DATACENTER_AVAILABILITY=SIDECAR`. `EACH` is refused too, because it implies several
  instances. `ALL` and `LOCAL` are accepted;
- a storage directory holding EclipseStore files and no `reaper.db`. The error tells the
  user to upgrade through a Java Reaper release that converts to SQLite first.

Variables tied only to dropped features and harmless to ignore (`REAPER_CASS_*` when storage
is memory, `REAPER_JMX_*`, `REAPER_HEAP_SIZE`) produce a warning, not a failure.

*Builder's call:* the binary accepts the image's existing subcommands so pod specs keep
working:
- `schema-migration`: runs the SQLite migrations and exits 0;
- `register-clusters <seeds> <host> [port]`: same behavior as `entrypoint.sh` today;
- no argument: runs the server.

*Builder's call:* **rollback to Java stays possible.** v1 makes no Go-only schema changes,
and every encoding matches Java's (UUIDs, JSON columns, timestamps). If a later schema change
needs a new migration, it goes into the shared `db/sqlite` directory so both
implementations know about it.

*Builder's call:* **Management API compatibility follows the current Java proxy.** The Go
client covers exactly the operations `HttpCassandraManagementProxy` and `HttpMetricsProxy`
call today, including their version fallbacks. Go Reaper therefore supports the same oldest
Management API version that Java Reaper supports now.

## Scope of the REST API

Kept — same paths, params, status codes and JSON:

| Area | Endpoints |
|---|---|
| Health | `GET`/`HEAD /ping` (204 when up), health check on admin port |
| Auth | `POST /login` (form: `username`, `password`, `rememberMe`), logout, `GET /jwt` if Java exposes it, JWT bearer and session cookie handling as today, basic auth as today |
| Clusters | `GET /cluster`, `GET /cluster/{name}` (incl. `nodes_status` structure), `GET /cluster/{name}/tables`, `POST /cluster`, `POST /cluster/auth`, `PUT /cluster/{name}` (`seedHost`), `PUT /cluster/auth/{name}`, `DELETE /cluster/{name}` |
| Repair runs | `POST /repair_run`, `GET /repair_run` (`cluster_name`, `keyspace_name`, `state`), `GET /repair_run/{id}`, `GET /repair_run/cluster/{name}`, `PUT /repair_run/{id}/state/{state}`, `PUT /repair_run/{id}/intensity/{i}`, `GET /repair_run/{id}/segments`, `POST /repair_run/{id}/segments/abort/{segId}`, `DELETE /repair_run/{id}`, `POST /repair_run/purge` |
| Schedules | `POST /repair_schedule`, `GET /repair_schedule`, `GET /repair_schedule/{id}`, `GET /repair_schedule/cluster/{name}`, `PUT /repair_schedule/{id}`, `PATCH /repair_schedule/{id}`, `POST /repair_schedule/start/{id}`, `DELETE /repair_schedule/{id}`, `GET /repair_schedule/{cluster}/{id}/percent_repaired` |
| Misc | `GET /reaper/datacenterAvailability`, `GET /node/tokens/{cluster}/{host}` |

Must-not-break list (from `k8ssandra/reaper-client-go`): `HEAD /ping`→204;
`POST /login` returning JSON `{token, username, roles}` (and/or `JSESSIONID` + `GET /jwt`);
`PUT /cluster/{name}?seedHost=` → 200/201/204; `DELETE /cluster/{name}` → 202;
`POST /repair_run` → 201 with `id`; `DELETE /repair_run/{id}?owner=` → 202;
`POST /repair_run/purge` → plain-text integer; RepairRun, RepairSchedule, segment and
cluster JSON field names as parsed by the client. Errors as JSON `{"message": …}`.

Dropped: `/snapshot/*`, `/diag_event/*`, `/node/{tpstats,dropped,clientRequestLatencies,compactions}/*`,
`/crypto/*`. These return 404.

## Architecture (decided parts)

Go module at `go/`, producing one binary `reaper`.

- **HTTP**: stdlib `net/http` with Go 1.22+ method/path patterns. No web framework. App
  server and admin server as two `http.Server`s.
- **Config**: read `REAPER_*` env vars directly (the env var is the source of truth, not a
  templated YAML). Defaults equal the Java defaults in `cassandra-reaper.yml` / the docker
  scripts. An optional YAML config file with the same keys may be supported for non-k8s use.
- **Storage**: `modernc.org/sqlite` (pure Go, no cgo → static binary). Plain SQL, no ORM.
  Uses the existing schema and migration files so Java-written databases open unchanged;
  same UUID encoding as `UuidUtil`, same JSON-in-column encodings as `JsonParseUtils`.
- **Management API client**: generated with OpenAPI Generator from the Management API's
  `management-api-server/doc/openapi.json` (pinned version), trimmed to the operations
  `HttpCassandraManagementProxy` and `HttpMetricsProxy` use, committed under `go/`.
- **TLS to Management API**: keystore/truststore loading via a small PKCS12/JKS library;
  same file-watch/reload behavior as the Java `HttpManagementConnectionFactory` if it has one.
- **Repair engine**: Go ports of `RepairRunner`, `SegmentRunner`, `RepairManager`,
  `SegmentGenerator`, `RingRange`, `RepairRunService`, `RepairScheduleService`,
  `RepairUnitService`, `SchedulingManager`, `ClusterRepairScheduler`,
  `AutoSchedulingManager`, `PurgeService`, `Heart`, `RepairStatusHandler` handling, and the
  `ClusterFacade` logic they depend on. Structure follows the Java classes one-to-one so a
  reviewer can diff behavior. Thread pools / `ListeningExecutorService` / timers become
  goroutines, `context.Context` cancellation and channels; locks that existed for
  multi-instance coordination collapse to in-process mutual exclusion with the same
  semantics for a single instance.
- **Auth**: users from `REAPER_AUTH_USER`/`PASSWORD` and `REAPER_READ_USER`/`PASSWORD`;
  roles and which endpoints each role can call as today; JWT via `golang-jwt`.
- **Metrics**: `prometheus/client_golang` on admin port `/prometheusMetrics`. Repair-related
  metric names identical to what Java exports today via the Dropwizard→Prometheus bridge
  (e.g. those registered in `RepairRunner`, `SegmentRunner`, `HttpManagementConnectionFactory`).
  JVM metrics are replaced by Go runtime metrics.
- **Web UI**: the existing `src/ui` build, embedded via `embed.FS`, served at `/webui`. UI
  edits limited to hiding menu entries/buttons for dropped features (snapshots, diag events,
  node stats popups other than tokens).
- **Image**: multi-stage build to a distroless (or scratch + CA certs) image; entrypoint is
  the binary itself (no shell scripts).

## Verification

- **Ported tests as spec**: every Java test under `src/server/src/test/java/io/cassandrareaper/service`
  that covers kept behavior (`RepairRunnerTest`, `RepairRunnerHangingTest`,
  `RepairRunnerTopologyChangeTest`, `SegmentRunnerTest`, `SegmentGeneratorTest`,
  `RingRangeTest`, `RepairManagerTest`, `SchedulingManagerTest`,
  `ClusterRepairSchedulerTest`, `AutoSchedulingManagerTest`, `PurgeServiceTest`,
  `RepairRunServiceTest`, `RepairScheduleServiceTest`, `RepairUnitServiceTest`, `HeartTest`)
  is ported with the same cases and expectations, against a fake Management API proxy.
- **Contract suite**: black-box HTTP tests that run the same requests against Java Reaper
  (SQLite storage, HTTP management) and Go Reaper and compare status codes and JSON
  (ignoring IDs/timestamps). Priority: every `reaper-client-go` call, then every UI call.
- **Data compatibility test**: a `reaper.db` produced by Java Reaper (with clusters,
  schedules, runs, segments) opened by Go Reaper and served identically.
- **End-to-end**: at least one run against a real Cassandra with the Management API (e.g.
  the k8ssandra management-api image) that completes a full and an incremental repair.

## Open question

- **Concurrency caps.** *Resolved by the user (2026-12-15):*
  - **Kept exactly:** `REAPER_MAX_PARALLEL_REPAIRS` (repair runs per cluster at once) and
    `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS`.
  - **Removed:** `REAPER_REPAIR_RUN_THREADS`. In Java each SegmentRunner holds a thread of that
    pool for its whole segment, so the pool size capped concurrent segments across all clusters.
    Go runs every RepairRunner and SegmentRunner in its own goroutine. Reaper already allows at
    most one segment per node (replica locks and the busy-node checks), so the cap protected
    nothing, and without it every node of a large cluster can be busy during a repair. This is
    an intended change in *how many segments run at once* on clusters where Java's pool was full
    (roughly more than 15 concurrent segments); which segments run, and on which nodes, is
    unchanged. The variable is still accepted, and ignored with a startup warning (RGO-03's
    mechanism), so existing deployments start.
  - **Removed, internal pools:** RepairRunner's node-metrics pool (10), Heart's ForkJoinPool (64),
    CompactionProxy's executor. Plain goroutines; the calls stay bounded by the number of nodes.
  - **Kept, for ordering:** single-thread executors that serialize work (ClusterFacade's
    cluster-state updates, the HTTP proxy's per-repair notification executor).

## Left to the builder

- Internal package layout under `go/`, naming, logging library (stdlib `log/slog` preferred).
- Exact choice of PKCS12/JKS library and SQLite migration runner (hand-rolled is fine).
- How the contract suite starts the Java server (docker image of current release is fine).
- Order of work, as long as the repair engine and its ported tests land before the API is
  declared done.
- Build/CI wiring for `go/` (GitHub Actions job alongside the Java ones).

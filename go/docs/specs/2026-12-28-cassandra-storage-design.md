# Go Reaper on Cassandra storage, with several instances — Design

Status: draft, 2026-12-28. Branch `go-cassandra` (epic), PRs into `go`.

## Intent and why

The Go rewrite is moving toward parity with Java Reaper. The last large gap is the Cassandra
storage backend, and with it running several Reaper instances against one keyspace. The config
design (`2026-12-22-yaml-config-file-design.md`) planned this as two projects: single-instance
Cassandra storage, then multiple instances. They are merged into this one project (user decision),
because on Cassandra Java always runs its distributed code, even with one instance.

Who it is for: operators running Java Reaper on Cassandra storage, alone or as a fleet (`ALL`,
`LOCAL`, `EACH` or `SIDECAR`), who want to switch to the Go binary while keeping their `reaper_db`
keyspace, their clusters, schedules and run history, and their configuration.

How they switch (user decision): **the whole fleet at once**. Stop every Java instance, start Go
instances on the same keyspace. Rolling back is the same in reverse. Go and Java instances never
run against one keyspace at the same time.

## Goals

1. `storageType: cassandra` (file) and `REAPER_STORAGE_TYPE=cassandra` (Docker mode) work, with
   the `cassandra:` block and the `REAPER_CASS_*` variables, as in Java.
2. Go opens a keyspace Java has been using and sees all of its clusters, repair units, schedules,
   runs and segments. Java, started again on a keyspace Go has used, sees all of Go's (rollback).
3. Several Go instances run against one keyspace in each of the four datacenter modes — `ALL`,
   `LOCAL`, `EACH`, `SIDECAR` (user decision: both `EACH` and `SIDECAR`) — and coordinate as
   Java instances do: heartbeats, leader election per repair run, replica locks in
   `running_repairs`, node metrics and node operations shared through the keyspace, percent
   repaired metrics shared through `percent_repaired_by_schedule`. As in earlier projects, only
  paths that have a caller in Go are ported (designer's call): Go's Management API proxy collects
  no generic metrics and Go dropped the tpstats / dropped-messages / latency endpoints (RGO-17), so
  `node_metrics_v3` storage and the tpstats-from-storage read are not ported unless the builder
  finds a live caller; compactions through `node_operations` and percent repaired are.
4. `reaper schema-migration` brings a keyspace to the schema Go uses, as Java's command does.
5. SQLite mode is unchanged.

## Non-goals

- **Mixed Java and Go fleets** (user decision). Coordination only has to work Go to Go. It follows
  Java's design and tables, but its fine detail (heartbeat timing, lock TTLs, leader row contents)
  does not have to interoperate with a live Java instance.
- **Upgrading old keyspaces.** Java's code migrations (`Migration016` … `Migration034`,
  `FixRepairRunTimestamps`, `FixRepairSegmentTimestamps`) are not ported. A keyspace below Java's
  latest schema version is refused (see Schema).
- JMX, snapshots, diagnostic events, EclipseStore: still out, as in earlier projects. Their tables
  (`snapshot`, `diagnostic_event_subscription`) are created with the schema and otherwise left
  alone.
- A startup check that refuses to run while a Java instance is still heartbeating. It was
  proposed in conversation, then dropped by the designer: `running_reapers` holds no field that
  tells a Java instance from a Go one, and Go may not add one (the schema is Java's). Go
  instances would trip the check on each other. The release notes and README say instead to stop
  every Java instance before starting Go.
- Cassandra versions the Java schema does not run on. Java's schema uses
  `additional_write_policy`, so the storage cluster must be Cassandra 4.0 or later, as for Java.

## Anti-goals (a failure even if it works)

- Data Go writes that Java cannot read, or reads differently (rollback must keep working).
- Any change to the keyspace's schema: no new table, column, index or table option.
- Two instances repairing the same replica at the same time, or a run left with no leader after
  the instance that led it dies.
- Any change to SQLite-mode behaviour, including log lines and timings.
- Logging passwords, secrets or substituted values (as in the config project).
- Dependencies beyond `github.com/apache/cassandra-gocql-driver/v2` (latest release) and what it
  pulls in.

## Constraints

- **Java's semantics.** Every query, consistency level, lightweight-transaction condition, TTL and
  table choice follows Java master `86623305` (`CassandraStorageFacade`, the `Cassandra*Dao`
  classes, `CassandraConcurrencyDao`, `MigrationManager`). Where Java writes one value to several
  tables (`repair_run`, `repair_run_by_cluster_v2`, `repair_run_by_unit`, …), Go writes the same
  tables, so Java's reads find what Go wrote.
- **Port style, as in RGO and CFG.** Each ported file carries the Java member → Go member table;
  Java's log lines, logger names and error texts are kept; Java's tests are ported as the spec.
- **Driver.** `github.com/apache/cassandra-gocql-driver/v2`, latest release at the time of the
  first ticket. Java's `ReaperRetryPolicyFactory` / `RetryPolicyImpl` and the
  `MultiIpPerNodeAddressTranslator` are ported onto the driver's retry and address-translator
  hooks.
- **Toolchain and CI** as today: `make lint test build`, the `Go`, `Go quality` and `Go e2e`
  workflows, owned coverage at or above the current baseline.

## Approaches considered

1. **Port Java's split** (chosen by the user). A new package `internal/storage/cassandra`
   implements the five DAO interfaces Go already has, and a second interface ported from Java's
   `IDistributedStorage` (leader election, heartbeats, segment locks, metrics, node operations).
   The engine branches where Java branches on `instanceof IDistributedStorage` or
   `context.isDistributed`. SQLite stays as it is. Java's distributed and sidecar tests port
   one-to-one. Cost: Java's two-path branches stay in the engine.
2. **One engine path.** SQLite gains an in-process version of the distributed interface and the
   engine always runs the distributed path. Simpler engine, but it stops mirroring Java, Java's
   tests stop mapping one-to-one, and SQLite mode changes in small ways (an anti-goal).
3. **A shared storage layer for both backends.** Ruled out: Java's Cassandra model is
   denormalized (one table per query), so sharing code would bend one backend to fit the other.

## Design (decided)

### Storage interface

`storage.Storage` is today a concrete SQLite type used by the engine, the API and the app
(`internal/service/context.go`, `internal/api/health_check.go`, `cmd/reaper/app.go`, the engine
test fixtures). It becomes an interface carrying what Java's `IStorageDao` carries in Go today
(the five DAO accessors, replica locks, percent-repaired metrics, `IsStorageConnected`,
`IsPersistent`, `ClearDatabase`, `Close`). The SQLite type keeps its behaviour and implements it.

A second interface, `storage.Distributed`, is Java's `IDistributedStorage` minus what Go dropped:
`TakeLead`, `RenewLead` (each with and without a TTL), `GetLeaders`, `ReleaseLead`,
`CountRunningReapers`, `GetRunningReapers`, `SaveHeartbeat`, `GetNextFreeSegmentsForRanges`,
`PurgeMetrics`, `OperationsDAO` (`storeOperations`, `listOperations`, `purgeNodeOperations`), and
the metrics calls only where Go has a caller (see Goals 3). Only the
Cassandra storage implements it. Engine code tests for it with a type assertion where Java uses
`instanceof`.

### The Cassandra package

`internal/storage/cassandra` ports `CassandraStorageFacade`, the five DAOs Go uses
(cluster, repair unit, repair run, repair segment, repair schedule), `CassandraConcurrencyDao`,
`CassandraMetricsDao`, `CassandraOperationsDao`, `MigrationManager` (the version check and the
`034_init_reaper_db.cql` script only), the retry policy and the address translator.

### Schema

- The keyspace must exist, as in Java (Java never creates it). A missing keyspace is refused with
  Java's error.
- A keyspace with no `schema_migration` rows gets Java's `034_init_reaper_db.cql`, applied the way
  Java's migration library applies it, and the `schema_migration` / `schema_migration_leader` rows
  Java would write, so that Java later opens it as up to date.
- A keyspace at Java's latest schema version is opened as is.
- A keyspace below it is refused: "keyspace <name> is at schema version N; upgrade it with Java
  Reaper first, then start Go Reaper" (wording the builder's call; it must name the version and
  the remedy).
- A keyspace above it (migrated by a newer Java release) is refused too, naming both versions
  (designer's call). Java opens such a keyspace, but Go would risk writing rows a newer Java
  misreads, which breaks rollback. Java master's latest version is 34: master ships only
  `034_init_reaper_db.cql`, and on Cassandra 4.0+ the code migrations Java runs after it change
  nothing, so applying only the script gives what Java produces.
- Schema agreement waits follow `schemaOptions` as Java's do.

### Configuration

- `storageType: cassandra` is accepted in both modes. The CFG validation that refuses it goes.
- The `cassandra:` block, as Java's `CassandraFactory` reads it. Honored: `type` (`basic`),
  `sessionName`, `sessionKeyspaceName`, `contactPoints` (`host`, `port`),
  `loadBalancingPolicy` (`type: default`, `localDataCenter`), `retryPolicy` (`type: default`),
  `schemaOptions` (`agreementIntervalMilliseconds`, `agreementTimeoutSeconds`,
  `agreementWarnOnFailure`), `requestOptionsFactory` (`requestTimeout`,
  `requestDefaultIdempotence`), `authProvider` (`type: plain-text`, `username`, `password`),
  `ssl` (`type: jdk`), `addressTranslator` (`type: multiIpPerNode`, `ipTranslations`). These are
  every key Java's samples and the image's `configure-persistence.sh` write. Any other key follows
  the existing rule: refused when it changes behaviour, warned when it does not.
- **TLS trust material** (`ssl: type: jdk`, or `REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED`):
  Java's `jdk` type takes the JVM's default SSL context, which operators set through `JAVA_OPTS`.
  Go reads the same flags from `JAVA_OPTS` (user decision): `-Djavax.net.ssl.trustStore`,
  `trustStorePassword`, `trustStoreType`, `keyStore`, `keyStorePassword`, `keyStoreType`. It loads
  them with the JKS/PKCS12 loader in `internal/management/tlsstore`. A keystore supplies the
  client certificate. With no trustStore flag, Go trusts the system CA pool (the JVM's default
  trust is its own CA bundle). The certificate chain is always verified. The server's hostname is
  **not** checked by default (user decision); no setting turns it on (designer's call, YAGNI).
  `JAVA_OPTS` stays ignored with its warning when Cassandra TLS is off. When TLS is on, the
  warning names only the flags Go does not use. Passwords from `JAVA_OPTS` are never logged.
- `activateQueryLogger` is honored (logs each query as Java's query logger does, without bound
  values that could hold secrets).
- Docker mode renders the Cassandra part of `configure-persistence.sh` from `REAPER_CASS_*`, as
  the image does, with Java's defaults from the Dockerfile.
- `EACH` and `SIDECAR` are accepted with Cassandra storage and refused with SQLite, with Java's
  messages ("Cassandra backend storage is the only one allowing …").

### Several instances

The engine gains Java's distributed paths, each ported with its tests:

- `Heart`: heartbeat to `running_reapers`, switching to distributed when a second instance shows
  up (`ALL`, `LOCAL`, `EACH` are lazy; `SIDECAR` is distributed from the start), and the
  metrics-collection beat for distributed and collocated instances.
- `RepairManager`: leader election per run (`takeLead`, `renewLead`, `releaseLead`), resuming runs
  whose leader is gone, abandoning runs it no longer leads.
- `RepairRunner` / `SegmentRunner`: `GetNextFreeSegmentsForRanges`, replica locks in
  `running_repairs`, the `LOCAL` / `EACH` / `SIDECAR` rules for which nodes and segments an
  instance may touch.
- `SchedulingManager`: running schedules only on the instance chosen from `getRunningReapers`.
- `ClusterFacade`: reading node operations (compactions) from storage when the node is not
  reachable from this instance.
- `MetricsService`, `PurgeService`: storing and purging the shared data that has a caller.
- Sidecar startup: `maybeInitializeSidecarMode` (self-registration of the local cluster).

### Unchanged

SQLite mode; the API surface; the web UI; everything the config project decided.

## Verification

- **DAO and coordination tests against a real Cassandra.** Java's storage tests
  (`CassandraRepairSegmentDaoConditionalUpdateTest` and the Cassandra halves of the DAO tests) and
  the distributed paths of `HeartTest`, `RepairManagerTest`, `SchedulingManagerTest`,
  `SegmentRunnerTest`, `ClusterFacadeTest`, `PurgeServiceTest`, ported. They need a Cassandra
  4.0+ node; they are skipped when none is configured and always run in CI.
- **Java compatibility, both ways**, with the master `86623305` jar as oracle:
  Java writes a keyspace (clusters, units, schedules, runs at each state, segments), Go reads it
  and the API answers as Java's does; Go writes one, Java reads it.
- **Acceptance scenarios** from `ReaperCassandraIT`, `ReaperCassandraEachIT` and
  `ReaperCassandraSidecarIT` ported into `go/e2e`: two datacenters, several Go instances per
  mode, a repair run completing across them.
- **TLS**: a Cassandra node with client-certificate TLS, trust and keystore given through
  `JAVA_OPTS` (JKS and PKCS12); an untrusted server certificate is refused; a certificate whose
  name does not match the host is accepted.
- **Failure cases**: an instance killed mid-run (its locks expire, another instance takes the
  lead and finishes); a keyspace below the latest version (refused); a missing keyspace
  (refused); wrong credentials (refused with the driver's error, password not logged).
- The Docker image's smoke test gains a Cassandra-storage run.

## Left to the builder

- The interface names and the exact split of `storage.Storage` into interfaces.
- How tests get a Cassandra node (compose service, env variable, CI wiring).
- Ticket breakdown and order, under the existing ticket workflow.
- Java's latest schema version number and the exact `schema_migration` rows to write (read from
  `MigrationManager` and the migration library at master `86623305`).
- Whether `node_metrics_v1` / `node_metrics_v3` have any caller in Go once the distributed paths
  are traced (port only what has one).

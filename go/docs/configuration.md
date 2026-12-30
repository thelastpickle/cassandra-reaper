# Configuration: `cassandra-reaper.yml`

Go Reaper reads Java Reaper's configuration file, `cassandra-reaper.yml`, the way Java does:
Dropwizard 5.0.2 and Jackson bind the keys, then Bean Validation checks them. An unknown key is an
error at its path (`accessControl.users.[0].fooBar`). An absent key takes the Java getter's default.
An explicit null (`~`) does what it does in Java: a key whose setter takes a primitive (`int`,
`boolean`, `double`) becomes 0 or false, and any other key takes the getter's default.

Each key is given one of three treatments, under one rule:

- **refused**: Go stops at startup and names the key. This applies when ignoring the key would
  change what Reaper does or exposes, or would lose data or access.
- **warned**: Go reads the key, checks its shape as Java does, ignores it, and logs a warning that
  names its path. This applies when ignoring the key is harmless. A warning never contains the
  value.
- **supported**: Go uses the key as Java does.

A warning is given only for a key that is present and not null. The `REAPER_*` column lists the
Docker image's variable that sets the key, or "—" if there is none.

Source: master `86623305`, `ReaperApplicationConfiguration` and Dropwizard 5.0.2. The Java
behavior behind each row is captured in `go/internal/config/testdata/yaml/`.

## Commands and file mode

| Command | Configuration |
|---|---|
| `reaper server <file>` | the file (Java: `ReaperApplication server <file>`) |
| `reaper schema-migration <file>` | the file; migrates `reaper.db` in `persistenceStoragePath` and exits 0 |
| `reaper`, `reaper cassandra-reaper`, `reaper schema-migration` | Docker mode: the image's template rendered from the `REAPER_*` variables |
| `reaper register-clusters <host:port,...> <reaperHost> [reaperPort]` | none: the image's helper, a client of a running Reaper |
| `reaper version`, `reaper --version` | none: prints `reaper <version>` (Go only) |

Exit codes: 0 after a clean stop (SIGTERM or SIGINT) or a finished `schema-migration`; 1 when
the configuration is refused, the startup fails (a port in use, a key store that cannot be
read), or the shutdown overruns 30 s; 2 for an unknown command, which prints the usage (the
image's `entrypoint.sh` ran any command; use `docker run --entrypoint` for that).

**The image's template.** Docker mode reads `/etc/cassandra-reaper/cassandra-reaper.yml`, as
Java's image does: Go's image ships Java's template there, and a file mounted in its place is
rendered from the `REAPER_*` variables instead (the image smoke test mounts one). Without a file
there, the built-in copy of Java's template is used. It is a template, not a file for `server`:
its `${…}` are the image's variables.

- **`${…}` is the only way the environment counts.** With a file, `REAPER_*` variables do
  nothing unless the file references them (`password: "${REAPER_AUTH_PASSWORD}"`), and the
  ignored-variable warnings of Docker mode are not given. Substitution is Dropwizard's: it runs
  over the whole text, comments included, so an undefined `${X}` in a comment stops startup, as
  in Java. Java's packaged `cassandra-reaper-memory.yaml`, for example, needs
  `REAPER_READ_USER` and `REAPER_READ_USER_PASSWORD` set (empty is enough) for its commented-out
  read-only user, besides `REAPER_AUTH_USER` and `REAPER_AUTH_PASSWORD`. Go Reaper also needs
  `persistenceStoragePath` and `httpManagement.enabled: true` in it (no JMX).
- **Errors** print as Dropwizard prints them, then exit 1: `<file> has an error:` and
  `  * <error>`, or `<file> has the following errors:` and one line per violation. An unknown key
  is `Unrecognized field at: <path>` (without Jackson's "Did you mean" list); Go's own refusals
  are `<path>: <message>`. A missing file is `File <path> not found`, an unreadable one
  `<path> (<reason>)`, an undefined variable `Cannot resolve variable 'X'
  (enableSubstitutionInVariables=false).`, all without the header. Malformed YAML is reported
  with the YAML parser's own text (Java prints SnakeYAML's). Where a message would quote a value
  that came from the environment, it shows `${NAME}` instead.
- **Relative paths**, the file's own and those inside it (`persistenceStoragePath`,
  `currentLogFilename`), are relative to the working directory, as in Java.
- **Startup** logs `Reading configuration from <file>` (Go only), then the file's warnings, named
  after their YAML paths.
- **The system zone.** Times are UTC everywhere, as Java's `DateTimeZone.setDefault(UTC)` makes
  them, except where logback uses the JVM's default zone: a `%d` without a zone in a
  `logFormat`, archive names, and `timeZone: system`. Go uses the host's zone there (`TZ`, else
  `/etc/localtime`), in both modes; in the image it is UTC unless `TZ` is set.
- `reaper server` without a file and a second file argument exit 1, as Java's do; arguments
  after `cassandra-reaper` are ignored, as the image's `entrypoint.sh` ignores them.

## Java's sample files

Every YAML file in Java Reaper's master (`86623305`), the five packaged samples and the thirteen
acceptance-test configurations, goes through Go's file mode in
`internal/config/java_samples_test.go`, beside Java's own `check` result
(`internal/config/testdata/java-samples`). Go reads each file as Java does: the two Java refuses
(an unknown key), Go refuses with the same message; the sixteen it accepts, Go reads too. Go's
validation refuses most of them as shipped, for the reasons below; `check` does not show the
last one, since Java refuses it only when the storage starts. The two Cassandra files Go
validation accepts (`cassandra-reaper-http-at.yaml`, `cassandra-reaper-https-at.yaml`) are then
refused at startup: Cassandra storage is read and validated, and not wired yet.

- **JMX**: `httpManagement.enabled` is false or absent; Go Reaper needs the Management API.
- **No storage directory**: `persistenceStoragePath` absent or `""` with memory storage, which
  Java's memory storage also refuses at startup.

| File | Java `check` | Go: refused at, in order |
|---|---|---|
| `packaging/cassandra-reaper.yaml` | OK | `httpManagement.enabled` (JMX), `persistenceStoragePath` |
| `packaging/cassandra-reaper-memory.yaml` | OK | `httpManagement.enabled` (JMX), `persistenceStoragePath` |
| `packaging/cassandra-reaper-cassandra.yaml` | Unrecognized field at: `accessControl.jwt.tokenExpirationTime` | the same error |
| `packaging/cassandra-reaper-cassandra-ssl.yaml` | OK | `httpManagement.enabled` (JMX) |
| `packaging/cassandra-reaper-cassandra-sidecar.yaml` | OK | `httpManagement.enabled` (JMX) |
| `test/cassandra-reaper.yaml`, `cassandra-reaper-at.yaml`, `cassandra-reaper-access-control-enabled-at.yaml`, `cassandra-reaper-metrics-test.yaml` | OK | `httpManagement.enabled` (JMX), `persistenceStoragePath` (`""`) |
| `test/cassandra-reaper-cassandra-at.yaml` | OK | `httpManagement.enabled` (JMX) |
| `test/cassandra-reaper-http-at.yaml`, `cassandra-reaper-https-at.yaml` | OK | none (then `storageType` at startup: not wired yet) |
| `test/reaper-cassandra-each1-at.yaml`, `each2-at.yaml` | OK | `httpManagement.enabled` (JMX) |
| `test/reaper-cassandra-sidecar1-at.yaml`, `sidecar2-at.yaml`, `sidecar4-at.yaml` | OK | `httpManagement.enabled` (JMX) |
| `test/reaper-cassandra-sidecar3-at.yaml` | Unrecognized field at: `ccassandra` | the same error |

Go only prints the first refusal; the others show once it is fixed. The packaged files'
`${REAPER_AUTH_USER}`, `${REAPER_AUTH_PASSWORD}`, and, in a comment, `${REAPER_READ_USER}` and
`${REAPER_READ_USER_PASSWORD}` must be set, in Java as in Go. Warnings given on the way:
`activateQueryLogger` (packaged `cassandra-reaper.yaml`, memory storage), `metrics.reporters`,
the JMX keys when `httpManagement.enabled` is true, and, with Cassandra storage,
`cassandra.sessionName` and `cassandra.retryPolicy` (Java replaces both).

## Reaper's keys

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `segmentCountPerNode` | Integer (int setter) | 64 | `REAPER_SEGMENT_COUNT_PER_NODE` | supported | `~` is 0 |
| `segmentCount` | Integer (int setter) | 0 | — | supported | deprecated. As in Java, only the debug line "using given segment count … instead of configured value …" of `POST /repair_run` prints it; segments come from `segmentCountPerNode` |
| `maxPendingCompactions` | Integer (int setter) | 20 | `REAPER_MAX_PENDING_COMPACTIONS` | supported | `~` is 0 |
| `repairParallelism` | enum, `@NotNull` | required | `REAPER_REPAIR_PARALELLISM` | supported | `SEQUENTIAL`, `PARALLEL`, `DATACENTER_AWARE`, read as Dropwizard does: any case, `-` and `.` as `_`, or `dc_parallel` |
| `repairIntensity` | Double, `@NotNull`, `> 0`, `<= 1` | required | `REAPER_REPAIR_INTENSITY` | supported | `~` is 0.0, which fails validation |
| `incrementalRepair` | Boolean, `@NotNull` | required | `REAPER_INCREMENTAL_REPAIR` | supported | `~` is false |
| `subrangeIncrementalRepair` | Boolean | false | `REAPER_SUBRANGE_INCREMENTAL` | supported | |
| `blacklistTwcsTables` | Boolean | false | `REAPER_BLACKLIST_TWCS` | supported | |
| `scheduleDaysBetween` | Integer (int setter) | 7 | `REAPER_SCHEDULE_DAYS_BETWEEN` | supported | `~` is 0 |
| `repairRunThreadCount` | Integer, `@NotNull` | required | `REAPER_REPAIR_RUN_THREADS` | warned | required as in Java; any value other than 15 is warned and ignored. Go runs one goroutine per runner |
| `repairThreadCount` | Integer | 1 | — | supported | the thread count of a repair unit when `POST /repair_run` or `POST /repair_schedule` omits `repairThreadCount`, and of auto-scheduled units. `~` is 1. As in Java, an existing unit for the same keyspace, tables, nodes and datacenters is reused with its own count |
| `maxParallelRepairs` | Integer (int setter) | 2 | `REAPER_MAX_PARALLEL_REPAIRS` | supported | |
| `hangingRepairTimeoutMins` | Integer, `@NotNull` | required | `REAPER_HANGING_REPAIR_TIMEOUT_MINS` | supported | `~` is 0 |
| `storageType` | String, `@NotEmpty` | required | `REAPER_STORAGE_TYPE` | supported | `memory`, `sqlite` and `cassandra`, in any case (Java's `equalsIgnoreCase`). Any other value is refused by Validate. `cassandra` is read and validated, then refused at startup: Cassandra storage is not wired yet |
| `persistenceStoragePath` | String | null | `REAPER_MEMORY_STORAGE_DIRECTORY` | supported | required for SQLite storage |
| `enableCrossOrigin` | String | null | `REAPER_ENABLE_CROSS_ORIGIN` | supported | on only when it is `true` in any case |
| `enableDynamicSeedList` | Boolean | true | `REAPER_ENABLE_DYNAMIC_SEED_LIST` | supported | `~` is false |
| `repairManagerSchedulingIntervalSeconds` | Integer (int setter) | 30 | `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS` | supported | |
| `clusterTimeoutInDays` | Integer (int setter) | 7 | — | supported | how many days an ACTIVE cluster may go without contact before a failed connection marks it UNREACHABLE. **Deviation:** 0 (or `~`) means 7, where Java marks the cluster UNREACHABLE on the first failed contact after the day of the last one |
| `datacenterAvailability` | enum | `ALL` | `REAPER_DATACENTER_AVAILABILITY` | supported | `EACH` and `SIDECAR` need Cassandra storage: with SQLite they are refused with Java's message ("Cassandra backend storage is the only one allowing EACH datacenter availability modes.") |
| `purgeRecordsAfterInDays` | Integer | 30 | `REAPER_PURGE_RECORDS_AFTER_IN_DAYS` | supported | |
| `numberOfRunsToKeepPerUnit` | Integer | 50 | — | supported | read by the purge service |
| `percentRepairedCheckIntervalMinutes` | Integer | 30 | — | supported | read by the percent-repaired check and the scheduler |
| `scheduleRetryOnError` | Boolean | false | `REAPER_SCHEDULE_RETRY_ON_ERROR` | supported | |
| `scheduleRetryDelay` | ISO-8601 duration | `PT1H` | `REAPER_SCHEDULE_RETRY_DELAY` | supported | |
| `autoScheduling` | object | null (off) | — | supported | null or absent turns auto scheduling off |
| `autoScheduling.enabled` | Boolean | null | `REAPER_AUTO_SCHEDULING_ENABLED` | supported | an explicit `~` is refused, because Java fails to start with it |
| `autoScheduling.initialDelayPeriod`, `periodBetweenPolls`, `timeBeforeFirstSchedule` | ISO-8601 duration | null | `REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD`, `…_PERIOD_BETWEEN_POLLS`, `…_TIME_BEFORE_FIRST_SCHEDULE` | supported | refused when null and auto scheduling is on, because Java fails on them |
| `autoScheduling.scheduleSpreadPeriod` | ISO-8601 duration | null (no spread) | `REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD` | supported | |
| `autoScheduling.excludedKeyspaces`, `excludedClusters` | list of strings | `[]` | `REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES`, `…_CLUSTERS` | supported | `~` is `[]` |
| `autoScheduling.adaptive`, `incremental`, `subrangeIncrementalRepair` | Boolean | false | `REAPER_AUTO_SCHEDULING_ADAPTIVE`, `…_INCREMENTAL`, — | supported | `subrangeIncrementalRepair: true` makes auto-scheduled units subrange incremental, and so incremental, even with `incremental: false` |
| `autoScheduling.percentUnrepairedThreshold` | Integer | -1 | `REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD` | supported | |
| `httpManagement` | object | defaults (JMX) | — | supported | `~` keeps the defaults, which Validate refuses (JMX); Java fails to start with it |
| `httpManagement.enabled` | Boolean | false | `REAPER_HTTP_MANAGEMENT_ENABLE` | supported | false means JMX, which Validate refuses |
| `httpManagement.managementApiPort` | Integer | 8080 | `REAPER_HTTP_MANAGEMENT_PORT` | supported | |
| `httpManagement.mgmtApiMetricsPort` | Integer (int setter) | 9000 | `REAPER_MGMT_API_METRICS_PORT` | supported | `~` is 0 |
| `httpManagement.keystore`, `truststore`, `truststoresDir` | String | null | `REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH`, `…_TRUSTSTORE_PATH`, `…_TRUSTSTORES_DIR` | supported | |
| `httpManagement.metricsTLSEnabled` | Boolean | false | `REAPER_MGMT_API_METRICS_TLS` | supported | |
| `accessControl` | object | null (authentication off) | `REAPER_AUTH_ENABLED` | supported | null or absent turns authentication off, as in Java |
| `accessControl.enabled` | Boolean | true | `REAPER_AUTH_ENABLED` | supported | an explicit `~` is refused, because Java fails to start with it |
| `accessControl.sessionTimeout` | ISO-8601 duration | `PT10M` | — | supported | |
| `accessControl.jwt` | object | null | — | supported | holds `secret` |
| `accessControl.jwt.secret` | String | null | `JWT_SECRET` | supported | |
| `accessControl.users` | list of users | `[]` | — | supported | `~` is `[]`. Each user logs in at `POST /login` and gets its roles: `operator` may call every endpoint, `user` only reads (`GET`, `OPTIONS`); a user with both is an operator |
| `accessControl.users[].username`, `password`, `roles` | strings, list | — | `REAPER_AUTH_USER`, `REAPER_READ_USER`, … | supported | users are checked at startup as Java does (name, password and roles required). A null user is refused at startup (Java: a NullPointerException) |
| `jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `cryptograph` | various | — | `REAPER_JMX_*`, `REAPER_USE_ADDRESS_TRANSLATOR` | warned | warned when `httpManagement.enabled` is true. Otherwise Validate refuses JMX |
| `jmxAddressTranslator` | `Optional<AddressTranslator>` | empty | — | refused unless null | any value other than null fails in Java, because the type is abstract. Go refuses it at the same path. Docker mode ignores `JMX_ADDRESS_TRANSLATOR_*` with a warning and never writes the key |
| `enforcedLocalNode`, `enforcedLocalClusterName`, `enforcedLocalDatacenter` | Optional String | empty | — | supported with Cassandra storage, warned with SQLite | sidecar mode's local node, cluster and datacenter. `~` and `''` read as empty (Java holds an empty string for `''`) |
| `cassandra` | `CassandraFactory` | basic | `REAPER_CASS_*` | supported with Cassandra storage, warned with SQLite; some keys refused | with Cassandra storage, read as Java reads it: see [the `cassandra` block](#the-cassandra-block). With SQLite, accepted in any shape and warned about (Java checks its shape) |
| `activateQueryLogger`, `enableConcurrentMigrations` | Boolean (boolean setter) | false, true | — | supported with Cassandra storage, warned with SQLite | `~` is false |
| `httpClientConfiguration` | Dropwizard `HttpClientConfiguration` | defaults | — | warned | Java uses it only for diagnostic events. There is no `httpClient` key: Java refuses it as unknown |

### The `cassandra` block

With `storageType: cassandra` (file mode), the block is read as dropwizard-cassandra 4.0.0 binds
it: `type` must be `basic`, and each polymorphic block needs its own `type`, as in Java. Java
checks no constraint inside the block (Reaper's configuration has no `@Valid` on it), so what it
binds and cannot use fails at startup, where Java retries the storage forever: Go refuses those
values by name ("refused: Java fails to start"). Docker mode reads the block that the image's
scripts write from `REAPER_CASS_*`.
Without a `cassandra` block, Cassandra storage is refused (Java's default has no contact points).

| Key | Default | Treatment | Note |
|---|---|---|---|
| `cassandra.type` | required | supported | only `basic` |
| `cassandra.sessionKeyspaceName` | null | supported | refused when null or `''`: Java fails to start |
| `cassandra.contactPoints` | null | supported | a list of `{host, port}`; `[]` is the driver's default, `127.0.0.1:9042`. Refused when null, or with a null item, host or port, or a port out of 0 to 65535: Java fails to start |
| `cassandra.loadBalancingPolicy` | null (the driver's default policy) | supported, refused for other types | only `type: default`; `basic` and `data-center-inferring` are refused |
| `cassandra.loadBalancingPolicy.localDataCenter` | null | supported | refused when null with contact points: Java's driver fails to start ("the local DC must be explicitly set") |
| `cassandra.loadBalancingPolicy.slowAvoidance`, `dataCenterFailoverAllowLocalConsistencyLevels`, `dcFailoverMaxNodesPerRemoteDc` | the driver's (true, false, 0) | refused when not the default | |
| `cassandra.schemaOptions.agreementTimeoutSeconds`, `agreementIntervalMilliseconds`, `agreementWarnOnFailure` | 10, 200, true | supported | seconds and milliseconds, as Java passes them since 5.2.1 |
| `cassandra.requestOptionsFactory.requestTimeout`, `requestDefaultIdempotence` | null (the driver's) | supported | a Dropwizard duration (`10s`) |
| `cassandra.requestOptionsFactory.requestConsistency`, `requestSerialConsistency`, `requestPageSize` | null | refused when set | |
| `cassandra.authProvider` | null | supported | `type: plain-text`, `username`, `password`. The password is never logged |
| `cassandra.ssl` | null | supported, refused for other types | only `type: jdk`, with the stores that `JAVA_OPTS` names ([below](#cassandra-tls-java_opts)); `default` and `sni` are refused |
| `cassandra.addressTranslator` | null | refused unless null | Java knows only `ec2-multi-region`, which Go does not support. `multiIpPerNode`, which the image writes, does not bind in Java: Go refuses it at the same path |
| `cassandra.sessionName` | null | warned | Java replaces it with a session name of its own |
| `cassandra.retryPolicy` | null | warned | Java replaces it with Reaper's retry policy and logs a warning |
| `cassandra.metricsEnabled`, `sessionMetrics`, `nodeMetrics` | true, null, null | warned | Go reports no driver metrics |
| `cassandra.validationQuery`, `healthCheckTimeout` | `SELECT key FROM system.local;`, `5 seconds` | warned | Go registers no Cassandra health check |
| `cassandra.shutdownGracePeriod` | `10 seconds` | warned | |
| `cassandra.compression` | `lz4` | warned | Go sets no driver compression |
| `cassandra.protocolVersion` | null | refused unless null | Go negotiates the protocol version |
| `cassandra.cassandraOptions` | null | refused when not empty | Java driver options |
| `cassandra.speculativeExecutionPolicy` | null | supported for `none`, refused for `constant` | Go never speculates |
| `cassandra.poolingOptions` | null | refused when a value is set | |
| `cassandra.timestampGenerator` | `atomic` | supported for `atomic`, refused for `server` and `thread` | client-side timestamps |
| `cassandra.reconnectionPolicyFactory` | `exponential`, 1 second to 60 seconds | supported at the default, refused otherwise | |

#### Cassandra TLS (`JAVA_OPTS`)

`cassandra.ssl: {type: jdk}` (Docker mode: `REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED=true`)
stands for the JVM's default SSL context, which operators set through `JAVA_OPTS`. Java master (5.3.0-SNAPSHOT)
fails to start with this type (`Expected class ...JdkSslHandlerFactory ... to be a subtype of
...SslEngineFactory`). Go connects, and reads the JVM's flags from the `JAVA_OPTS` environment
variable, in both modes, once at startup. "Java" below is what the JDK 17 does with them:

| Flag | Go |
|---|---|
| `-Djavax.net.ssl.trustStore` | the certificates that the server's chain must lead to. Not set or empty: the system's CA certificates (Java: the JDK's own `cacerts`) |
| `-Djavax.net.ssl.trustStorePassword` | a JKS store opens without it, unchecked, as in Java; a PKCS12 store needs it |
| `-Djavax.net.ssl.keyStore` | the client certificate, for `require_client_auth`. Not set: none |
| `-Djavax.net.ssl.keyStorePassword` | required with a key store, as in Java |
| `-Djavax.net.ssl.trustStoreType`, `keyStoreType` | `JKS` or `PKCS12`, in any case. Either reads both formats, as in Java; other types are refused |

- `JAVA_OPTS` is split as the Java image's `entrypoint.sh` splits it: on blanks, with quotes kept as
  plain characters. A path or password with a blank cannot be given, in Java either. When a flag is
  repeated, the last one counts.
- The server's certificate chain is always checked. Its host name is not, and no setting turns
  that on.
- A trust store that cannot be read is refused. Java falls back to the JDK's certificates without a
  word. A trust store without certificates is refused too; Java starts and fails every handshake.
- In Docker mode, the ignored-variable warning for `JAVA_OPTS` then names only the flags Go does not
  read (`-Xmx1g`, `-Djavax.net.debug`, ...). Without Cassandra TLS, `JAVA_OPTS` is ignored as a
  whole. Passwords are never logged.

## Dropwizard's `metrics`, `admin` and `health`

| Key | Default | Treatment | Note |
|---|---|---|---|
| `metrics.frequency` | `1 minute` | supported (accepted) | Prometheus is the only metrics output |
| `metrics.reporters` | `[]` | warned when not empty | in both modes, with the `REAPER_METRICS_` reason. Use `/prometheusMetrics` on the admin port |
| `metrics.reportOnStop` | false | supported (accepted) | |
| `admin.healthChecks.servletEnabled` | true | refused when false or null | Go always serves `/healthcheck` on the admin port |
| `admin.healthChecks.minThreads`, `maxThreads`, `workQueueSize` | 1, 4, 1 | warned | Go has no health-check thread pool |
| `admin.tasks.printStackTraceOnError` | false | warned | Go serves no admin tasks |
| `health` | null (off) | refused when present and enabled | Dropwizard would serve `/health-check`, and Go does not |
| `health` with `enabled: false` | — | warned | the block is checked and then ignored |

## `server`

Dropwizard's `DefaultServerFactory` (with `AbstractServerFactory`'s keys), its connectors
(`HttpConnectorFactory`, `HttpsConnectorFactory`), `gzip` (`GzipHandlerFactory`) and `requestLog`
(`RequestLogFactory`), at Dropwizard 5.0.2. Paths below are relative to `server`; a connector key
is under `applicationConnectors.[i]` or `adminConnectors.[i]`. Validation messages are Java's:
a `@ValidationMethod` prints its message alone (`keyStorePath should not be null`), others print
the Bean Validation path (`server.applicationConnectors[0].port must be between 1 and 65535`).
Jetty tuning keys are warned with "Go has no Jetty thread pools"; their constraints are still
checked as in Java.

The connectors, their HTTPS keys, `bindHost` and `shutdownGracePeriod` take effect: Go Reaper
serves every connector of both lists, each with its own TLS settings, and drains requests within
the grace period (CFG-08). Docker mode's single https
connector is the image template's, read the same way (CFG-15): Java's protocols and suites.

### The server

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `server` | `ServerFactory` | `default` | — | supported | `~` fails validation (`server must not be null`) |
| `type` | type id | `default` | — | supported | `simple` is refused: it changes URL paths. An unknown id is `default` (Jackson's `defaultImpl`); `type: ~` is an unknown field, as in Java |
| `applicationConnectors` | list of connectors, `@NotNull` | one `http` connector on 8080 | `REAPER_SERVER_APP_PORT`, `REAPER_SERVER_APP_BIND_HOST` | supported | `[]` is accepted (no application connector), as in Java. A null item is refused (Java fails at startup). Connectors bind in list order, application ones first; if one cannot bind, the others are closed and the startup fails naming the address |
| `adminConnectors` | list of connectors, `@NotNull` | one `http` connector on 8081 | `REAPER_SERVER_ADMIN_PORT`, `REAPER_SERVER_ADMIN_BIND_HOST` | supported | as above. Two connectors on one port are not checked at load time (Java fails at bind time) |
| `shutdownGracePeriod` | Dropwizard Duration | `30 seconds` | — | supported | text only (`30s`); `~` is refused, because Java fails to start with it. It bounds the drain of in-flight requests at shutdown |
| `applicationContextPath`, `adminContextPath` | String, `@NotEmpty` | `/` | — | refused unless `/` | they change URL paths |
| `rootPath` | String | null (Jersey's `/*`) | — | refused unless null or `/*` | it changes URL paths |
| `requestLog` | `RequestLogFactory` | `logback-access` with a console appender | — | supported | see below |
| `gzip` | `GzipHandlerFactory`, `@NotNull` | enabled | — | warned | Go Reaper does not compress responses |
| `allowedMethods` | set of strings, `@NotNull` | GET, POST, PUT, DELETE, HEAD, OPTIONS, PATCH | — | refused unless the default set | serving other methods changes what is exposed |
| `maxThreads` | int, `@Min(4)` | 1024 | — | warned | Jetty tuning; `minThreads <= maxThreads` is checked as Java does |
| `minThreads` | int, `@Min(1)` | 8 | — | warned | Jetty tuning |
| `idleThreadTimeout` | Duration, `@MinDuration(1 s)` | `1 minute` | — | warned | Jetty tuning |
| `adminMaxThreads` | int, `@Min(4)` | 64 | — | warned | Jetty tuning |
| `adminMinThreads` | int, `@Min(1)` | 1 | — | warned | Jetty tuning |
| `enableVirtualThreads`, `enableAdminVirtualThreads` | boolean | false | — | warned | Jetty tuning |
| `enableThreadNameFilter` | boolean | true | — | warned | Jetty tuning |
| `dumpAfterStart`, `dumpBeforeStop` | boolean | false | — | warned | Jetty tuning (dumps Jetty's state) |
| `nofileSoftLimit`, `nofileHardLimit` | Integer, `@Min(1)` | null | — | warned | Go Reaper does not change its open file limits |
| `uid`, `gid`, `user`, `group`, `umask`, `startsAsRoot` | Integer, String, Boolean | null | — | refused when not null | Jetty's `SetUIDListener` would change the process's user, group or umask; Go Reaper does not |
| `registerDefaultExceptionMappers`, `detailedJsonProcessingExceptionMapper` | Boolean | true, false | — | warned | Go Reaper has its own error responses |
| `responseMeteredLevel` | enum, `@NotNull` | `COARSE` | — | warned | request metrics; Prometheus only |
| `metricPrefix` | String | null | — | warned | request metrics |

### Connectors (`type: http` and `type: https`)

`type` is required: a missing, null or unknown type (`HTTP` included) fails at the item, as in
Java. Each type has its own key set; an HTTPS key on an `http` connector is an unknown field.

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `type` | type id | required | `REAPER_SERVER_TLS_ENABLE` | supported | `http` or `https` |
| `port` | int, `@PortRange` | 8080 (also for an admin connector) | `REAPER_SERVER_APP_PORT`, `REAPER_SERVER_ADMIN_PORT` | supported | 0 means any free port; 1–65535 otherwise. `~` and `''` are 0 |
| `bindHost` | String | null (all interfaces) | `REAPER_SERVER_APP_BIND_HOST`, `REAPER_SERVER_ADMIN_BIND_HOST` | supported | an IPv6 address is accepted as written. `''` binds the loopback address, as Jetty does (Java resolves an empty host to localhost) |
| `inheritChannel` | boolean | false | — | refused when true | Go Reaper does not serve an inherited socket |
| `useProxyProtocol` | boolean | false | — | refused when true | Go Reaper does not read the PROXY protocol header |
| `useForwardedHeaders` | boolean | false | — | warned | Go Reaper does not read X-Forwarded headers |
| `headerCacheSize` | DataSize, `@NotNull`, `@MinDataSize(128 B)` | 512 bytes | — | warned | Jetty tuning |
| `outputBufferSize` | DataSize, `@NotNull`, `@MinDataSize(8 KiB)` | 32 KiB | — | warned | Jetty tuning |
| `inputBufferSize` | DataSize, `@NotNull`, `@MinDataSize(1 KiB)` | 8 KiB | — | warned | Jetty tuning |
| `minBufferPoolSize`, `bufferPoolIncrement`, `maxBufferPoolSize` | DataSize, `@NotNull`, `@MinDataSize(1 B)` | 64 B, 1 KiB, 64 KiB | — | warned | Jetty tuning |
| `idleTimeout` | Duration, `@NotNull`, `@MinDuration(1 ms)` | `30 seconds` | — | warned | Jetty tuning |
| `acceptorThreads`, `selectorThreads` | `Optional<Integer>`, `@Min(1)` | empty | — | warned | Jetty tuning |
| `acceptQueueSize` | Integer, `@Min(0)` | null | — | warned | Jetty tuning |
| `reuseAddress` | boolean | true | — | warned | Jetty tuning |
| `maxRequestHeaderSize`, `maxResponseHeaderSize` | DataSize, `@NotNull`, `@MinDataSize(1 KiB)` | 8 KiB | — | warned | Go's HTTP server has no Jetty connector settings |
| `minRequestDataPerSecond`, `minResponseDataPerSecond` | DataSize, `@NotNull` | 0 | — | warned | as above |
| `useServerHeader`, `useDateHeader` | boolean | false, true | — | warned | as above |
| `httpCompliance`, `uriCompliance`, `requestCookieCompliance`, `responseCookieCompliance` | Jetty modes | `RFC7230`, `DEFAULT`, `RFC6265`, `RFC6265` | — | warned | as above. Jetty accepts any text (an unknown mode is a Jetty warning) |

HTTPS keys (`type: https` only):

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `keyStorePath` | String | null | `REAPER_SERVER_TLS_KEYSTORE_PATH` | supported | `keyStorePath should not be null` unless the type is `Windows-*` |
| `keyStorePassword` | String | null | — (the image writes `changeit`) | supported | `keyStorePassword should not be null or empty` unless the type is `Windows-*` |
| `keyStoreType` | String, `@NotEmpty` | `JKS` | — | supported for JKS and PKCS12 in any case | any other type (`JCEKS`, `BKS`, `Windows-MY`, …) is refused by name. `~` fails (Java: HV000090). The file's format is detected: a type that does not match the file is not an error, as on JDK 17, which reads a JKS file as PKCS12 and the reverse. A PKCS12 key store holding several keys is refused (Go reads one key per PKCS12 file; Java serves them) |
| `trustStorePath` | String | null | `REAPER_SERVER_TLS_TRUSTSTORE_PATH` | supported | without it, the key store's certificates are the trusted ones, as in Jetty |
| `trustStorePassword` | String | null | — (`changeit`) | supported | without it, a JKS trust store is read without its integrity check, and a PKCS12 one trusts nothing (keytool encrypts its certificates), as in Java |
| `trustStoreType` | String, `@NotEmpty` | `JKS` | — | supported for JKS and PKCS12 | another type is refused when `trustStorePath` is set (Jetty reads it only then). The format is detected, as for `keyStoreType` |
| `needClientAuth`, `wantClientAuth` | Boolean | null (false) | `REAPER_SERVER_TLS_CLIENT_AUTH` (need) | supported | need: a certificate the trust store vouches for is required. want: one is asked for, and an untrusted one fails the handshake. Both: need |
| `disableSniHostCheck` | boolean | false | `REAPER_SERVER_TLS_DISABLE_SNI` | supported | deviation: Go has no SNI host check, so with `false` it serves a request Jetty would answer 400 (a Host that the served certificate does not name) |
| `certAlias` | String | null | — | supported | as Jetty and the JDK choose the served key: an SNI name that a key's certificate names selects it (when the store names more than one host); otherwise the key with exactly this alias (lower-case, as the JDK reports aliases); without `certAlias`, the first key in `java.util.HashMap` order. An alias naming no key starts, and every handshake fails, as in Java |
| `supportedProtocols`, `excludedProtocols` | list of patterns | null; `[SSL.*, TLSv1, TLSv1\.1]` | — | supported | Jetty patterns (regular expressions on the whole name). Go serves what Java 17 does, TLSv1.2 and TLSv1.3: an entry that reaches neither (`TLSv1`, `TLSv1.1`, `SSLv3`, `tlsv1.2`) is refused by name, and so are lists that leave no protocol |
| `supportedCipherSuites`, `excludedCipherSuites` | list of patterns | null; null (Jetty's exclusions: `*_SHA`, `TLS_RSA_*`, `SSL_*`, `NULL`, `anon`) | — | supported | IANA names (JSSE's `SSL_` aliases too). An entry that matches no suite Go serves is refused by name: `TLS_DHE_*` (Go has none), RC4 and 3DES (Java 17 disables them too), unknown names. TLS 1.3 suites cannot be chosen in Go: listing or excluding only some of the three is warned (Go enables all three); leaving none turns TLS 1.3 off; leaving no TLS 1.2 suite turns TLS 1.2 off |
| `keyManagerPassword` | String | null | — | refused unless equal to `keyStorePassword` | Go opens the key with the store's password |
| `keyStoreProvider`, `trustStoreProvider`, `jceProvider` | String | null | — | warned | Go uses its own crypto, not JCE providers |
| `validateCerts` | boolean | false | — | warned when true | Go does not check its own certificate at startup |
| `validatePeers` | boolean | false | — | refused when true | client-certificate checks Go does not do |
| `crlPath`, `ocspResponderUrl`, `endpointIdentificationAlgorithm` | File, URI, String | null | — | refused when set | as above |
| `enableCRLDP`, `enableOCSP` | Boolean | null | — | refused when true | as above |
| `maxCertPathLength` | Integer | null | — | refused unless null or -1 | as above |
| `allowRenegotiation` | boolean | true | — | warned when true | Go never renegotiates TLS as a server |

### `gzip`

The block is checked as in Java (a null size fails to bind) and warned once at `server.gzip`,
because Go Reaper does not compress responses. `gzip: ~` fails validation.

| Key | Java type | Default | Treatment | Note |
|---|---|---|---|---|
| `enabled` | boolean | true | warned | |
| `minimumEntitySize` | DataSize, `@NotNull` | 256 bytes | warned | |
| `bufferSize` | DataSize, `@NotNull` | 8 KiB | warned | |
| `compressedMimeTypes`, `excludedMimeTypes` | set of strings | Jetty's | warned | |
| `includedMethods`, `excludedPaths`, `includedPaths` | set of strings | Jetty's | warned | |
| `deflateCompressionLevel` | int, `@Min(-1)` `@Max(9)` | -1 | warned | |
| `syncFlush` | boolean | false | warned | |

### `requestLog`

Dropwizard's request log: one line per request answered by any connector, application or admin
(`internal/api/testdata/requestlog` holds Java's lines). Docker mode has none (the image writes
`appenders: []`).

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `requestLog` | `RequestLogFactory` | `logback-access`, one console appender | — | supported | absent, `~` and `{}` log every request to the console, as in Java |
| `type` | type id | `logback-access` | — | supported | `logback-access`, `classic`, `external`; an unknown id is `logback-access`; `type: ~` is an unknown field |
| `appenders` (`logback-access`, `classic`) | list of appenders, `@NotNull` | one console appender | — (the image writes `[]`) | supported | `console` and `file` appenders, as in `logging` (below), with the differences below; `[]` logs nothing; a null item is refused (Java fails to start); `~` fails validation |
| `timeZone` (`classic`) | TimeZone, `@NotNull` | UTC | — | supported | the zone of `classic`'s `%t` (Jackson's `TimeZone`: `system` is GMT, as is an unknown ID) |
| `enabled` (`external`) | boolean | true | — | supported | true: the `classic` line in UTC, at INFO, on the logger `org.eclipse.jetty.server.RequestLog`, through the `logging` block's appenders (so `org.eclipse.jetty: WARN` silences it) |

The lines, field by field as Java prints them:

- `logback-access`: `%h %l %u [%t] "%r" %s %b "%i{Referer}" "%i{User-Agent}" %D`
  (`LogbackAccessRequestLayout`). `%h` is the client address (IPv6 in full, in brackets:
  `[0:0:0:0:0:0:0:1]`); `%l` and `%u` are `-` (Java's logback-access never sees Reaper's
  logged-in user); `%t` is when the request was answered, `dd/MMM/yyyy:HH:mm:ss Z` in the
  appender's `timeZone`, months in English; `%r` is the method, the path and query as sent
  (still escaped; `?` kept for an empty query) and the protocol; `%b` the body bytes (0 for none,
  and for `HEAD` on the application connectors, where Jersey writes none; the admin servlets'
  `HEAD` counts the body they write); a header is its values joined with `,`, `-` for none; `%D`
  the milliseconds taken.
- `classic` and `external`: Jetty's `CustomRequestLog` with
  `%{client}a - %u %t "%m %U %H" %s %O "%{Referer}i" "%{User-Agent}i" %{ms}T`. `%u` is the user
  the request's bearer token authenticated (also when a role then forbids it), `-` for none; `%t`
  is when the request came in, in the request log's `timeZone`; `%U` is the path without the
  query; a header is its first value, nothing for none; inside quotes `"` and `\` are escaped.
  Each appender writes the line as it is: its `logFormat` and `timeZone` do not apply.

What differs for a request log appender:

| Key | Treatment | Note |
|---|---|---|
| `logFormat` | refused when set (`logback-access`); warned (`classic`) | Go writes Dropwizard's line only (spec). `classic`'s layout ignores it, in Java too. `''` is the default |
| `threshold` | warned when set | access events have no level (`NullLevelFilterFactory`): Java ignores it too |
| `timeZone` | supported | `logback-access`'s `%t` zone; a short ID (`PST`) is refused, because Java fails to start with it (`ZoneId.of`). Ignored by `classic` |
| `filterFactories` | supported (`logback-access`); refused unless `[]` (`classic`) | `uri` filters: a request whose path, without the query, is one of `uris` is not written by that appender. `uris: ~` is refused (Java writes no line through the appender, failing on each request); absent is the empty set. Through a `classic` appender, Java writes no line at all |

Go writes each line when the request is answered, as it writes the application log; Java writes
both through async appenders. Logback's own status lines, which Java prints to stdout when its
logback-access finds another logback-core version, are not printed.

## `logging`

Dropwizard's `DefaultLoggingFactory`, its `loggers` (a level string or a `LoggerConfiguration`)
and its appenders (`AbstractAppenderFactory`'s keys, `ConsoleAppenderFactory`,
`FileAppenderFactory`), at Dropwizard 5.0.2 with logback 1.5.34. Paths below are relative to
`logging`. Go routes records as logback does: a logger's level is its own or its nearest
configured ancestor's (`a.b` covers `a.b.c` and `a.b$c`, not `a.bc`), else the root's; a record
goes to its logger's appenders and each ancestor's, stopping after the first logger with
`additive: false`, else ending with the root's; each appender drops records below its
threshold. The root's level does not filter a child logger's records. `ROOT` (any case) under
`loggers` is the root logger: its level wins over `level`, its appenders come before
`appenders`.

Each appender prints its own `logFormat` (see "Log patterns" below); file appenders write and
roll their files as logback does (see "Log files" below). Docker mode
reads the image template's logging block: `REAPER_LOGGING_ROOT_LEVEL`, `REAPER_LOGGING_LOGGERS`,
`REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD` and `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`
apply (CFG-15). A console log format Go refuses is warned and replaced by the image's default
pattern, `%-6level [%d] [%t] %logger{5} - %msg %n`, so a container still starts.

Logger objects are bound by Dropwizard only when it configures logging at startup, with a
mapper of its own: unknown keys are ignored and nothing is validated. What fails there (a value
that does not bind, a logger given as a number or `~`, a null appender, a console `target: ~`, a
`messageRate` of 0) makes Java Reaper fail to start; Go refuses it at its path, after the
file's decode and validation errors.

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `logging` | `LoggingFactory` | `default` | — | supported | `~` is the default factory |
| `type` | type id | `default` | — | supported | `external` is refused: Dropwizard would leave logging to logback's own files. An unknown id is `default`; `type: ~` is an unknown field |
| `level` | String, `@NotNull` | `INFO` | `REAPER_LOGGING_ROOT_LEVEL` | supported | read as logback does: a level name in any case, `off` (YAML false) is OFF, `on` is TRACE, anything else is INFO. `~` fails validation |
| `loggers` | map of logger name to level or object, `@NotNull` | `{}` | `REAPER_LOGGING_LOGGERS` | supported | a level string (or YAML boolean), or an object below. `~` fails to bind |
| `appenders` | list of appenders, `@Valid @NotNull` | one console appender | — | supported | `[]` writes nothing. `~` fails to bind; a null item is refused (Java fails at startup) |

A logger object (`LoggerConfiguration`, bound at startup):

| Key | Java type | Default | Treatment | Note |
|---|---|---|---|---|
| `level` | String | `INFO` | supported | as `level` above; `~` is INFO |
| `additive` | boolean | true | supported | `~` is false (a primitive) |
| `appenders` | list of appenders | `[]` | supported | as `appenders`, without validation |

An appender, `type: console` or `type: file` (required; a missing, null or unknown type, `CONSOLE`
included, fails at the item). `syslog`, `tcp`, `udp` and `tls` are refused: Go Reaper does not
write them.

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `threshold` | String (a level) | TRACE (ALL in Go) | `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD` | supported | read as `level`; `~` is INFO |
| `logFormat` | String | null (`%-5p [%d{ISO8601,%dwTimeZone}] %c: %m%n%dwREx`) | `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` | supported | a logback pattern ("Log patterns" below); `''` is the default pattern. What Go does not print as logback does is refused at this path, absent included (the default with `timeZone: PST` is refused, as Java fails to start with it) |
| `timeZone` | TimeZone | `UTC` | — | supported | `TimeZone.getTimeZone`: a zone ID (case matters), Java's short IDs (`PST`), `GMT+2`, or GMT for anything else; `system` is the machine's zone. `~` fails to bind. Only `%dwTimeZone` in `logFormat` reads it |
| `layout` | layout factory | null | — | supported when null | Reaper's jar registers no layout type: any other value fails to bind |
| `filterFactories` | list of filters | `[]` | — | refused unless `[]` | a filter drops records (Reaper's jar knows only the request log's `uri` filter, supported in `requestLog`). `~` fails to bind |
| `messageRate` | Duration, `@MinDuration(0, exclusive)`, `@MaxDuration(1 minute)` | null | — | refused when set | logback would drop the records over the rate |
| `queueSize` | int, `@Min(1)` | 256 | — | warned | Go writes each record when it is logged, with no async queue; `~` is 0 and fails validation |
| `discardingThreshold` | int | -1 | — | warned | as above |
| `neverBlock` | boolean | false | — | warned | as above |
| `includeCallerData` | boolean | false | — | warned | Go records carry no caller data |
| `target` (`console`) | enum `STDOUT`, `STDERR` (any case) | `STDOUT` | — | supported | `~` fails validation |
| `currentLogFilename` (`file`) | String | null | — | supported | the active file, opened in append mode, its directories created. Null only with `archive: true`: the active file is then the current period's archive name. A file that cannot be opened stops Go at startup (Java starts and loses the appender's lines) |
| `archive` (`file`) | boolean | true | — | supported | false: one file, never rolled |
| `archivedLogFilenamePattern` (`file`) | String | null | — | supported | required when `archive` is true; picks the policy ("Log files" below) |
| `archivedFileCount` (`file`) | int, `@Min(0)` | 5 | — | supported | the number of periods of archives kept (0: all); for a fixed window, its size, 1 to 21 (warned outside) |
| `maxFileSize`, `totalSizeCap` (`file`) | DataSize | null | — | supported | text only (`10MiB`). `maxFileSize` needs `%i` in the pattern, and `%i` needs `maxFileSize`; `totalSizeCap` needs `%d` with `maxFileSize` (Dropwizard's validation methods). `totalSizeCap` is warned, and has no effect, with `archivedFileCount: 0` |
| `bufferSize` (`file`) | DataSize, `@MinDataSize(1 B)` | 8 KiB | — | warned | Go writes each record when it is logged, unbuffered (`immediateFlush: true`). `~` is refused (Java fails at startup) |
| `immediateFlush` (`file`) | boolean | true | — | warned | as above: `false` changes nothing in Go |

### Log files

A file appender follows Dropwizard 5.0.2's `FileAppenderFactory` over logback-core 1.5.34
(captures in `internal/logging/testdata/rolling`, made with `Rolling.java`). The policy:

| Settings | Policy | Rollover | Archive names |
|---|---|---|---|
| `archive: false` | none | never | — |
| `maxFileSize`, no `%d` in the pattern | fixed window | when the file has reached `maxFileSize` | `%i` from 1 to `archivedFileCount` (at most 21); 1 is the newest, the oldest is dropped |
| no `maxFileSize` | time based | on the first write in a new period of the first `%d` without `aux` | the elapsed period's date |
| `maxFileSize` and `%d` | size and time | as both above | the date, and `%i` from 0 within each period |

- **The pattern.** `%d{pattern, zone, aux}`: a `DateTimeFormatter` pattern (default
  `yyyy-MM-dd`), a zone (default the system zone) and `aux` (names only). Its period is the
  shortest unit whose change changes the name (millisecond to month), counted in the `%d`'s
  zone, across DST as logback counts it. `%i` takes a minimum width (`%3i` is `001`; Dropwizard's check still wants the text `%i` in the pattern). A second
  `%d` without `aux` only names; `%i` twice prints the index twice, as in Java. Refused by name:
  any other conversion word (logback writes `%PARSER_ERROR[x]` into the names), a date pattern
  that changes less often than monthly or repeats its names within a year (Java fails to start,
  or the appender never writes), `ISO8601`, and the letters `u`, `x` and `XXXX` in file names.
- **Compression** by suffix: `.gz` or `.zip` (one entry, the archive's name without `.zip`; for
  a fixed window, named with the rollover's date, `yyyy-MM-dd_HHmm`). `.xz` is warned and written
  as `.gz`, as Reaper's jar does (it has no XZ library). Time-based compression runs in the
  background; shutdown waits for it. A failed compression keeps the original file (logback
  deletes it).
- **Restart.** An existing active file belongs to the period it was last modified in, so a
  server restarted the next day rolls it on the first write, under its own day's name. A size
  and time series continues after the period's highest index. Nothing is deleted at startup.
- **Retention**, on each time-based rollover: the archives of the periods older than
  `archivedFileCount` (the first rollover looks 32 periods back, later ones over the periods
  elapsed since), then, with `totalSizeCap`, the oldest archives over the cap; directories made by
  the date that end up empty are removed.
- **Deviations.** A fixed window checks the size on every write (logback at most once a minute,
  so its files can overshoot). Where logback's appender never starts and drops every line
  (unwritable directory, a logger's file appender that fails Dropwizard's validation, which Java
  does not run there, `currentLogFilename` matching the pattern), Go refuses to start, naming the
  appender's path. Rollover, compression and write failures are reported once on the console
  (the handler's stderr), and writing goes on to the active file, as in logback. Two appenders
  of one file share it; they must have the same file settings. Compression and clean-up run one
  after the other (logback runs them at once).

### Log patterns

`logFormat` is logback 1.5.34's pattern language as Dropwizard 5.0.2's `DropwizardLayout` reads
it, and Go prints it byte for byte as Java does (captures in
`internal/logging/testdata/logback`), except for the thread and the exception text below. The
image's default (`%-6level [%d] [%t] %logger{5} - %msg %n`) and Dropwizard's default are covered.

- **`%dwTimeZone`** is replaced by the appender's `timeZone` ID before the pattern is read, as
  Dropwizard does: `%d{ISO8601,%dwTimeZone}` prints in that zone, `[%dwTimeZone]` prints its ID.
  With `timeZone: system` it is the machine's zone inside a `%d` option, and prints `Local`
  elsewhere (Java prints the zone's ID). A short ID (`PST`) prints its target zone's ID
  (`America/Los_Angeles`) outside a `%d` option; inside one, Java fails to start, and Go refuses.
- **`%level`, `%le`, `%p`**: TRACE, DEBUG, INFO, WARN or ERROR.
- **`%d`, `%date`**: options are a `java.time` date pattern (none or `ISO8601` is
  `yyyy-MM-dd HH:mm:ss,SSS`, `STRICT` puts a `T` between date and time), a zone, and a locale. A
  comma ends an option, so quote a pattern holding one (`%d{"HH:mm, dd MMM", UTC}`). The letters
  `y u M d H h m s S a E Z X x` are printed as `DateTimeFormatter` prints them, with `'quoted'`
  text and other punctuation; any other letter, `[ ] { } #`, an unterminated quote or too many
  letters (where Java warns and prints ISO8601 dates) is refused. **Without a zone option, `%d`
  prints in the machine's zone, not the appender's `timeZone`**, as in Java: in Docker, the
  container's zone. The zone is what `ZoneId.of` reads: `Z`, `UTC`, `GMT`, `UT`, an offset (`+2`,
  `+02:00`, `-0530`, `UTC+01:30`) or a zone ID (`Europe/Paris`); anything else is refused, as Java
  fails to start with it (`PST`, `EST`, `europe/paris`). Only English locales print as Go does:
  `en` and `en-US` (and none) are accepted, others refused. Dates are in milliseconds, as logback's
  events are.
- **`%t`, `%thread`**: Go has no threads. It prints the record's `thread` attribute when it has
  one, and `main` otherwise (no code sets `thread` yet).
- **`%logger`, `%lo`, `%c`**: the logger name, `ROOT` for the root. `{0}` keeps the last part,
  `{n}` shortens it as logback's `TargetLengthBasedClassNameAbbreviator` does; a negative `{n}` is
  the whole name, a non-number is refused (logback reports an error).
- **`%msg`, `%m`, `%message`**: the message, then ` key=value` for each attribute as Go's text
  format prints it (`group.key`, values quoted when needed), except the top-level `logger`,
  `thread` and `error`.
- **`%n`**: a newline.
- **Exceptions.** A record's `error` attribute is its exception. `%ex`, `%exception`,
  `%throwable`, `%xEx`, `%xException`, `%xThrowable`, `%rEx` and `%rootException` print its text
  and a newline; Dropwizard's `%dwEx`, `%dwException`, `%dwThrowable`, `%dwREx`,
  `%dwRootException`, `%dwXEx`, `%dwXException` and `%dwXThrowable` print each line of it after
  `! `. Go has an error's text, not a stack trace: Java prints the trace and its causes in the
  same place. Without an `error`, they print nothing. A pattern with none of these words prints
  the error at its end, as logback adds `%ex`; `%nopex` (`%nopexception`) prints nothing and
  stops that.
- **Format modifiers**: `%-5level` (left-justify), `%5level` (minimum width), `%.3level` (at most
  3 characters, keeping the right end), `%.-3level` (keeping the left end), counted in UTF-16
  units as Java counts them. Minimum widths above 4096 are refused.
- **Escapes and syntax**: `\%`, `\(`, `\)`, `\\`, `\t`, `\n`, `\r`, and `\_` (nothing); any
  other escape (`\{` included) is refused, as logback refuses the pattern and prints nothing.
  An unescaped `)` ends the pattern, as in logback: what follows it is not printed. A pattern
  that ends inside a `%` or `{...}` is refused.
- **Refused**: every other conversion word, by name (`%X`, `%mdc`, `%caller`, `%C`, `%M`, `%L`,
  `%F`, `%r`, `%cn`, `%marker`, `%kvp`, `%property`, `%sn`, ...), composites (`%(...)`,
  `%replace(...)`, `%highlight(...)`, the colours, `%prefix(...)`), and words logback does not
  know (Java prints `%PARSER_ERROR[word]`). Where logback reports an error or warning for a
  pattern and goes on, Go refuses it; where it is silent, Go prints what it prints.

## `%t` prints `main`

Go has no threads to name. `%t` and `%thread` print a record's `thread` attribute when it has
one, and `main` otherwise; no Go code sets `thread`, so every line says `main` (decided in
CFG-09 and CFG-12). Java prints the logging thread's name (`main` at startup, `dw-…` for
requests, pool names for the repair runners). Patterns that use `%t` print, and parsers that
expect a thread column still find one. The request log's `classic` and `external` lines have no
`%t` thread; the `external` line goes through `logging` with the thread `main` (CFG-14).

## Known differences from Java

Every difference accepted while porting, one line each, with the ticket that decided it. Each is either refused
by name or documented in the row of its key above.

- **YAML (CFG-01).** An alias to an anchor that does not exist (`*nope`) is refused, where Java
  reads the string `nope`. A null item in a list of strings reads as `""`. ISO and Dropwizard
  durations are capped at about 292 years.
- **Substitution (CFG-02, CFG-16).** A substitution cycle's error omits Java's " of <text>",
  which could hold a secret. Messages show `${NAME}` where a word came from the environment
  (an equal word elsewhere in the message is hidden too). Malformed YAML is reported with Go's
  parser text under Dropwizard's header, without the exception class, the stack trace or the
  "Did you mean" list.
- **Reaper's keys (CFG-05, CFG-06).** With SQLite storage, `cassandra:` is accepted in any shape. A null user is
  refused at startup (Java: a NullPointerException). A metrics reporter's own `frequency`
  minimum is not checked. `clusterTimeoutInDays: 0` (or `~`) means 7 days, where Java uses a
  zero-day timeout (file mode).
- **The `cassandra` block (CAS-03).** Values Java binds and then fails to start with (no
  contact points, a null host or port, a port out of range, no local datacenter with contact
  points, no keyspace, a null or absent block) are refused at load time; Java retries the
  storage forever. `enforcedLocal*: ''` reads as empty, where Java holds an empty string.
- **The server block (CFG-07).** A null connector item and `shutdownGracePeriod: ~` are refused
  at load time, where Java loads them and fails at startup; `keyStoreType: ~` is refused with
  another message; a request-log appender's content is refused before it is checked.
- **TLS (CFG-07, CFG-08).** Go serves TLS 1.2 and 1.3 only and resolves Jetty's protocol and
  suite patterns over the names Go knows: RC4, 3DES, `TLS_DHE_*` and unknown suites are refused
  by name, and excluding only some TLS 1.3 suites is warned (Go enables all three). A PKCS12 key
  store holding several keys is refused (Java serves it). There is no SNI host check:
  `disableSniHostCheck: false` serves a request Jetty answers 400. A PKCS12 trust store without
  a password trusts nothing; IP SNI names with leading zeros, mixed RSA and EC keys, and ties
  in Java's `HashMap` order of aliases approximate the JDK.
- **Log patterns (CFG-12).** Go refuses at startup patterns Java warns about or falls back from;
  `%t` is `main` (above); an exception prints as the error's text, not a stack trace;
  `%dwTimeZone` with `timeZone: system` prints `Local`, and a short zone ID prints its target
  zone's ID.
- **Log files (CFG-13).** `.xz` archives are written as `.gz`, with a warning; a fixed window
  checks the size on every write; where logback silently drops lines (an unwritable directory,
  a logger's file appender that fails validation, `currentLogFilename` matching the pattern),
  Go refuses to start; compression and clean-up run one after the other.
- **Request log (CFG-14).** Refused where Java fails to start or writes nothing: a custom
  logback-access `logFormat`, a short zone ID, a null appender item, a `uri` filter on a
  `classic` appender, `uris: ~`. Warned where Java ignores them: `threshold` and a `classic`
  `logFormat`. Lines are written synchronously; logback's status lines are not printed; the
  `external` line's thread is `main`.
- **API answers (CFG-14).** `/healthcheck`'s timestamps print in UTC with `Z`, where Java
  prints the JVM's zone (`+01:00` in the captures). `GET /x/../ping` gets a 307 redirect to the
  clean path from Go's router, where Jetty answers 404.
- **Docker mode (CFG-15).** `JMX_ADDRESS_TRANSLATOR_*` is ignored with a warning; Java's image
  fails to start whenever the type is set. A `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` Go
  cannot print is warned and replaced by the image's default pattern. A template key Go does not
  use is warned, naming its variable, when the variable is set to a value other than the image's
  default (Go only). `REAPER_STORAGE_TYPE=sqlite` (Go only) keeps
  `REAPER_MEMORY_STORAGE_DIRECTORY`.
- **Commands (CFG-16, CFG-17).** An unknown command exits 2 with the usage (the image's
  `entrypoint.sh` runs it). Go has no `check` command; reading a file touches no other file,
  where Java's `check` configures logging and creates the log files.

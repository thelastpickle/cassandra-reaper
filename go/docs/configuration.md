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

## Reaper's keys

| Key | Java type | Default | `REAPER_*` | Treatment | Note |
|---|---|---|---|---|---|
| `segmentCountPerNode` | Integer (int setter) | 64 | `REAPER_SEGMENT_COUNT_PER_NODE` | supported | `~` is 0 |
| `segmentCount` | Integer (int setter) | 0 | — | supported | deprecated |
| `maxPendingCompactions` | Integer (int setter) | 20 | `REAPER_MAX_PENDING_COMPACTIONS` | supported | `~` is 0 |
| `repairParallelism` | enum, `@NotNull` | required | `REAPER_REPAIR_PARALELLISM` | supported | `SEQUENTIAL`, `PARALLEL`, `DATACENTER_AWARE`, read as Dropwizard does: any case, `-` and `.` as `_`, or `dc_parallel` |
| `repairIntensity` | Double, `@NotNull`, `> 0`, `<= 1` | required | `REAPER_REPAIR_INTENSITY` | supported | `~` is 0.0, which fails validation |
| `incrementalRepair` | Boolean, `@NotNull` | required | `REAPER_INCREMENTAL_REPAIR` | supported | `~` is false |
| `subrangeIncrementalRepair` | Boolean | false | `REAPER_SUBRANGE_INCREMENTAL` | supported | |
| `blacklistTwcsTables` | Boolean | false | `REAPER_BLACKLIST_TWCS` | supported | |
| `scheduleDaysBetween` | Integer (int setter) | 7 | `REAPER_SCHEDULE_DAYS_BETWEEN` | supported | `~` is 0 |
| `repairRunThreadCount` | Integer, `@NotNull` | required | `REAPER_REPAIR_RUN_THREADS` | warned | required as in Java; any value other than 15 is warned and ignored. Go runs one goroutine per runner |
| `repairThreadCount` | Integer | 1 | — | supported | |
| `maxParallelRepairs` | Integer (int setter) | 2 | `REAPER_MAX_PARALLEL_REPAIRS` | supported | |
| `hangingRepairTimeoutMins` | Integer, `@NotNull` | required | `REAPER_HANGING_REPAIR_TIMEOUT_MINS` | supported | `~` is 0 |
| `storageType` | String, `@NotEmpty` | required | `REAPER_STORAGE_TYPE` | supported | only `memory` and `sqlite`. Any other value is refused by Validate |
| `persistenceStoragePath` | String | null | `REAPER_MEMORY_STORAGE_DIRECTORY` | supported | required for SQLite storage |
| `enableCrossOrigin` | String | null | `REAPER_ENABLE_CROSS_ORIGIN` | supported | on only when it is `true` in any case |
| `enableDynamicSeedList` | Boolean | true | `REAPER_ENABLE_DYNAMIC_SEED_LIST` | supported | `~` is false |
| `repairManagerSchedulingIntervalSeconds` | Integer (int setter) | 30 | `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS` | supported | |
| `clusterTimeoutInDays` | Integer (int setter) | 7 | — | supported | |
| `datacenterAvailability` | enum | `ALL` | `REAPER_DATACENTER_AVAILABILITY` | supported | `EACH` and `SIDECAR` are refused by Validate |
| `purgeRecordsAfterInDays` | Integer | 30 | `REAPER_PURGE_RECORDS_AFTER_IN_DAYS` | supported | |
| `numberOfRunsToKeepPerUnit` | Integer | 50 | — | supported | |
| `percentRepairedCheckIntervalMinutes` | Integer | 30 | — | supported | |
| `scheduleRetryOnError` | Boolean | false | `REAPER_SCHEDULE_RETRY_ON_ERROR` | supported | |
| `scheduleRetryDelay` | ISO-8601 duration | `PT1H` | `REAPER_SCHEDULE_RETRY_DELAY` | supported | |
| `autoScheduling` | object | null (off) | — | supported | null or absent turns auto scheduling off |
| `autoScheduling.enabled` | Boolean | null | `REAPER_AUTO_SCHEDULING_ENABLED` | supported | an explicit `~` is refused, because Java fails to start with it |
| `autoScheduling.initialDelayPeriod`, `periodBetweenPolls`, `timeBeforeFirstSchedule` | ISO-8601 duration | null | `REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD`, `…_PERIOD_BETWEEN_POLLS`, `…_TIME_BEFORE_FIRST_SCHEDULE` | supported | refused when null and auto scheduling is on, because Java fails on them |
| `autoScheduling.scheduleSpreadPeriod` | ISO-8601 duration | null (no spread) | `REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD` | supported | |
| `autoScheduling.excludedKeyspaces`, `excludedClusters` | list of strings | `[]` | `REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES`, `…_CLUSTERS` | supported | `~` is `[]` |
| `autoScheduling.adaptive`, `incremental`, `subrangeIncrementalRepair` | Boolean | false | `REAPER_AUTO_SCHEDULING_ADAPTIVE`, `…_INCREMENTAL`, — | supported | |
| `autoScheduling.percentUnrepairedThreshold` | Integer | -1 | `REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD` | supported | |
| `httpManagement.enabled` | Boolean | false | `REAPER_HTTP_MANAGEMENT_ENABLE` | supported | false means JMX, which Validate refuses |
| `httpManagement.managementApiPort` | Integer | 8080 | `REAPER_HTTP_MANAGEMENT_PORT` | supported | |
| `httpManagement.mgmtApiMetricsPort` | Integer (int setter) | 9000 | `REAPER_MGMT_API_METRICS_PORT` | supported | `~` is 0 |
| `httpManagement.keystore`, `truststore`, `truststoresDir` | String | null | `REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH`, `…_TRUSTSTORE_PATH`, `…_TRUSTSTORES_DIR` | supported | |
| `httpManagement.metricsTLSEnabled` | Boolean | false | `REAPER_MGMT_API_METRICS_TLS` | supported | |
| `accessControl` | object | null (authentication off) | `REAPER_AUTH_ENABLED` | supported | null or absent turns authentication off, as in Java |
| `accessControl.enabled` | Boolean | true | `REAPER_AUTH_ENABLED` | supported | an explicit `~` is refused, because Java fails to start with it |
| `accessControl.sessionTimeout` | ISO-8601 duration | `PT10M` | — | supported | |
| `accessControl.jwt.secret` | String | null | `JWT_SECRET` | supported | |
| `accessControl.users[].username`, `password`, `roles` | strings, list | — | `REAPER_AUTH_USER`, `REAPER_READ_USER`, … | supported | users are checked at startup as Java does (name, password and roles required) |
| `jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `cryptograph` | various | — | `REAPER_JMX_*`, `REAPER_USE_ADDRESS_TRANSLATOR` | warned | warned when `httpManagement.enabled` is true. Otherwise Validate refuses JMX |
| `jmxAddressTranslator` | `Optional<AddressTranslator>` | empty | — | — | any value other than null fails in Java, because the type is abstract. Go refuses it at the same path |
| `enforcedLocalNode`, `enforcedLocalClusterName`, `enforcedLocalDatacenter` | Optional String | empty | — | warned | only used in sidecar mode, which is refused |
| `cassandra` | `CassandraFactory` | basic | `REAPER_CASS_*` | warned | warned when storage is SQLite. Accepted in any shape until Cassandra storage is built (Java checks it) |
| `activateQueryLogger`, `enableConcurrentMigrations` | Boolean | false, true | — | warned | warned when storage is SQLite |
| `httpClientConfiguration` | Dropwizard `HttpClientConfiguration` | defaults | — | warned | Java uses it only for diagnostic events. There is no `httpClient` key: Java refuses it as unknown |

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

To come with CFG-07.

## `logging`

To come with CFG-11.

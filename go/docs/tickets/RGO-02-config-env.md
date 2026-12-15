# RGO-02: Configuration from `REAPER_*` environment variables

**Estimate:** 2d · **Depends on:** RGO-01 · **Spec:** Constraints, Architecture → Config

## Why
k8ssandra-operator configures Reaper only through environment variables. The Docker scripts turn
them into `cassandra-reaper.yml` today. The Go binary reads the variables directly, and the
defaults must equal what the Java image ends up with, so the drop-in is exact.

## Scope
Package `internal/config`. `Load(env func(string) (string, bool)) (*Config, []Warning, error)`:
it takes an env lookup function so tests don't touch the real environment.

### Variables to support (name → Java config key → image default)
Read the defaults from `src/server/src/main/docker/Dockerfile` (`ENV` block). If a key has no
image default, read the Java default from `ReaperApplicationConfiguration.java`.

| Env var | Java key | Default |
|---|---|---|
| `REAPER_SEGMENT_COUNT_PER_NODE` | segmentCountPerNode | 64 |
| `REAPER_REPAIR_PARALELLISM` (sic, keep the typo) | repairParallelism | DATACENTER_AWARE |
| `REAPER_REPAIR_INTENSITY` | repairIntensity | 0.9 |
| `REAPER_MAX_PENDING_COMPACTIONS` | maxPendingCompactions | 20 |
| `REAPER_SCHEDULE_DAYS_BETWEEN` | scheduleDaysBetween | 7 |
| `REAPER_REPAIR_RUN_THREADS` | repairRunThreadCount | 15 |
| `REAPER_HANGING_REPAIR_TIMEOUT_MINS` | hangingRepairTimeoutMins | 30 |
| `REAPER_STORAGE_TYPE` | storageType | memory |
| `REAPER_ENABLE_CROSS_ORIGIN` | enableCrossOrigin | true |
| `REAPER_INCREMENTAL_REPAIR` | incrementalRepair | false |
| `REAPER_SUBRANGE_INCREMENTAL` | subrangeIncrementalRepair | false |
| `REAPER_BLACKLIST_TWCS` | blacklistTwcsTables | false |
| `REAPER_ENABLE_DYNAMIC_SEED_LIST` | enableDynamicSeedList | true |
| `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS` | repairManagerSchedulingIntervalSeconds | 30 |
| `REAPER_USE_ADDRESS_TRANSLATOR` | useAddressTranslator | false |
| `REAPER_MAX_PARALLEL_REPAIRS` | maxParallelRepairs | 2 |
| `REAPER_SCHEDULE_RETRY_ON_ERROR` | scheduleRetryOnError | false |
| `REAPER_SCHEDULE_RETRY_DELAY` | scheduleRetryDelay | PT1H |
| `REAPER_PURGE_RECORDS_AFTER_IN_DAYS` | purgeRecordsAfterInDays | 30 |
| `REAPER_DATACENTER_AVAILABILITY` | datacenterAvailability | ALL |
| `REAPER_AUTO_SCHEDULING_ENABLED` | autoScheduling.enabled | false |
| `REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD` | autoScheduling.initialDelayPeriod | PT15S |
| `REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS` | autoScheduling.periodBetweenPolls | PT10M |
| `REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE` | autoScheduling.timeBeforeFirstSchedule | PT5M |
| `REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD` | autoScheduling.scheduleSpreadPeriod | PT6H |
| `REAPER_AUTO_SCHEDULING_ADAPTIVE` | autoScheduling.adaptive | true |
| `REAPER_AUTO_SCHEDULING_INCREMENTAL` | autoScheduling.incremental | false |
| `REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD` | autoScheduling.percentUnrepairedThreshold | 10 |
| `REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES` | autoScheduling.excludedKeyspaces | `[]` |
| `REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS` | autoScheduling.excludedClusters | `[]` |
| `REAPER_LOGGING_ROOT_LEVEL` | logging.level | INFO |
| `REAPER_LOGGING_LOGGERS` | logging.loggers | `{}` (parse; per-logger levels may map to slog attrs or be ignored with a warning) |
| `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` / `_THRESHOLD` | logging appenders | accepted; format is ignored (warning if not default) |
| `REAPER_HTTP_MANAGEMENT_ENABLE` | httpManagement.enabled | **false in the image; the operator sets true** |
| `REAPER_HTTP_MANAGEMENT_PORT` | httpManagement.managementApiPort | 8080 |
| `REAPER_MGMT_API_METRICS_PORT` | httpManagement.mgmtApiMetricsPort | 9000 |
| `REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH` / `_TRUSTSTORE_PATH` / `_TRUSTSTORES_DIR` | httpManagement.keystore/truststore/truststoresDir | "" |
| `REAPER_MGMT_API_METRICS_TLS` | httpManagement.metricsTLSEnabled | false |
| `REAPER_AUTH_ENABLED` | accessControl.enabled | true |
| `REAPER_AUTH_USER` / `REAPER_AUTH_PASSWORD` | users[0], role `operator` | "" |
| `REAPER_READ_USER` / `REAPER_READ_USER_PASSWORD` | extra user, role `user`, only if both are set (see `configure-authentication.sh`) | "" |
| `JWT_SECRET` | accessControl.jwt.secret | `MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm` |
| (none) | accessControl.sessionTimeout | PT10M (hard-coded in the YAML) |
| `REAPER_SERVER_APP_PORT` / `_BIND_HOST` | server app connector | 8080 / 0.0.0.0 |
| `REAPER_SERVER_ADMIN_PORT` / `_BIND_HOST` | server admin connector | 8081 / 0.0.0.0 |
| `REAPER_SERVER_TLS_ENABLE` and `REAPER_SERVER_TLS_*` | https connectors (`configure-server.sh`) | unset; see note |
| `REAPER_MEMORY_STORAGE_DIRECTORY` | persistenceStoragePath | /var/lib/cassandra-reaper/storage |
| `REAPER_METRICS_ENABLED` / `_FREQUENCY` / `_REPORTERS` | Dropwizard reporters | accepted; warn if enabled (reporters dropped) |

Read each `configure-*.sh` script in `src/server/src/main/docker/` and the Java config class for
any variable missing from this table. Every variable those scripts read must be either supported
or listed in RGO-03's ignore list. Add a test that fails when a new `REAPER_*` name appears in
the scripts and is in neither list.

### Parsing rules
- ISO-8601 durations (`PT15S`, `PT10M`, `PT1H`, `P1D`). Write a small parser; do not add a dependency.
- `[]`-style lists (`[ks1, ks2]` or `["ks1","ks2"]`, as YAML would read them) and `{}` maps,
  the way YAML would read the templated value. Test with what the operator actually sets.
- Booleans: as YAML 1.1 reads them (`true/false`, case-insensitive). Integers and floats are strict.
- An invalid value is a startup error that names the variable.
- `REAPER_SERVER_TLS_ENABLE`: if Java supports serving HTTPS on the app port from a keystore and the
  operator can set it, support it with the same keystore loader (RGO-14). Otherwise refuse to
  start. Check k8ssandra-operator's reaper env generation to decide, and record the finding in
  the PR.

### Optional
A YAML config file passed as `--config path`, using the same keys as `cassandra-reaper.yml`, for
non-k8s use. Env vars override the file. Skip it if it pushes the ticket past 2 days, and open a
follow-up.

## Concurrency caps
Keep all of them (see README "Open decisions"): `RepairRunThreads`, `MaxParallelRepairs`,
`RepairManagerSchedulingInterval`.

## Acceptance criteria
- With an empty environment, `Load` returns a config whose values equal the image defaults in the table.
- Table-driven tests cover each variable, including malformed values.
- The test in "Variables to support" guards against unknown `REAPER_*` variables.
- `slog` is configured from the logging variables.

## Out of scope
Refusing or warning about unsupported variables (RGO-03).

## Note from RGO-34

- `config.Config.NumberOfRunsToKeepPerUnit` (50) and `PercentRepairedCheckIntervalMinutes` (30)
  are config fields with Java's defaults and no `REAPER_*` variable: the Java image's
  `cassandra-reaper.yml` sets neither, so Java always uses the defaults.

# RGO-02 Configuration from `REAPER_*` Environment Variables Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `config.Load(env)` turns the `REAPER_*` environment into a typed `*Config` whose
values equal what the Java image ends up with, and a `slog` logger is built from the logging
variables.

**Architecture:**
- The Java image goes env → `cassandra-reaper.yml` (via `configure-*.sh` and Dropwizard's env
  substitution) → Jackson → `ReaperApplicationConfiguration`. Go reads the env directly and
  reproduces the result, including what YAML/Jackson do to each value.
- Three files of parsing helpers (durations, YAML flow collections, scalars) with their own
  tests, then `Load`, then logging. One table, `vars.go`, names every variable Go knows: the
  supported ones and the ignored ones. A guard test scans the Docker scripts against it.

**Tech Stack:** Go 1.26, standard library only (`log/slog`, `strconv`, `strings`, `time`,
`regexp`, `os` in tests). No new dependency; the optional YAML file is skipped (decision 9).

**Spec:** `go/docs/tickets/RGO-02-config-env.md`, `go/docs/tickets/README.md` (porting rules 2,
5, 6) and the RGO-03 ticket (its ignore list).

Java and image sources:
- `src/server/src/main/docker/Dockerfile` (`ENV` block: the image defaults);
- `src/server/src/main/docker/cassandra-reaper.yml` (which variable feeds which key, and the
  `${VAR:-default}` forms for `REAPER_SCHEDULE_RETRY_ON_ERROR`, `REAPER_SCHEDULE_RETRY_DELAY`,
  `JWT_SECRET`);
- `src/server/src/main/docker/configure-{authentication,persistence,metrics,jmx-credentials,server}.sh`;
- `src/server/src/main/java/io/cassandrareaper/ReaperApplicationConfiguration.java` (types,
  `@NotNull`, `@DecimalMin`/`@Max`, getter fallbacks).

Existing Go code: `internal/config/doc.go` only. From `internal/core`:
`RepairParallelism`, `ParseRepairParallelism` (Java `valueOf`, case-sensitive).

## Global Constraints

- **Branch.** `rgo-02-config-env`, already created from `go-rewrite`, with this plan committed.
  Commit per task with messages in the style `go/config: ... (RGO-02)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **No real environment in tests.** `Load` takes `env func(string) (string, bool)`; tests pass a
  map lookup. No test calls `os.Setenv`/`t.Setenv`.
- **Errors name the variable.** Every parse failure is `fmt.Errorf("%s: %w", varName, err)` or
  equivalent, so the message starts with the variable name. `Load` returns the first error in
  the order of `vars.go`.
- **No new variables.** Go reads no `REAPER_*` name that the Java image doesn't. (This is why
  there is no JSON-log switch; see decision 7.)
- **Parity comments.** Each Java-mirroring field in `Config` carries the Java key in a comment
  (`// segmentCountPerNode`).

## Decisions (builder's calls)

1. **Unset vs empty.** Unset → the image default from the table in the ticket. Set to `""` →
   what YAML does with `key: ` (null), then Java's getter fallback:
   - Java has a fallback → use it. These differ from the image default and must be tested:
     `REAPER_AUTO_SCHEDULING_ADAPTIVE=""` → false; `REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD=""`
     → -1; `REAPER_ENABLE_CROSS_ORIGIN=""` → false; `REAPER_AUTO_SCHEDULING_EXCLUDED_*=""` → empty list.
     All other fallbacks equal the image default (ports 8080/9000, 64, 20, 7, 30, 2, ALL,
     PT1H, false/true as in Java's getters).
   - Java has none (`@NotNull`/`@NotEmpty`, or an unboxing NPE later) → startup error naming the
     variable, message `must not be empty`. This applies to: `REAPER_REPAIR_PARALELLISM`,
     `REAPER_REPAIR_INTENSITY`, `REAPER_REPAIR_RUN_THREADS`, `REAPER_HANGING_REPAIR_TIMEOUT_MINS`,
     `REAPER_STORAGE_TYPE`, `REAPER_INCREMENTAL_REPAIR`, the four `REAPER_AUTO_SCHEDULING_*`
     durations, `REAPER_SERVER_APP_PORT`, `REAPER_SERVER_ADMIN_PORT`.
   - Strings (`REAPER_AUTH_USER`, keystore paths, bind hosts, storage dir, …) keep `""`.
   - `${VAR:-default}` in the YAML (`REAPER_SCHEDULE_RETRY_ON_ERROR`, `REAPER_SCHEDULE_RETRY_DELAY`,
     `JWT_SECRET`): Dropwizard's substitutor applies the default only when the variable is
     unset, so `""` follows the null rule (false, PT1H) — except `JWT_SECRET=""`, which sits
     inside quotes in the YAML, so the secret is `""`.
2. **Scalars, as Jackson reads them from YAML.**
   - Booleans: `true`/`false`, case-insensitive (`strings.EqualFold`); anything else is an error.
     Exception: `REAPER_ENABLE_CROSS_ORIGIN` is a `String` in Java and is true iff
     `equalsIgnoreCase("true")`; any other value is false, never an error.
   - Integers: `strconv.Atoi` after `strings.TrimSpace`; no hex, no underscores, no floats.
   - Floats: `strconv.ParseFloat(s, 64)`; `REAPER_REPAIR_INTENSITY` must satisfy
     `0 < v <= 1` (Java `@DecimalMin(value="0", inclusive=false) @Max(1)`).
   - Enums are case-sensitive like Jackson: `REAPER_REPAIR_PARALELLISM` through
     `core.ParseRepairParallelism`; `REAPER_DATACENTER_AVAILABILITY` one of `ALL`, `LOCAL`,
     `EACH`, `SIDECAR` (RGO-03 refuses the last two; `Load` accepts them).
   - `REAPER_STORAGE_TYPE` is kept as the raw string (RGO-03 validates it).
3. **ISO-8601 durations** follow `java.time.Duration.parse`: optional sign, `P`, optional `nD`,
   optional `T` followed by at least one of `nH`, `nM`, `n[.fraction]S` (fraction up to 9
   digits); letters case-insensitive; each number may carry its own sign; at least one
   component; `PT` alone, `P1W`, `P1Y`, `P1M` are errors. Overflow of `time.Duration` is an error.
4. **YAML flow collections** (`[a, b]`, `["a","b"]`, `['a']`, `[]`, `{}`, `{k: v, "k2": v2}`):
   a small parser for one level of flow syntax. Plain scalars are trimmed; single- and
   double-quoted scalars are unquoted (`''` and `\"` escapes). A map value may itself be a
   flow map (Dropwizard's `{level: DEBUG, appenders: [...]}` per-logger form): keep it as its raw
   text. A value that doesn't start with `[` is an error for list variables: Dropwizard's
   mapper doesn't enable `ACCEPT_SINGLE_VALUE_AS_ARRAY`, so Java refuses `ks1` too. Unbalanced brackets or
   quotes are errors. Test with the operator's form: `[ks1, ks2]` (from
   `fmt.Sprintf("[%s]", strings.Join(x, ", "))`) and `[]`.
5. **Server TLS (`REAPER_SERVER_TLS_*`).** Finding: k8ssandra-operator
   (`pkg/reaper/deployment.go`) sets `REAPER_SERVER_TLS_ENABLE=true`,
   `REAPER_SERVER_TLS_KEYSTORE_PATH=/etc/encryption/server/keystore.jks`,
   `REAPER_SERVER_TLS_TRUSTSTORE_PATH=/etc/encryption/server/truststore.jks`,
   `REAPER_SERVER_TLS_CLIENT_AUTH=true` (only with a client cert) and
   `REAPER_SERVER_TLS_DISABLE_SNI=true` when `spec.encryption.serverCertName` is set, and Java
   serves HTTPS on the app port from those keystores (`configure-server.sh`, password
   `changeit`). So Go **supports** it; nothing refuses to start. `Load` fills `ServerTLS`;
   serving it is RGO-35 with RGO-14's loader. Java's script tests `-z`, so **any non-empty
   value enables TLS**, including `false`: Go does the same and adds a `Warning` when the value
   is non-empty and not `true` (case-insensitive). `_CLIENT_AUTH` and `_DISABLE_SNI` are booleans,
   empty or unset → false. The keystore password is the constant `ServerTLSPassword = "changeit"`.
   Task 4 adds this finding as a note to `go/docs/tickets/RGO-35-http-skeleton.md`.
6. **Users.** `REAPER_AUTH_USER`/`REAPER_AUTH_PASSWORD` always produce `Users[0]` with role
   `operator`, even when both are empty (the YAML always writes that entry). The read user is
   appended with role `user` only when both `REAPER_READ_USER` and `REAPER_READ_USER_PASSWORD`
   are non-empty. `SessionTimeout` is the constant 10 minutes.
7. **Logging.**
   - Levels are Logback's, case-insensitive: `OFF`, `ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE`,
     `ALL`. Any other value is a startup error (deviation: Logback would fall back silently;
     a typo that hides logs is worse than a refusal). Mapping to slog: ERROR→Error, WARN→Warn, INFO→Info, DEBUG→Debug, TRACE and
     ALL→`slog.LevelDebug-4`, OFF→`slog.Level(math.MaxInt32)`.
   - The effective level is the higher of `REAPER_LOGGING_ROOT_LEVEL` and
     `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD` (Logback filters at both).
   - `REAPER_LOGGING_LOGGERS` is parsed as a flow map; each entry yields one `Warning`
     (`per-logger level for <name> is ignored`). Go has no logger hierarchy matching Java's
     class names.
   - Handler: `slog.NewTextHandler` on stdout. There is no Java variable that chooses JSON, and
     we add none (Global Constraints), so porting rule 6's JSON option is not reachable yet.
   - `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` is in the ignored list (RGO-03 warns).
8. **Ignored variables live in `vars.go` too**, as data RGO-03 will consume:
   prefixes `REAPER_CASS_`, `REAPER_JMX_`, `REAPER_DB_`, `REAPER_METRICS_`; names
   `REAPER_HEAP_SIZE`, `JAVA_OPTS`, `REAPER_TMP_DIRECTORY`,
   `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`, `REAPER_SKIP_SCHEMA_MIGRATION` (operator sets it;
   Java reads it only for Cassandra storage). Each ignored entry records its image default
   (`""` when the Dockerfile has none) for RGO-03's "warn only if non-default" rule.
9. **The optional `--config` YAML file is skipped.** It needs `gopkg.in/yaml.v3` and is not needed
   for the drop-in. The report lists it as a follow-up.

## Review Focus

1. **The operator's actual environment.** The variables `deployment.go` sets for a local-storage,
   HTTP-management, auto-scheduling, server-TLS Reaper load without error and with the
   operator's values (`REAPER_ENABLE_DYNAMIC_SEED_LIST=false`, `REAPER_STORAGE_TYPE=memory`,
   `REAPER_HTTP_MANAGEMENT_PORT=8080`, excluded lists `[a, b]`, durations from CRD defaults).
   (Task 3: `TestLoad_operatorEnvironment`.)
2. **Empty values** behave per decision 1, both the fallback ones and the error ones.
   (Task 3: `TestLoad_emptyValues`.)
3. **`REAPER_SERVER_TLS_ENABLE=false` enables TLS and warns.** (Task 3: `TestLoad_serverTLS`.)
4. **Whitespace and case.** `" 64 "` is 64; `TRUE` is true; `datacenter_aware` is an error;
   `info` is INFO. (Tasks 1 and 3.)
5. **Durations beyond the examples.** `P1DT2H`, `PT0.5S`, `-PT1H`, `pt15s`, `PT1H-30M`; and
   errors for `PT`, `P1W`, `15s`, `PT9999999999H`. (Task 1.)

## File Structure

```
go/internal/config/
  duration.go        create: ParseISODuration
  duration_test.go   create
  flow.go            create: ParseFlowList, ParseFlowMap
  flow_test.go       create
  scalar.go          create: parseBool, parseInt, parseFloat helpers (unexported)
  scalar_test.go     create
  vars.go            create: the supported table (name, image default) and the ignored table
  config.go          create: Config and nested types, Warning, Load
  config_test.go     create
  guard_test.go      create: scans the Docker files for REAPER_* names
  logging.go         create: ParseLevel, NewLogger
  logging_test.go    create
```

---

### Task 1: Parsing helpers

**Interfaces:**
- Produces:

  ```go
  func ParseISODuration(s string) (time.Duration, error)           // decision 3
  func ParseFlowList(s string) ([]string, error)                   // decision 4; "[]" → []string{} (non-nil)
  func ParseFlowMap(s string) ([]FlowEntry, error)                 // "{}" → empty; order kept
  type FlowEntry struct{ Key, Value string }
  func parseBool(s string) (bool, error)                           // decision 2
  func parseInt(s string) (int, error)
  func parseFloat(s string) (float64, error)
  ```

- [ ] **Step 1: Write the failing tests** (table-driven):
  - `TestParseISODuration`: `PT15S`→15s, `PT10M`, `PT1H`, `P1D`→24h, `P1DT2H`, `PT0.5S`→500ms,
    `PT1.000000001S`, `-PT1H`, `pt15s`, `PT1H-30M`→30m; errors `""`, `PT`, `P`, `P1W`, `P1M`,
    `15s`, `PT1.5H`, `PT9999999999H`.
  - `TestParseFlowList`: `[]`, `[ks1, ks2]`, `["ks1","ks2"]`, `['a b', "c,d"]`→`["a b","c,d"]`,
    `[ ks1 ]`; errors `ks1`, `[ks1`, `["a]`.
  - `TestParseFlowMap`: `{}`, `{io.cassandrareaper: DEBUG}`,
    `{"a.b": INFO, c: {level: DEBUG, appenders: []}}` → value `{level: DEBUG, appenders: []}`;
    errors `{a`, `a: b`, `{a}`.
  - `TestParseScalars`: bools `true`, `TRUE`, `False`; errors `yes`, `1`, `""`; ints `64`,
    `" 64 "`, `-1`; errors `0x10`, `1.5`, `1_000`; floats `0.9`, `1`, `1e-1`; error `abc`.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/config/ -v`. Expected: build failure.
- [ ] **Step 3: Implement** `duration.go`, `flow.go`, `scalar.go`.
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/config: add ISO-8601 duration, YAML flow and scalar parsers (RGO-02)`.

### Task 2: Variable table and the unknown-variable guard

**Interfaces:**
- Produces:

  ```go
  type VarSpec struct {
      Name    string // exact name, or a prefix ending in "_" when Prefix is true
      Prefix  bool
      Default string // image default as the Dockerfile/YAML gives it, unquoted; "" if none
  }
  var SupportedVars []VarSpec // every name Load reads, in Load's order
  var IgnoredVars   []VarSpec // decision 8; consumed by RGO-03
  func IsKnownVar(name string) bool // in SupportedVars, or matched by an IgnoredVars name/prefix
  ```

  `SupportedVars` covers every row of the ticket's table, including `REAPER_SCHEDULE_RETRY_ON_ERROR`
  (default `false`), `REAPER_SCHEDULE_RETRY_DELAY` (`PT1H`), `JWT_SECRET`
  (`MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm`), `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD`
  (`INFO`), and the five `REAPER_SERVER_TLS_*` names (default `""`).

- [ ] **Step 1: Write the failing tests** (`guard_test.go`):
  - `TestKnownVars_dockerScripts`: read `../../../src/server/src/main/docker/Dockerfile`,
    `cassandra-reaper.yml` and every `configure-*.sh` there; collect every match of
    `\b(REAPER_[A-Z0-9_]+|JWT_SECRET)\b`; each must satisfy `IsKnownVar`. The failure message
    lists the unknown names and says "add to SupportedVars (RGO-02) or IgnoredVars (RGO-03)".
    The test fails (not skips) if the directory is missing.
  - `TestKnownVars_imageDefaults`: parse the Dockerfile `ENV` block (`NAME=value` pairs, values
    unquoted) and assert every supported or ignored exact name that appears there has the same
    `Default` in the table. This keeps the table in step with the image.
  - `TestKnownVars_noOverlap`: no name is both supported and matched by an ignored entry.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `vars.go`.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/config: add supported and ignored variable tables with Docker-script guard (RGO-02)`.

### Task 3: `Config` and `Load`

**Interfaces:**
- Consumes: Tasks 1 and 2.
- Produces:

  ```go
  type DatacenterAvailability string // "ALL" | "LOCAL" | "EACH" | "SIDECAR"
  type Config struct {
      SegmentCountPerNode, MaxPendingCompactions, ScheduleDaysBetween int
      RepairParallelism                    core.RepairParallelism
      RepairIntensity                      float64
      RepairRunThreadCount                 int
      HangingRepairTimeoutMins             int
      StorageType                          string
      EnableCrossOrigin                    bool
      IncrementalRepair, SubrangeIncrementalRepair, BlacklistTwcsTables bool
      EnableDynamicSeedList                bool
      RepairManagerSchedulingIntervalSeconds int
      UseAddressTranslator                 bool
      MaxParallelRepairs                   int
      ScheduleRetryOnError                 bool
      ScheduleRetryDelay                   time.Duration
      PurgeRecordsAfterInDays              int
      DatacenterAvailability               DatacenterAvailability
      PersistenceStoragePath               string
      AutoScheduling                       AutoScheduling
      HTTPManagement                       HTTPManagement
      AccessControl                        AccessControl
      Server                               Server
      Logging                              Logging
  }
  type AutoScheduling struct {
      Enabled bool
      InitialDelayPeriod, PeriodBetweenPolls, TimeBeforeFirstSchedule, ScheduleSpreadPeriod time.Duration
      Adaptive, Incremental bool
      PercentUnrepairedThreshold int
      ExcludedKeyspaces, ExcludedClusters []string // never nil
  }
  type HTTPManagement struct {
      Enabled bool; ManagementAPIPort, MgmtAPIMetricsPort int
      Keystore, Truststore, TruststoresDir string; MetricsTLSEnabled bool
  }
  type User struct{ Username, Password string; Roles []string }
  type AccessControl struct {
      Enabled bool; SessionTimeout time.Duration; JWTSecret string; Users []User
  }
  type Connector struct{ Port int; BindHost string }
  type ServerTLS struct {
      Enabled bool; KeystorePath, TruststorePath string; ClientAuth, DisableSNI bool
  }
  const ServerTLSPassword = "changeit"
  type Server struct{ App, Admin Connector; TLS ServerTLS }
  type Logging struct {
      RootLevel, ConsoleThreshold slog.Level
      Loggers []FlowEntry
  }
  type Warning struct{ Var, Message string }
  func Load(env func(string) (string, bool)) (*Config, []Warning, error)
  ```

- [ ] **Step 1: Write the failing tests** (`config_test.go`; helper `envOf(map[string]string)`):
  - `TestLoad_defaults`: empty env → every field equals the ticket's default column (write the
    expected `Config` literal out in full), no warnings.
  - `TestLoad_imageEnvironment`: the Dockerfile `ENV` block as parsed in Task 2 → the same
    `Config` as `TestLoad_defaults`. This proves the image and the Go defaults agree.
  - `TestLoad_eachVariable`: one row per supported variable: a valid non-default value and the
    field it sets; and one row per typed variable with a malformed value, asserting the error
    message starts with the variable name. Include intensity `0`, `1.1`, `0.0001`/valid,
    `REAPER_REPAIR_PARALELLISM=datacenter_aware` (error), `REAPER_DATACENTER_AVAILABILITY=each`
    (error), `REAPER_LOGGING_ROOT_LEVEL=info` (ok).
  - `TestLoad_emptyValues`: decision 1, both lists.
  - `TestLoad_users`: decision 6 (both read vars set; only one set; neither).
  - `TestLoad_serverTLS`: unset → disabled; `true` → enabled, no warning; `false` → enabled plus
    one warning on `REAPER_SERVER_TLS_ENABLE`; client auth and SNI parsing.
  - `TestLoad_loggers`: `REAPER_LOGGING_LOGGERS={io.cassandrareaper: DEBUG, org.eclipse: WARN}`
    → two entries, two warnings naming each logger.
  - `TestLoad_operatorEnvironment`: Review Focus 1.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `config.go`.**
- [ ] **Step 4: Run the tests.** `cd go && go test ./internal/config/ -v`. Expected: PASS.
- [ ] **Step 5: Commit.** `go/config: load Config from REAPER_* variables with image defaults (RGO-02)`.

### Task 4: Logging and wrap-up

**Interfaces:**
- Produces:

  ```go
  func ParseLevel(s string) (slog.Level, error) // decision 7; used by Load (move it here if Task 3 inlined it)
  func (l Logging) EffectiveLevel() slog.Level   // max(RootLevel, ConsoleThreshold)
  func NewLogger(l Logging, w io.Writer) *slog.Logger // text handler at EffectiveLevel
  ```

- [ ] **Step 1: Write the failing tests** (`logging_test.go`):
  - `TestParseLevel`: every Logback name in three casings; `TRACE` and `ALL` below Debug; `OFF`
    above Error; `VERBOSE` is an error.
  - `TestNewLogger`: root DEBUG and threshold INFO → a Debug line is dropped and an Info line is
    written; root WARN, threshold INFO → Info dropped; root OFF → Error dropped. Assert on the
    bytes written to a `bytes.Buffer`.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `logging.go`.**
- [ ] **Step 4: Add the server-TLS finding** (decision 5) as a short "Note from RGO-02" section
  at the end of `go/docs/tickets/RGO-35-http-skeleton.md`: the five variables, the any-non-empty
  rule, `changeit`, and that RGO-14's loader reads the keystores.
- [ ] **Step 5: Run the package tests.** `cd go && go test -race ./internal/config/ -v`. Expected: PASS.
- [ ] **Step 6: Commit.** `go/config: build slog logger from REAPER_LOGGING_* (RGO-02)`.

### Task 5: Final check

- [ ] **Step 1: Map the ticket.** Each acceptance criterion and each row of the ticket's table
  maps to a test. Confirm `go.mod` gained no dependency.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 1, 4, 7 and 9, plus anything
  new), judgment calls, and the follow-up: the optional `--config` YAML file. Do not merge or push.

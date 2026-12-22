# Go Reaper reads cassandra-reaper.yml — Design

Date: 2026-12-22
Status: draft, pending approval

## Intent and why

The Go rewrite is moving toward parity with Java Reaper over time. The next big step is the
Cassandra storage backend, including setups where several Reaper instances run together. That work
is split into three projects, done in this order:

1. **This one: Go reads a hand-written `cassandra-reaper.yml`**, in Java's format, as well as the
   `REAPER_*` variables it reads today.
2. Cassandra storage for a single instance (same `reaper_db` schema as Java, driver
   `github.com/apache/cassandra-gocql-driver/v2`, latest release).
3. Multiple instances (leader election, heartbeats, distributed segment locks, shared node metrics,
   `EACH` / `PER_DC`).

This project comes first because it decides where every setting is defined. Once the YAML file is
the single source, project 2's `cassandra:` block (about 15 settings) is added once and works
from both the file and the `REAPER_*` variables, as it does in Java.

Who it is for: operators running Reaper outside the Docker image (deb/rpm installs, hand-written
configs, config-management tools) who want to switch to the Go binary without rewriting their
configuration.

## Goals

1. `reaper server <file>` and `reaper schema-migration <file>` read a Java `cassandra-reaper.yml`
   and run as Java does with that file.
2. With no file, behavior from `REAPER_*` variables is what the Java image produces from the same
   variables. That is today's Go behavior, except for the logging changes below, which close gaps
   toward Java.
3. Every setting a Java config file commonly uses is honored, not only parsed. This includes
   Dropwizard's `server` and `logging` blocks: several connectors, HTTPS, `bindHost`, log files
   with rotation, per-logger levels and appenders, `logFormat`, and the request log.
4. A setting Go does not support either refuses startup with a clear message naming the setting,
   or is ignored with a warning, following the existing rule (below). It is never silently
   dropped.

## Non-goals

- **Dropwizard metrics reporters** (`metrics.reporters`: graphite, log, console, csv, …). Prometheus
  on the admin port stays the only metrics output (user decision). A non-empty `reporters` list is
  ignored with a startup warning that points to `/prometheusMetrics`, in both modes (user
  decision). This keeps today's Go behavior for `REAPER_METRICS_*`, so no running Docker deployment
  stops starting. `metrics.frequency` and an empty `reporters` list are accepted.
- Features Go does not have: JMX, sidecar mode, snapshots, diagnostic events. Their settings are
  read and checked, then refused or ignored under the rule below. Building those features is
  separate parity work.
- Cassandra storage. `storageType: cassandra` stays refused until project 2.
- Dropwizard's `server.type: simple`, the `check` command, `-Ddw.*` system-property overrides, and
  appender types other than `console` and `file` (syslog, tcp, udp). These are refused when used.

## Anti-goals (a failure even if it works)

- Any change to what a Docker deployment does from its `REAPER_*` variables, other than the
  intended logging changes listed under "Logging".
- Silently ignoring a setting that changes what Reaper does or exposes. Examples: an HTTPS
  connector served as plain HTTP, a log file never written, a user who cannot log in, a bind address
  that is not honored.
- Logging passwords, secrets or substituted values.
- A dependency tree that grows beyond the YAML parser.

## Constraints

- **Java's semantics, not Go's.** Java reads the file with Dropwizard and Jackson, and Go matches
  that:
  - Substitution follows Dropwizard's `EnvironmentVariableSubstitutor`. `ReaperApplication` wraps
    the source in a non-strict substitutor and then a strict one. `${VAR}` and `${VAR:-default}`
    are filled in from the environment. An undefined `${VAR}` with no default is an error that
    names the variable.
  - Jackson's coercions apply. Today's `scalar.go` and `flow.go` rules are the reference: booleans
    in any case, numbers, ISO-8601 and Dropwizard durations, and null meaning the Java getter's
    default.
  - An unknown key is an error, because Dropwizard fails on unrecognized fields. The message gives
    the key's path, for example `logging.appenders[0].foo`.
  - When a block is absent, the Java getter's default or Dropwizard's default applies.
  - **Validation as well as parsing (my call).** Go ports Java's validation constraints:
    - the Bean Validation annotations on `ReaperApplicationConfiguration` (`@NotNull`,
      `@NotEmpty`, `@Min`/`@Max`, `@Valid`), for example `repairRunThreadCount` being required
      even though Go ignores its value;
    - the constraints in the Dropwizard factories Go supports, such as port ranges.

    Go and Java then accept the same files, so rolling back to Java never meets a file that
    worked only on Go.
- The existing `internal/config` test suite must keep passing on the new path. It is the safety
  net for the rewrite.
- One new dependency: `go.yaml.in/yaml/v3`, the maintained successor to `gopkg.in/yaml.v3`. It is
  used only to parse the file into a node tree. Coercion is ours, so Go's YAML-to-struct rules
  never stand in for Jackson's.
- The repo's quality gates apply as they do today: lint with no exemptions, the coverage floor,
  fuzzing, and mutation testing.

## Approaches considered

- **A. The YAML file is the single source, as in Java (chosen).** Port the image's
  `cassandra-reaper.yml` template and the logic of its `configure-*.sh` scripts into Go. With no
  file, Go fills that template from `REAPER_*` (with the Dockerfile's defaults) as the image does,
  then parses it. With a file, Go parses that file. Both go through one path from YAML to `Config`.
  Docker setups get Java's real YAML behavior, and each new setting is added once. The cost is
  rewriting a shipped, mutation-tested loader, which its existing tests guard.
- **B. Two readers filling one `Config`.** Keep `config.Load` and add a YAML reader beside it.
  This is less risky now, but every setting is mapped twice, and the two will drift as projects 2
  and 3 add settings. Rejected.
- **C. Turn the file back into `REAPER_*` variables.** Rejected: most of what the file can say,
  such as users with roles, per-logger appenders and rotation, has no variable.

## Design (decided)

### Commands

| Command | Behavior |
|---|---|
| `reaper server <file>` | runs the server from `<file>` (Java: `ReaperApplication server <file>`) |
| `reaper schema-migration <file>` | migrates storage from `<file>`, exits 0 |
| `reaper`, `reaper cassandra-reaper`, `reaper schema-migration` (no file) | as today: configuration from `REAPER_*` |
| `register-clusters`, `--version` | unchanged |

With a file, `REAPER_*` variables only count where the file references them through `${…}`, as in
Java. Today's warnings about ignored variables apply only when there is no file. With a file,
warnings come from keys instead.

### Pipeline

```
no file:   REAPER_* + Dockerfile defaults ──render image template──┐
                                                                    ├─► substitute ${…} ─► parse YAML ─► coerce to Config ─► Validate ─► guards/warnings
file:      <file> ──────────────────────────────────────────────────┘
```

- **Rendering the template.** Port `src/server/src/main/docker/cassandra-reaper.yml` and the
  branches of `configure-authentication.sh`, `configure-persistence.sh`, `configure-metrics.sh`
  and `configure-server.sh`, including their quote escaping. Leave out `configure-jmx-credentials.sh`,
  whose settings are ignored. Render the `cassandra:` branch too: project 2 needs it, and here it
  only feeds the refusal of Cassandra storage. The defaults are the Dockerfile `ENV` values already
  in `vars.go`. Empty variables render as YAML null, which is how today's "set to empty means
  Java's null" rule falls out naturally.
- **The image's template file (my call, for drop-in parity).** Java's `entrypoint.sh` copies
  `/etc/cassandra-reaper/cassandra-reaper.yml` and appends the script blocks to it, so a user who
  mounts their own file at that path has it honored. Go does the same. The Go image ships the
  template at that path. With no file argument, Go uses that file as the template when it exists,
  and the template built into the binary only when it does not. Either way it then appends the
  script blocks as the scripts do. A mounted file is never silently ignored.
- **Errors.** A `StartupError` names its source: the YAML path when there is a file, and the
  `REAPER_*` variable when there is none. A key's path maps back to its variable through the
  template, so today's env-mode messages keep naming variables.

### What each key does

The classification rule is the existing one. **Refuse** when ignoring the key would change what
Reaper does or exposes, or would lose data or access. **Warn** when ignoring it is harmless.
Otherwise **support** it.

| Keys | Treatment |
|---|---|
| Every Reaper key Go reads today | supported, unchanged |
| `segmentCount` (deprecated), `clusterTimeoutInDays`, `numberOfRunsToKeepPerUnit`, `percentRepairedCheckIntervalMinutes` | supported. Go hard-codes Java's getter defaults today because the image never sets these. They become settable, and every place that uses the hard-coded value reads the config instead |
| `repairThreadCount` | warn, value ignored (user decision): it must not limit anything in Go. New runs and schedules keep Go's current default when the request gives none |
| `repairRunThreadCount` | required, as in Java; value ignored with a warning (the rewrite's concurrency-caps decision) |
| `jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxAddressTranslator`, `jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `cryptograph` | warn when `httpManagement.enabled` is true. Otherwise refused by the existing JMX guard |
| `enforcedLocalNode`, `enforcedLocalClusterName`, `enforcedLocalDatacenter` | warn. They only matter in sidecar mode, which is refused |
| `cassandra`, `activateQueryLogger`, `enableConcurrentMigrations` | warn when storage is memory or SQLite. `storageType: cassandra` is refused (until project 2) |
| `httpClient` | warn. Java uses it only for diagnostic events, which Go dropped |
| `metrics.frequency`, empty `metrics.reporters` | accepted |
| non-empty `metrics.reporters` | warn, in both modes (non-goal; keeps today's Go behavior) |
| `server.type: default`, `applicationConnectors`, `adminConnectors` (lists; `http` and `https`), `port`, `bindHost` | supported. Each connector gets its own listener |
| HTTPS keys: `keyStorePath`, `keyStorePassword`, `keyStoreType` (JKS, PKCS12), `trustStorePath`, `trustStorePassword`, `trustStoreType`, `needClientAuth`, `wantClientAuth`, `disableSniHostCheck`, `supportedProtocols`, `supportedCipherSuites`, `certAlias` | supported. Reuse the existing JKS/PKCS12 readers. A protocol or cipher suite Go cannot offer is refused by name |
| `server.requestLog.appenders` (console, file) | supported, in Dropwizard's default request-log line format. A custom request-log `logFormat` is refused |
| `server.shutdownGracePeriod` | supported |
| `server.rootPath`, `applicationContextPath`, `adminContextPath`, and `server.type: simple` | refused: they change URL paths |
| Jetty tuning keys (`maxThreads`, `minThreads`, `maxQueuedRequests`, `acceptorThreads`, `selectorThreads`, `acceptQueueSize`, `idleThreadTimeout`, buffer sizes, …) | warn: Go has no Jetty thread pools |
| `logging.*` | see Logging |

The table is the decided policy. The builder enumerates Dropwizard's `DefaultServerFactory`,
`HttpConnectorFactory`, `HttpsConnectorFactory`, `DefaultLoggingFactory`,
`ConsoleAppenderFactory`, `FileAppenderFactory` and `RequestLogFactory` fields (at the Dropwizard
version Java pins) and puts each one not listed above under the same rule. The resulting full
table ships as `go/docs/configuration.md`.

### Logging

Today Go logs in slog's text format, ignores `logFormat` and per-logger levels, and has no file
output. With this project Go logs the way Java's logback does:

- **Logger names.** Every Go log call carries a Java-style logger name, which is the Java class
  its code was ported from (for example `io.cassandrareaper.service.RepairRunner`). Levels resolve
  hierarchically by dotted prefix, as in logback, so existing `loggers:` entries such as
  `io.cassandrareaper.service: DEBUG` keep working.
- **`logging.level`** and **`logging.loggers`**: a name maps either to a level, or to an object
  with `level`, `additive` and `appenders`, as in Dropwizard.
- **Appenders**: `console` (`target` stdout/stderr, `threshold`, `logFormat`, `timeZone`) and
  `file` (`currentLogFilename`, `archive`, `archivedLogFilenamePattern` with `%d{…}` and `%i`,
  `archivedFileCount`, `maxFileSize`, `threshold`, `logFormat`, `timeZone`). Rotation is daily or
  by size, as the pattern says. Archives are gzipped when the pattern ends in `.gz`. Writing it by
  hand means no new dependency. Async-queue keys (`queueSize`, `discardingThreshold`,
  `neverBlock`) warn.
- **`logFormat`** uses logback's pattern language. Go supports these conversion words with
  logback's padding and truncation modifiers (`%-6level`, `%.30logger`):
  - `%level` / `%le` / `%p`
  - `%d` / `%date` with a pattern and optional zone (`ISO8601`, `UTC`)
  - `%thread` / `%t`
  - `%logger` / `%c` / `%lo` with logback's `{n}` abbreviation
  - `%msg` / `%m` / `%message`
  - `%n`
  - `%ex` / `%rEx` / `%throwable`

  Any other conversion word refuses startup and names the word.
- **Defaults.** With no `logging` block, Go uses Dropwizard's: level INFO and one console appender
  to stdout in Dropwizard's default format. The builder takes the exact string from the pinned
  Dropwizard version.
- **Visible change in Docker mode.** The image sets
  `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT="%-6level [%d] [%t] %logger{5} - %msg %n"` and
  `REAPER_LOGGING_LOGGERS`. Go ignores both today, with a warning. Afterwards both apply, so Go's
  log lines in the image look like Java's. This is intended: it moves Go toward parity. It goes in
  the release notes, because anyone parsing Go's current slog lines will see a different format.

### Unchanged

`Validate` and its guards (SQLite only for now, Management API required, no `EACH`/`SIDECAR`,
EclipseStore detection, truststores directory) keep their meaning. Their messages name a YAML path
or a variable, as described under Pipeline.

## Verification

- The existing `internal/config` tests run against the new env path and pass unchanged, except
  for tests that pin today's ignore-with-warning of `REAPER_LOGGING_LOGGERS` and the console log
  format. Those are updated to the new behavior.
- **Image equivalence.** For a matrix of `REAPER_*` sets, Go's rendered template equals, as parsed
  YAML, the file the real Java image scripts produce. The matrix covers TLS on and off, read user
  on and off, memory and cassandra storage, metrics on and off, and values with quotes, colons and
  empty strings. The scripts run in CI as they are.
- **Java samples.** Every YAML under `src/packaging/resource/` and `src/server/src/test/resources/`
  (on `master`) loads in Go to an expected outcome: a `Config`, or a refusal naming the key. Each
  expected outcome is written down in the test.
- **Logging.** Golden tests that compare Go's output for each supported pattern with logback's
  output for the same event. Rotation tests with a fake clock.
- **Behavior.** End-to-end coverage for: several connectors listening, HTTPS from file settings,
  `bindHost`, a file appender writing and rotating, a `users:` list logging in with its roles, and
  a per-logger DEBUG level taking effect.
- **Fuzzing** of substitution, template rendering, and YAML-to-`Config`.
- **Mutation testing** on the new and changed `internal/config` code, at the repo's usual bar.

## Left to the builder

- Package layout. For example, a `yamlconf` subpackage under `internal/config`, or files inside
  it.
- How logger names are attached in Go (a `slog` attribute, a handler per name, a small wrapper),
  provided every log site has one and the level lookup is hierarchical.
- What `%thread` prints. Go has no threads, so the builder picks a stable, non-empty value, such
  as the name of the goroutine's role where one exists and `main` otherwise, and documents it.
- How slog key/value attributes appear in `%msg`. Appending ` key=value` after the message text is
  fine, as long as nothing is dropped and secrets are never values.
- The classification of Dropwizard keys this document does not name, under the stated rule.
- How CI runs the Java image scripts for the equivalence test (a `bash` step or a container).
- Order of work, provided the env path switches to the new pipeline only once the existing tests
  pass on it.

# CFG-10 Java logger names, part 2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every log record of the module carries exactly one top-level `logger` attribute holding
the name Java would log the same line under, and CFG-09's guard covers every package.

**Architecture:** CFG-09 named the engine (`internal/service`, `internal/management`,
`internal/storage`) with `logging.For(name)`. What remains takes a `*slog.Logger` from its caller
(`api.Options.Logger`, `auth.New`, `metrics.Handler`, `metrics.NewExporter`, `config.Startup`,
`cmd/reaper`). The rule here: **a logger handed across a package boundary is unnamed** (the root
logger), and the component names each part where it builds it, once, with
`logger.With(logging.LoggerAttr, <name>)`. Naming twice would put two `logger` attributes on a
record, which the app test refuses. A new helper,
`logging.Named(base *slog.Logger, name string) *slog.Logger`, does it: `base.With(LoggerAttr,
name)`, or `For(name)` when `base` is nil, which replaces every `if logger == nil { logger =
slog.Default() }` fallback (the guard refuses `slog.Default()`). Package-level `slog.*` calls
become `logging.For`. The guard walks the whole module.

**Tech Stack:** Go stdlib `log/slog`. Java oracle: the master jar
`cassandra-reaper-5.3.0-SNAPSHOT.jar`, built from master `86623305` in
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/` (Dropwizard 5.0.2,
Jetty 12.1.10), and the master sources (`git show 86623305:<path>`).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Logging, "Logger names"),
ticket `go/docs/tickets/cfg/CFG-10-logger-names-edges.md` (its "Note from CFG-09" is binding),
ledger `go/docs/tickets/cfg/LEDGER.md`, and CFG-09's plan
`go/docs/plans/2026-12-22-cfg-09-logger-names-engine.md` for the conventions.

## Global Constraints

- Shared names (ledger, CFG-09): `logging.LoggerAttr = "logger"`, `logging.ThreadAttr`,
  `logging.For(name string) *slog.Logger`; test-only `loggingtest.Install`, `Capture`,
  `Checker`, `ServerErrorLog`; guard `guardedTrees`, `checkTree`. Do not rename them.
- **No message text, level or attribute changes**, only the added `logger` attribute. Existing
  tests that assert log text must pass unchanged (tests that build a logger may change how they
  build it).
- Name constants are `<javaClass>Logger` string literals next to the code (CFG-09 convention).
- A Java method that logs through another class's `LOG` takes that class's name: check each Java
  class's `LoggerFactory.getLogger(...)` on master, never assume the file's own class
  (`ReaperResource` logs through `SnapshotResource.class`).
- No new module. `make lint test build` green in `go/`. Commit prefix `go/logging:` for the guard,
  `go/api:`, `go/auth:`, `go/metrics:`, `go/config:`, `go/cmd:` per package (any reasonable
  split); each message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-10-logger-names-edges`. Do not merge or push.

## Names (verify each in Task 1; the capture or the master source wins over this table)

| Go site | Logger name |
|---|---|
| `internal/api/cluster.go` | `io.cassandrareaper.resources.ClusterResource` |
| `internal/api/repair_run.go` (including its `slog.Default()` calls) | `io.cassandrareaper.resources.RepairRunResource` |
| `internal/api/repair_schedule.go` | `io.cassandrareaper.resources.RepairScheduleResource` |
| `internal/api/ping.go` | `io.cassandrareaper.resources.PingResource` |
| `internal/api/reaper.go` | the class `ReaperResource`'s `LOG` names (`SnapshotResource` on master) |
| `internal/api/errors.go` `writeInternalError`, `recoverMiddleware` ("Error handling a request: …") | `io.dropwizard.jersey.errors.LoggingExceptionMapper` |
| `internal/api/middleware.go` `loggingMiddleware` ("HTTP request", Go only) | `http.request` (Dropwizard's request-log logger, so `loggers: {http.request: OFF}` silences it as in Java) |
| `internal/api/server.go` "Started application/admin connector" | the logger Java's capture shows for Jetty's "Started …Connector@…" line (expected `org.eclipse.jetty.server.AbstractConnector`) |
| `internal/api/server.go` "HTTP server stopped", and `http.Server.ErrorLog` of the app and admin servers | `org.eclipse.jetty.server.Server` |
| `internal/auth/auth.go` "ACCESS CONTROL: …" lines | `io.cassandrareaper.ReaperApplication` (Java logs them in `ReaperApplication`) |
| `internal/auth/auth.go` "JWT token expiration time set to: …" | `io.cassandrareaper.auth.AuthLoginResource` |
| `internal/auth/jwt.go` | `io.cassandrareaper.auth.JwtAuthenticator` |
| `internal/auth/login.go` | `io.cassandrareaper.auth.AuthLoginResource` |
| `internal/auth/webui_filter.go` | `io.cassandrareaper.auth.WebuiAuthenticationFilter` |
| `internal/metrics/exporter.go` (Go only) | `io.prometheus.client.dropwizard.DropwizardExports` |
| `internal/metrics/dropwizard.go` (Go only) | `com.codahale.metrics.MetricRegistry` |
| `internal/metrics/handler.go` `ErrorLog` | `org.eclipse.jetty.server.Server` |
| `internal/config/startup.go` warnings (Go only) | `io.cassandrareaper.ReaperApplication` |
| `cmd/reaper/main.go`, `app.go` (version line, startup, purge, shutdown) | `io.cassandrareaper.ReaperApplication`, except a line Java logs elsewhere (check "Schema migration" against `InitializeStorage` and `ReaperApplication`) |
| `cmd/reaper/register.go` | `io.cassandrareaper.ReaperApplication` if it logs at all |
| `internal/management/mgmtapi/client.go` `log.Printf` debug dumps | if the file is generated (`ast.IsGenerated`), nothing; otherwise `logging.For("com.datastax.mgmtapi.client.ApiClient")`'s `Debug` with the same text |

## Review Focus

1. **A record with two `logger` attributes**, from naming a logger that was already named
   (for example `api.New` naming `opts.Logger` that `cmd/reaper` already named). Java has one
   logger per line; CFG-11's routing reads the attribute. Pinned by the app test (Task 4) and
   by `TestNoDoubleName` in each package that names (Task 3).
2. **Records logged before `slog.SetDefault`** (`config.Startup`'s warnings) and **after the
   servers stop** (shutdown lines, the `ErrorLog` of a connection closed late). The app test
   captures from the first byte to the last, including a startup with a warning
   (`REAPER_REPAIR_RUN_THREADS=7`). Task 4.
3. **`http.Server` error-log lines** ("http: TLS handshake error", "http: Accept error") have no
   name today. The app test makes one: a plain-TCP garbage write to an HTTPS app connector.
   Task 4.
4. **A component built with a nil logger** (`auth.New(…, nil)`, `metrics.Handler(r, nil)`,
   `api.Options{Logger: nil}`) must still name its records: nil means `slog.Default()` resolved
   at build time, then named. Task 3 unit tests.
5. **Stdlib `log.Print*`** anywhere outside tests, generated code and `testdata`: the guard now
   refuses it (CFG-09 note). Task 2.

---

### Task 1: Capture Java's logger names

**Files:**
- Create: `go/internal/logging/testdata/java-names/` holding `reaper.yml` (the config used) and
  `startup.log` (the captured lines), plus a `README.md` saying how they were made and from which
  master commit.

- [ ] **Step 1:** Write a config in the scratchpad from master's
  `src/server/src/main/resources/cassandra-reaper-memory.yaml` (or the closest memory-storage
  sample), with `logging.level: DEBUG`, one console appender whose `logFormat` is
  `"%-5level %logger %msg%n"`, `server.applicationConnectors: [{type: http, port: 18080}]`,
  `adminConnectors: [{type: http, port: 18081}]`, access control on with one user.
- [ ] **Step 2:** Start the jar (`java -jar <jar> server <config>`), wait for "Reaper is ready",
  then `curl` `GET /ping`, `POST /login` with a bad and a good password, `GET /cluster` with and
  without the token, `GET /webui/` without a token, an unknown `GET /repair_run/<uuid>`, then
  stop it (`pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`). Keep the log.
- [ ] **Step 3:** Fill in or correct the names table above from the capture for every line Go
  also logs (connectors, startup, auth, resources). Where Java logs no such line, the table's
  choice stands. Record every correction in the commit message.
- [ ] **Step 4: Commit** (`go/logging: Java logger-name captures (CFG-10)`).

### Task 2: The guard covers the module

**Files:**
- Modify: `go/internal/logging/guard_test.go`, add cases under
  `go/internal/logging/testdata/guard/`.

**Interfaces:**
- Produces: `guardedTrees = []string{"."}` (the module root), with `checkTree` skipping every
  `testdata` directory, `mgmtapi/gen`, `_test.go` and generated files; and a new finding
  `"<file>:<line>: log.<Func> logs without a logger name; use logging.For"` for `Print`,
  `Printf`, `Println`, `Fatal*`, `Panic*` of the stdlib `log` package (renamed imports followed).
  One allowed root: `config.NewLogger`'s `slog.New` (the root logger, built before any name).
  Allow it by an exact `file:func` entry in an `allowedRoots` list in the guard, not by a comment
  in production code.

- [ ] **Step 1:** Add `testdata/guard/stdlog.go` (one `log.Printf`, one renamed `stdlog.Println`)
  and extend `TestGuard_findsViolations`' `want` with their two findings; add a `testdata`
  subdirectory case proving `checkTree` from the module root skips `testdata`.
- [ ] **Step 2:** Run `go test ./internal/logging -run Guard`: `findsViolations` FAILS.
- [ ] **Step 3:** Implement; widen `guardedTrees`. `TestGuard_loggerNames` now FAILS, listing
  every unnamed site: keep that list in the commit message of Task 3.
- [ ] **Step 4:** Commit nothing yet if `loggerNames` fails: Task 3 fixes the sites; commit both
  tasks together, or commit the guard with `t.Skip` removed in Task 3's last commit. Never commit
  a red test.

### Task 3: Name every site

**Files:**
- Modify the sites of the names table: `internal/api/*.go`, `internal/auth/*.go`,
  `internal/metrics/*.go`, `internal/config/startup.go`, `cmd/reaper/*.go`, and
  `internal/management/mgmtapi/client.go` if needed.
- Add `func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }` to `internal/api`,
  `internal/auth`, `internal/metrics`, `internal/config` (and `cmd/reaper` only if its existing
  `TestMain` can wrap it: it already sets `time.Local`, so combine them). Tests that call
  `slog.SetDefault` move to `loggingtest.Capture(t, handler)`.

**Interfaces:**
- Consumes: `logging.For`, `logging.LoggerAttr`, `loggingtest.*` (CFG-09).
- Produces: `func Named(base *slog.Logger, name string) *slog.Logger` in
  `internal/logging/logging.go`, with `TestNamed` (nil base gives the default logger named;
  a base gives one attribute). Added to the ledger's shared names in Task 5.
- Produces: unchanged exported signatures. Doc comments of `api.Options.Logger`, `auth.New`,
  `auth.NewJwtAuthenticator`, `metrics.Handler`, `metrics.NewExporter` say the logger must be
  unnamed (the root logger) and that the component names its records. `cmd/reaper` passes its
  root logger, and names its own lines with
  `logger.With(logging.LoggerAttr, reaperApplicationLogger)`.

- [ ] **Step 1: Failing tests**, per package, with `loggingtest.Capture` or a recording handler:
  - `internal/api`: `TestLoggerNames_resources`: one request to each resource family and one
    panic through `recoverMiddleware` give records whose `logger` is the table's name;
    `TestLoggerNames_nilLogger`: `New(Options{Logger: nil})` still names them.
  - `internal/auth`: `TestLoggerNames`: `New` logs its "ACCESS CONTROL" lines under
    `ReaperApplication` and the expiration line under `AuthLoginResource`; a failed login, a bad
    JWT and a UI redirect use their classes; nil logger too.
  - `internal/metrics`: an exporter clash and a duplicate registration use their names.
  - every package: `TestNoDoubleName`-style assertion in the same tests: each record has exactly
    one `logger` attribute.
- [ ] **Step 2:** Run them: FAIL.
- [ ] **Step 3:** Name the sites with `logging.Named`. `ErrorLog`s use
  `slog.NewLogLogger(logging.Named(logger, jettyServerLogger).Handler(), slog.LevelWarn)`
  (keep today's level).
- [ ] **Step 4:** `go test ./internal/... ./cmd/...` and `go test ./internal/logging -run Guard`: PASS.
- [ ] **Step 5: Commit** per package or in one commit with Task 2.

### Task 4: The app test

**Files:**
- Modify: `go/cmd/reaper/app_test.go`.

- [ ] **Step 1:** `TestServer_everyRecordNamed`: start the server as `startServer` does, with
  `REAPER_REPAIR_RUN_THREADS=7` (a startup warning) and `REAPER_LOGGING_ROOT_LEVEL=DEBUG`, with
  server TLS on using the test keystores other `cmd/reaper` or `internal/api` tests use, so a
  plain-text write to the app port logs an `http.Server` error. Make requests as
  `TestServer_startServeAndStop` does (ping, healthcheck, metrics, POST cluster, a bad login, a
  404), write garbage to the TLS port, stop the server, then wait for its goroutines. Every line
  of the captured output (the text handler's) must hold exactly one ` logger=` attribute with a
  non-empty value; print the offending lines otherwise. If TLS setup is not practical in this
  package, split the TLS error-log case into `internal/api` and say so in the commit message.
- [ ] **Step 2:** Run it: PASS (Task 3 already named everything; if it fails, fix the site).
- [ ] **Step 3:** `go test -race -count=3 ./cmd/reaper/ -run TestServer_everyRecordNamed`.
- [ ] **Step 4: Commit** (`go/cmd: every record from startup to shutdown is named (CFG-10)`).

### Task 5: Docs, notes, self-review

- [ ] **Step 1:** `go/internal/logging/doc.go`: the "unnamed across packages, named once inside"
  rule, and the Go-only names chosen above (`http.request`, Jetty's `Server`, ...).
- [ ] **Step 2:** Ledger: add `logging.Named` to the `internal/logging` row of "Shared names"
  (defined in 10, used by 11, 14, 15). Forward notes ("Note from CFG-10" sections) in CFG-11 (the attribute is unique
  per record, the request debug line is `http.request`, `config.NewLogger` is the guard's only
  allowed root and CFG-11 replaces it: update `allowedRoots`) and CFG-14 (`http.request` is
  already used by the Go-only debug line: CFG-14 decides whether the request log keeps it).
- [ ] **Step 3:** `cd go && make lint test build`: green.
- [ ] **Step 4:** Self-review against the ticket's acceptance criteria and the Review Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-10 notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java (expected: none), each name the
capture changed, judgment calls, and notes for later tickets.

# CFG-16 File mode Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `reaper server <file>` runs the server from a Java `cassandra-reaper.yml`, and
`reaper schema-migration <file>` migrates from it and exits 0, as Java's
`ReaperApplication server|schema-migration <file>` do. Docker mode (no file) is unchanged.

**Architecture:** `config.Startup` takes a `StartupOptions` (file path, system zone). With a file
it reads the bytes, then runs the chain `FromImage` runs from `Substitute` on
(`DecodeSource` → `Substitute(environ)` → `yamldoc.Parse` → `FromYAML` → `validateFile`), with
errors wrapped in Dropwizard's `<file> has an error:` form and no `IgnoredVarWarnings`.
`cmd/reaper` parses `server <file>` / `schema-migration <file>`, threads the file to `startup`,
and hands the host's zone (read before `time.Local` is forced to UTC) to logging, which uses it
as the JVM's default zone for `%d` and archive names.

**Tech Stack:** Go stdlib. Java oracle: the master jar
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`), JDK 17: `java -jar <jar> server <file>` / `schema-migration <file>` /
`check <file>`, memory storage, ports 18080/18081, config in the scratchpad; stop it with
`pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar"`. Java sources in the same worktree.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("Commands", "Pipeline",
"Unchanged"); ticket `go/docs/tickets/cfg/CFG-16-file-mode.md` (its notes from CFG-02, 05, 06,
13, 14 and 15 are binding); ledger `go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- **Docker mode does not change**, except the system-zone decision below (unchanged when `TZ` is
  unset and `/etc/localtime` is absent or UTC, as in the image). Every existing `cmd/reaper` and
  `internal/config` test passes unchanged apart from call-site signature updates.
- **A test that disagrees with a Java capture is a finding.** Never change an expected value to
  match Go. Ticket or plan text a capture contradicts: follow the capture, report it.
- With a file, `REAPER_*` variables count only through `${…}`; `IgnoredVarWarnings` does not run;
  warnings and errors name YAML paths (Jackson form, `server.applicationConnectors.[0].port`).
- Never log or print a substituted value or a password (spec anti-goal). Error texts carry paths
  and variable names only.
- No new dependency. `make lint test build` green in `go/`; format with
  `GOTOOLCHAIN=go1.26.12 go fmt ./...`; `git status --ignored` before each commit. Mutation at the Makefile's floors
  (`make mutation PKG=<dir> DIFF=go-config-file`) on `internal/config` and `internal/logging`; coverage floor holds.
- Commit prefix `go/config:`, `go/logging:`, `go/cmd:` or `go/docs:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Branch `cfg-16-file-mode`. Do not merge or push.
- Reuse test helpers (`grep -h '^func \|^type \|^var ' <pkg>/*_test.go`): in `cmd/reaper`,
  `syncBuffer`, `fakeCluster`, `started`, `startServer`, `startServerWith`, `do`, `client`,
  `validEnviron`, `waitGoroutines`. Never redeclare one.

## Decisions settled here (orchestrator)

1. **Commands.**
   - `reaper server <file>` and `reaper schema-migration <file>`: file mode.
   - `reaper`, `reaper cassandra-reaper`, `reaper schema-migration`: Docker mode, as today.
   - `reaper server` without a file: usage error, exit 2 (`reaper: server needs a configuration
     file`, then the usage). Java's Dropwizard would run on built-in defaults, which Reaper
     refuses anyway; Go has no such default config.
   - Any extra argument (`server a b`, `cassandra-reaper x`, `schema-migration a b`): usage
     error, exit 2, naming the first extra argument.
   - Missing or unreadable file: exit 1, the message names the path (Java's text from Task 1).
2. **Error form.** File-mode errors print as Dropwizard prints a `ConfigurationException`, as
   Task 1 captures it: `<file> has an error:` + `\n  * <one error>`, or
   `<file> has the following errors:` + `ValidationError`'s lines when it has several violations.
   A `*SubstitutionError` and a missing file print as Java prints them (Task 1). Go's refusals
   (`*StartupError`) print as one error under the header, `<yaml path>: <message>`. Jackson's
   "Did you mean" lists are not reproduced (CFG-05 note: unstable).
3. **`Validate` in file mode** (`validateFile`): the same checks in the same order, with YAML
   paths and messages in file terms, no `REAPER_*` name in them:
   | Check | Path | Message (file mode) |
   |---|---|---|
   | storage not memory/sqlite | `storageType` | `storage type %q is not supported: Go Reaper supports only local SQLite storage. Set storageType: memory and persistenceStoragePath to a persistent directory.` |
   | HTTP management off | `httpManagement.enabled` | `JMX is not supported by Go Reaper. Enable the Management API with httpManagement.enabled: true.` |
   | EACH / SIDECAR | `datacenterAvailability` | today's text |
   | no directory | `persistenceStoragePath` | `no storage directory is configured; Java refuses this too ("persistenceStoragePath is required for memory storage type"). Set persistenceStoragePath to a persistent directory.` |
   | EclipseStore only | `persistenceStoragePath` | today's text |
   | truststores dir missing | `httpManagement.truststoresDir` | today's text |
   Docker-mode `Validate` keeps its texts byte for byte. One table-driven `validate(cfg, names)`
   serves both; `Validate` keeps its signature.
4. **System zone (CFG-13 and CFG-15 open question), both modes.** Java's JVM default zone (the
   host's, from `TZ` or `/etc/localtime`) is what logback's `%d` without a zone and archive names
   use; `DateTimeZone.setDefault(UTC)` changes Joda only. Go matches: `cmd/reaper`'s `startup`
   reads `time.Local` *before* forcing UTC and passes it as `StartupOptions.SystemZone`; logging
   uses it wherever it used `time.Local` as the system zone. Everything else stays UTC. In the
   image (`TZ` unset) it is UTC, so Docker output is unchanged; a container with `TZ` set now
   prints its zone, as Java's does. Recorded in the ledger for the user to confirm.
5. **Substitution lookup** is `environ` (the `run` argument), not `os.LookupEnv`, so tests stay
   hermetic; `main` passes `os.Environ()`.
6. **"Reading configuration from <path>"** is logged at INFO on `io.cassandrareaper.ReaperApplication`
   right after the logger is built, before warnings, file mode only. Go only (no Java line).
7. **Ticket correction:** the acceptance file needs `httpManagement.enabled: true` as well as
   `persistenceStoragePath` (Go refuses JMX, CFG-05/RGO-03), its log directory pointed at a
   writable one (CFG-13 note), its ports at 0, and `REAPER_AUTH_USER`/`REAPER_AUTH_PASSWORD` in the
   environment (its `${…}` have no default). Report this as a capture-free ticket correction.

## Review Focus

1. A relative file path, and a relative `persistenceStoragePath`/`currentLogFilename` inside it:
   relative to the working directory, as in Java (not to the file). Test in Task 3.
2. A file whose `${VAR}` is undefined: exit 1, the message names `VAR` and never a value; a
   defined `${REAPER_AUTH_PASSWORD}` value never appears in stdout/stderr. Test in Tasks 3 and 4.
3. A directory, an empty file, and a file with a UTF-8 BOM given as `<file>`: a directory and an
   unreadable file exit 1 naming the path; an empty file goes through `FromYAML` as Java's empty
   document does (Task 1 captures `check` on it); a BOM decodes as `DecodeSource` keeps it.
   Tests in Task 3.
4. `REAPER_*` variables set alongside a file (e.g. `REAPER_STORAGE_TYPE=cassandra`,
   `REAPER_JMX_AUTH_PASSWORD=x`): no effect and no ignored-variable warning. Test in Task 3.
5. A file mode start where `server.requestLog` is absent: one access line per request on stdout
   (CFG-14 note); `appenders: []` writes none. Test in Task 4.

---

### Task 1: Java captures of the file-mode CLI

**Files:**
- Create: `go/cmd/reaper/testdata/javacli/` — `capture.sh`, per case `<case>.yml`, `<case>.out`
  (stdout+stderr), `<case>.exit`; `README.md` naming master `86623305`, JDK 17, macOS.

- [ ] **Step 1: Write `capture.sh`** running the master jar for each case with
  `server`, `schema-migration` and `check` as relevant, timing out servers once ready (look for
  `Started` / the Jetty start line) and killing them. Replace the scratch path in output with
  `<dir>`. Cases (each a minimal valid memory-storage file plus one change):
  `missing-file` (path that does not exist), `directory`, `empty-file`, `unknown-key`
  (`foo: 1`), `bad-yaml` (`a: [`), `one-violation` (`repairRunThreadCount` removed),
  `two-violations` (also `repairIntensity: 2`), `undefined-var` (`jwt.secret: ${NOPE_X}`),
  `default-var` (`${NOPE_X:-abc}`), `bom` (BOM-prefixed valid file), `valid` (starts),
  `migration-valid` (schema-migration, exit code), `extra-arg` (`server a.yml b.yml`),
  `server-no-file` (`server`).
- [ ] **Step 2: Run it** — `bash go/cmd/reaper/testdata/javacli/capture.sh`. Expected: one
  `.out`/`.exit` per case. Record in `README.md` how each header, missing-file and substitution
  text looks; these texts are the expected values of Task 3.
- [ ] **Step 3: Commit** `go/cmd: Java captures of file-mode commands (CFG-16)`.

### Task 2: The system zone reaches logging

**Files:**
- Modify: `go/internal/logging/text.go`, `handler.go`, `pattern.go` (wherever `time.Local` stands
  for the system zone in production code)
- Test: `go/internal/logging/*_test.go` (new test next to the date pattern tests)

**Interfaces:**
- Produces: `logging.NewHandlersIn(cfg Config, requestLog RequestLogConfig, stdout, stderr io.Writer, system *time.Location) (slog.Handler, *RequestLog, io.Closer, error)`;
  `NewHandlers` is `NewHandlersIn(..., time.Local)`; `NewHandler` unchanged.

- [ ] **Step 1: Failing test** `TestNewHandlersIn_systemZone`: with `time.Local = UTC` and
  `system = Europe/Paris`, an appender `logFormat: "%d{HH:mm} %msg%n"` logging a record at
  `2026-01-02T10:00:00Z` (fake clock through the existing test seam) prints `11:00`; a file
  appender with `archivedLogFilenamePattern: <dir>/r-%d{yyyy-MM-dd_HH}.log` rolls into a name in
  Paris time. `%d{HH:mm,UTC}` still prints `10:00`.
- [ ] **Step 2: Run** `go test ./internal/logging -run TestNewHandlersIn_systemZone` → FAIL
  (undefined).
- [ ] **Step 3: Implement** by threading `system` through `newHandlersAt` (already has `local`)
  and `appenderFormatter` into `parsePattern`'s third argument; `ParsePattern` keeps
  `time.Local` (decode-time check only).
- [ ] **Step 4: Run** `go test ./internal/logging` → PASS.
- [ ] **Step 5: Commit** `go/logging: the JVM's system zone is a parameter (CFG-16)`.

### Task 3: `config.Startup` reads a file

**Files:**
- Modify: `go/internal/config/startup.go`, `validate.go`
- Create: `go/internal/config/file_entry.go`, `file_entry_test.go`
- Modify: `go/internal/config/startup_test.go` (call sites)

**Interfaces:**
- Consumes: `NewHandlersIn` (Task 2); `DecodeSource`, `Substitute`, `yamldoc.Parse`, `FromYAML`,
  `environMap`; the Java texts of Task 1.
- Produces:
  - `type StartupOptions struct { File string; SystemZone *time.Location }` (`File == ""`:
    Docker mode; `SystemZone == nil`: `time.Local`);
  - `config.Startup(opts StartupOptions, environ []string, logOut io.Writer) (*Config, *slog.Logger, *logging.RequestLog, io.Closer, error)`;
  - `config.FromFile(path string, env func(string) (string, bool)) (*Config, []Warning, error)`
    (read → `DecodeSource` → `Substitute(env)` → `Parse` → `FromYAML` → `validateFile`, errors in
    decision 2's form);
  - `type FileError struct { File string; Err error }` with `Error()` giving decision 2's text and
    `Unwrap()`.

- [ ] **Step 1: Failing tests** in `file_entry_test.go`, one per Task 1 case that loads or fails
  in config (`missing-file`, `directory`, `empty-file`, `unknown-key`, `bad-yaml`,
  `one-violation`, `two-violations`, `undefined-var`, `default-var`, `bom`, `valid`), asserting
  `FromFile`'s error text against the capture's message lines (path replaced, "Did you mean"
  lists cut) or the loaded fields. Plus:
  - `TestFromFile_validateNamesPaths`: decision 3's six refusals, each `*StartupError` with the
    YAML path and a message without `REAPER_`;
  - `TestStartup_fileIgnoresReaperVars` (Review Focus 4): `REAPER_STORAGE_TYPE=cassandra`,
    `REAPER_JMX_AUTH_PASSWORD=x` in environ, a valid file: loads, no warning in logOut mentions
    either name;
  - `TestStartup_fileLogsReading`: logOut has `Reading configuration from <path>`;
  - `TestStartup_fileNeverPrintsValues` (Review Focus 2): `${SECRET_X}` set to `s3cr3t-v4lue`
    under `accessControl.jwt.secret`, plus a second case where it lands in an invalid key: neither
    the error nor logOut contain the value;
  - `TestFromFile_relativePaths` (Review Focus 1): `t.Chdir` into a temp dir, relative file and
    `persistenceStoragePath: data`: `cfg.PersistenceStoragePath == "data"`.
- [ ] **Step 2: Run** `go test ./internal/config -run 'FromFile|Startup_file'` → FAIL.
- [ ] **Step 3: Implement** `FromFile`, `FileError`, `validateFile` (decision 3, sharing
  `validate(cfg, names)` with `Validate`), and `Startup`'s branch on `opts.File`. `Startup`'s
  doc comment covers both modes.
- [ ] **Step 4: Run** `go test ./internal/config` → PASS; `make mutation PKG=internal/config DIFF=go-config-file` (in `go/`) →
  at or above the package floor in the Makefile.
- [ ] **Step 5: Commit** `go/config: read the configuration from a file (CFG-16)`.

### Task 4: `cmd/reaper` commands with a file

**Files:**
- Modify: `go/cmd/reaper/main.go` (dispatch, usage, `startup(file, environ, stdout, stderr)`),
  `app.go` (`runServer(ctx, file string, environ ...)`), `main_test.go`, `app_test.go`,
  `binary_test.go`
- Create: `go/cmd/reaper/testdata/cassandra-reaper-memory.yaml` (byte copy of master's
  `src/packaging/resource/cassandra-reaper-memory.yaml`, source and commit `86623305` in a
  `testdata/README.md` line)

**Interfaces:**
- Consumes: `config.Startup(StartupOptions{File, SystemZone}, ...)` (Task 3).
- Produces: `runServer(ctx context.Context, file string, environ []string, stdout, stderr io.Writer, deps appDeps) int`;
  `runSchemaMigration(file string, environ []string, stdout, stderr io.Writer) int`;
  `startServerFile(t, file string, environ []string) *started` test helper beside `startServer`.

- [ ] **Step 1: Failing tests**
  - `TestRun_fileCommands` table: `server <valid>` serves `/ping` 200 then stops 0;
    `schema-migration <valid>` exits 0 and creates `reaper.db` in its `persistenceStoragePath`;
    `server` (exit 2, message decision 1); `server a b`, `cassandra-reaper x`,
    `schema-migration a b` (exit 2 naming the extra argument); `server <missing>` and
    `schema-migration <missing>` (exit 1, stderr names the path as Task 1 captured); usage text
    lists `reaper server <file>` and `reaper schema-migration [<file>]`.
  - `TestServer_fileAuthPassword`: a file with `users: [{username: admin, password: "${REAPER_AUTH_PASSWORD}", roles: [operator]}]`,
    environ `REAPER_AUTH_PASSWORD=pw-from-env`: `POST /login` with that password 200, with
    another 401/403 as today's env tests assert; stdout never contains `pw-from-env`.
  - `TestServer_fileRequestLog` (Review Focus 5 and CFG-14 note): `server.requestLog.appenders`
    with one file appender: after `GET /ping`, the file has one line matching
    `"GET /ping HTTP/1.1" 200`; a second case without `requestLog` has that line on stdout; a
    third with `appenders: []` has none.
  - `TestServer_javaPackagedMemorySample` (acceptance): the testdata copy, with `port: 8080`/`8081`
    → `0`, `/var/log/cassandra-reaper` → `t.TempDir()`, and `persistenceStoragePath: <tmp>` plus
    `httpManagement:\n  enabled: true` appended; environ `REAPER_AUTH_USER=u`,
    `REAPER_AUTH_PASSWORD=p`: starts, `/ping` 200, `reaper.log` gets lines, stops 0.
  - `TestBinary_fileServes`: like `TestBinary_sigtermExits0` (factor the build/ready/stop part
    into one helper; do not copy it), run as `reaper server <file>` with an environment holding
    only `PATH`: ready, `/ping` 200 on the file's application port (pick a free port first), exit 0
    on SIGTERM.
- [ ] **Step 2: Run** `go test ./cmd/reaper -run 'Run_fileCommands|Server_file|javaPackaged|Binary_file'` → FAIL.
- [ ] **Step 3: Implement** the dispatch (decision 1), `startup`'s zone read before the UTC switch
  (decision 4: `system := time.Local` first), and the `file` parameter. Update the package doc
  comment and `usage`.
- [ ] **Step 4: Run** `go test ./cmd/reaper` and `go test -race -count=5 ./cmd/reaper` → PASS,
  no leaked goroutines (`waitGoroutines`).
- [ ] **Step 5: Commit** `go/cmd: reaper server <file> and schema-migration <file> (CFG-16)`.

### Task 5: Docs

**Files:**
- Modify: `go/docs/configuration.md` (a "Commands and file mode" section at the top: commands,
  error form, `REAPER_*` only through `${…}`, relative paths, the system zone),
  `go/docs/release-notes.md` (a new "Configuration (file mode)" section),
  `go/README.md` (one paragraph: running with a file; CFG-18 completes it)

- [ ] **Step 1: Write the release notes**, each one line, from the ticket's notes:
  file mode exists; `clusterTimeoutInDays: 0` or `~` means 7 days (CFG-06); the log directory of
  a file appender must be creatable or Go refuses to start where Java drops lines (CFG-13); an
  absent `server.requestLog` logs every request to the console, `appenders: []` turns it off
  (CFG-14); `%d` and archive names use the host's zone as Java's JVM does (decision 4, both
  modes: in the image `TZ` set now changes the log zone, as in Java); `reaper server` needs a
  file; extra arguments exit 2.
- [ ] **Step 2: Check** `make -C go lint test build` → green.
- [ ] **Step 3: Commit** `go/docs: CFG-16 file mode in the docs and release notes`.

### Final check

- [ ] `cd go && make lint test build` green; `GOTOOLCHAIN=go1.26.12 go fmt ./...` leaves no diff;
  `git status --ignored` shows nothing new outside testdata.
- [ ] Self-review against the ticket's acceptance criteria, the Review Focus list and the notes
  from CFG-02/05/06/13/14/15. Report: status, head commit, deviations from Java, judgment calls,
  notes for CFG-17/18 (write them into those tickets as "Note from CFG-16" sections in the docs
  commit).

# RGO-03 Startup Guards and Ignored-Variable Warnings Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The binary refuses, with exit code 1 and one clear paragraph, to start on a
configuration the Go Reaper can't serve faithfully, and warns once per ignored variable that is
set to a non-default value.

**Architecture:**
- `config.Validate(cfg)` holds the four refusals from the ticket plus two Java parity checks
  (decision 2). It inspects the storage directory read-only.
- `config.IgnoredVarWarnings(environ, cfg)` compares the process environment with RGO-02's
  `IgnoredVars` table and its image defaults.
- `config.Startup` chains `Load`, `Validate`, the warnings and `NewLogger`, and `cmd/reaper` calls
  it now. RGO-43 adds the `schema-migration` subcommand and must call the same function.

**Tech Stack:** Go 1.26 standard library. Nothing new.

**Spec:** `go/docs/tickets/RGO-03-startup-guards.md`, `go/docs/tickets/README.md` ("Open
decisions": startup guards are a proposed policy; link the ticket in the report so the user
confirms it).

Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/sqlite/EclipseStoreToSqliteMigration.java`
  (`hasEclipseStoreData`: any entry in the directory whose name starts with `channel_`;
  `backupEclipseStoreFiles` moves those into `eclipsestore.backup/` after converting);
- `src/server/src/main/java/io/cassandrareaper/storage/InitializeStorage.java` (storage type
  check; `persistenceStoragePath is required for memory storage type`);
- `src/server/src/main/java/io/cassandrareaper/ReaperApplication.java` `checkConfiguration`
  (truststores directory must exist).

**Finding (minimum Java version):** `EclipseStoreToSqliteMigration.java` was added in commit
`34eba34f`; the first release tag containing it is **4.2.0** (4.1.1 does not). The refusal
message names Reaper 4.2.0.

Existing Go code (RGO-02, `internal/config`, merged): `Load`, `Config` (`StorageType`,
`PersistenceStoragePath`, `DatacenterAvailability`, `HTTPManagement.Enabled`,
`HTTPManagement.TruststoresDir`), `Warning{Var, Message}`, `VarSpec{Name, Prefix, Default}`,
`SupportedVars`, `IgnoredVars` (prefix entries `REAPER_CASS_`, `REAPER_JMX_`, `REAPER_DB_`,
`REAPER_METRICS_` record `Default: ""`), `IsKnownVar`, `NewLogger(Logging, io.Writer)`, and the
guard tests in `guard_test.go` (`TestKnownVars_imageDefaults` parses the Dockerfile `ENV` block).
`Load` sets `PersistenceStoragePath` only when `StorageType == "memory"` exactly
(`config.go`, mirroring `configure-persistence.sh`). From RGO-07: `reaper.db` is the file name
`storage.Open` uses.

## Global Constraints

- **Branch.** `rgo-03-startup-guards`, already created from `go-rewrite`, with this plan
  committed. Commit per task, `go/config: ... (RGO-03)` or `go/cmd: ... (RGO-03)`, each ending
  with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **No real environment in tests**, as in RGO-02: `environ []string` and lookups are injected.
- **Errors.** One error type:

  ```go
  type StartupError struct{ Var, Message string } // Error() = Var + ": " + Message
  ```

  `Message` is one paragraph (no newlines): what is wrong, then what to do.
- **Validate never writes** to the storage directory and never creates it.

## Decisions (builder's calls)

1. **Refusal texts** (`Var` → `Message`), first failing check wins in this order:
   1. `REAPER_STORAGE_TYPE` not `memory`/`sqlite` (`strings.EqualFold`): `storage type "<v>" is
      not supported: Go Reaper supports only local SQLite storage. Set REAPER_STORAGE_TYPE=memory
      (or sqlite) and point REAPER_MEMORY_STORAGE_DIRECTORY at a persistent volume.`
      Note: accepting `sqlite` is a Go-only alias from the ticket; Java rejects it.
   2. `REAPER_HTTP_MANAGEMENT_ENABLE` false: `JMX is not supported by Go Reaper. Enable the
      Management API with REAPER_HTTP_MANAGEMENT_ENABLE=true (k8ssandra-operator: set
      spec.reaper.httpManagement.enabled).`
   3. `REAPER_DATACENTER_AVAILABILITY` `EACH` or `SIDECAR`: `datacenter availability <v> needs
      several Reaper instances, which Go Reaper does not support. Use ALL or LOCAL.`
   4. `PersistenceStoragePath` empty (`Var` = `REAPER_MEMORY_STORAGE_DIRECTORY`): `no storage
      directory is configured; Java refuses this too ("persistenceStoragePath is required for
      memory storage type"). Set REAPER_STORAGE_TYPE=memory (lower case: the image writes the
      directory only then) and REAPER_MEMORY_STORAGE_DIRECTORY to a persistent directory.`
      (Parity check; without it Go would silently open an in-memory database.) Note that
      `REAPER_STORAGE_TYPE=MEMORY` lands here, exactly as in Java, where the script's `case` is
      case-sensitive and `InitializeStorage` then finds no path.
   5. `REAPER_MEMORY_STORAGE_DIRECTORY` holds a `channel_*` entry and no `reaper.db`:
      `<dir> holds EclipseStore data and no reaper.db. Go Reaper cannot read EclipseStore. Start
      Java Reaper 4.2.0 or later once on this volume: it converts the data to SQLite
      (reaper.db). Then switch to Go Reaper.` A missing directory is fine (fresh install).
      Both present → accepted; the leftover files are ignored.
   6. `REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR` non-empty and not an existing path: `HttpManagement
      truststores directory is configured as <v> but it does not exist` (Java's exact text from
      `checkConfiguration`).
2. **Checks 4 and 6 are Java parity**, beyond the ticket's list. They are refusals Java makes too,
   so they change nothing a working Java deployment sees.
3. **Warnings.** For each `NAME=value` in `environ`, in sorted name order:
   - skip names not matched by `IgnoredVars` (exact name, or prefix entry);
   - skip `REAPER_CASS_*` when storage is not memory/sqlite (Validate refuses anyway);
   - skip when `value` equals the variable's image default. Exact entries carry it in
     `Default`. For prefix entries, add `var IgnoredPrefixDefaults map[string]string` to `vars.go`
     with every Dockerfile `ENV` name under an ignored prefix and its value (e.g.
     `REAPER_CASS_CLUSTER_NAME: "clustername"`, `REAPER_CASS_KEYSPACE: "reaper_db"`,
     `REAPER_JMX_PORTS: "{}"`, `REAPER_METRICS_FREQUENCY: "1 minute"`,
     `REAPER_JMX_CONNECTION_TIMEOUT_IN_SECONDS: "20"`), and
     `func ImageDefault(name string) string` that looks in both. Names the Dockerfile doesn't
     list default to `""`. Extend `TestKnownVars_imageDefaults` so every Dockerfile name under
     an ignored prefix is in the map with the same value.
   - otherwise one `Warning{Var: name, Message: "<name> is set but ignored by Go Reaper (<reason>)"}`,
     with `<reason>` from a fixed map: `CASS`→`Cassandra storage is not supported`, `JMX`→`JMX is
     not supported`, `DB`→`external database storage is not supported`, `METRICS`→`Dropwizard
     metrics reporters are not supported; use the Prometheus endpoint`, heap/JAVA_OPTS/tmp →
     `there is no JVM`, log format → `log lines use Go's text format`,
     `REAPER_SKIP_SCHEMA_MIGRATION` → `schema migrations always run on SQLite`.
   - Values are never logged (they may hold passwords).
4. **`Startup`** is the single entry point:

   ```go
   func Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, error)
   ```

   It builds a lookup from `environ`, calls `Load`, `Validate`, builds the logger with
   `NewLogger(cfg.Logging, logOut)`, logs every RGO-02 `Warning` and every ignored-variable
   warning at Warn level with `slog.String("var", w.Var)`, and returns. On error the logger is
   nil.
5. **`cmd/reaper`.** `run(environ []string, stdout, stderr io.Writer) int` prints the version line
   as today, then calls `config.Startup(environ, stderr)`; on error it writes
   `reaper: <error>\n` to stderr and returns 1; otherwise returns 0 (the servers come in RGO-43).
   `main` passes `os.Environ()`.
6. **The `sqlite` alias needs the directory.** `Load` reads `REAPER_MEMORY_STORAGE_DIRECTORY`
   only for `memory`. Extend that condition to `StorageType == "memory" ||
   strings.EqualFold(StorageType, "sqlite")`, with a comment that `sqlite` is the Go-only alias
   from RGO-03, so the alias is usable rather than always refused by check 4. Add a
   `TestLoad_eachVariable`-style row for it.
7. **CI trigger.** The RGO-02 guard test reads `src/server/src/main/docker/`, but the `Go`
   workflow only runs on `go/**` changes. Add `'src/server/src/main/docker/**'` to both `paths`
   lists in `.github/workflows/go.yml`.

## Review Focus

1. **The image's defaults plus `REAPER_HTTP_MANAGEMENT_ENABLE=true` give zero warnings and no
   error** with an empty temp storage dir. (Task 2: `TestStartup_imageDefaultsClean`, reusing
   the Dockerfile ENV parse from RGO-02's guard test or a copy of it.)
2. **The operator's local-storage environment** (`REAPER_STORAGE_TYPE=memory`,
   `REAPER_HTTP_MANAGEMENT_ENABLE=true`, `REAPER_CASS_KEYSPACE=reaper_db`,
   `REAPER_CASS_LOCAL_DC=dc1`, `REAPER_HEAP_SIZE=536870912`, `REAPER_SKIP_SCHEMA_MIGRATION=true`)
   starts, and warns exactly for `REAPER_CASS_LOCAL_DC`, `REAPER_HEAP_SIZE`,
   `REAPER_SKIP_SCHEMA_MIGRATION` (`reaper_db` is the image default). (Task 2.)
3. **Secrets never appear in output.** `REAPER_JMX_AUTH_PASSWORD=s3cret` warns, and the captured
   log does not contain `s3cret`. (Task 1.)
4. **Storage dir edge cases:** missing dir (ok), empty dir (ok), `channel_0` as a file and as a
   directory (refused), `channel_0` + `reaper.db` (ok), `eclipsestore.backup/channel_0` only
   (ok: Java already moved it), dir path is a regular file (refused by `storage.Open` later, not
   here; Validate passes). (Task 1.)
5. **Case:** `REAPER_STORAGE_TYPE=SQLite` accepted with its directory; `MEMORY` refused with the
   storage-directory message, as Java effectively does; `cassandra` refused. (Task 1.)

## File Structure

```
go/internal/config/
  validate.go          create: StartupError, Validate, IgnoredVarWarnings
  config.go            modify: decision 6
  config_test.go       modify: decision 6 row
  validate_test.go     create
  startup.go           create: Startup
  startup_test.go      create
  vars.go              modify: IgnoredPrefixDefaults, ImageDefault (decision 3)
  guard_test.go        modify: decision 3
go/cmd/reaper/
  main.go              modify: run(environ, stdout, stderr)
  main_test.go         modify
.github/workflows/go.yml   modify: decision 6
```

---

### Task 1: `Validate` and `IgnoredVarWarnings`

**Interfaces:**
- Produces:

  ```go
  func Validate(cfg *Config) error                                // *StartupError on refusal
  func IgnoredVarWarnings(environ []string, cfg *Config) []Warning
  ```

- [ ] **Step 1: Write the failing tests** (`validate_test.go`, table-driven, start from a valid
  `Config` returned by `Load` on `{REAPER_HTTP_MANAGEMENT_ENABLE: true,
  REAPER_MEMORY_STORAGE_DIRECTORY: t.TempDir()}`):
  - `TestValidate_refusals`: one row per decision-1 check; assert `errors.As` to `*StartupError`,
    `Var`, and that `Message` contains the key phrase (`only local SQLite`, `JMX is not
    supported`, `several Reaper instances`, `required for memory storage type`,
    `Java Reaper 4.2.0`, `does not exist`) and no `\n`.
  - `TestValidate_accepts`: `ALL`, `LOCAL`; storage types `memory`, `sqlite`, `SQLite` (each with a
    directory). `MEMORY` is refused by check 4 (decision 1.4).
  - `TestValidate_storageDir`: Review Focus 4.
  - `TestIgnoredVarWarnings`: one row per ignored family set to a non-default value (one warning,
    right `Var`, reason substring); the same name at its image default (no warning);
    `REAPER_CASS_KEYSPACE=other` with storage `cassandra` (no warning); a non-ignored name like
    `REAPER_SEGMENT_COUNT_PER_NODE=10` (no warning); output sorted by name; Review Focus 3.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/config/ -run 'Validate|IgnoredVar' -v`.
  Expected: build failure.
- [ ] **Step 3: Implement `validate.go`, decision 3's additions to `vars.go` and decision 6.**
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/config: add startup guards and ignored-variable warnings (RGO-03)`.

### Task 2: `Startup` and the binary

**Interfaces:**
- Consumes: Task 1; RGO-02's `Load`, `NewLogger`.
- Produces: decision 4's `Startup`; decision 5's `run`.

- [ ] **Step 1: Write the failing tests:**
  - `startup_test.go`: `TestStartup_imageDefaultsClean` (Review Focus 1: the log buffer is
    empty), `TestStartup_operatorLocalStorage` (Review Focus 2: three Warn lines, each with
    `var=<name>`), `TestStartup_loadErrorAndRefusal` (a malformed `REAPER_REPAIR_INTENSITY` and
    `REAPER_HTTP_MANAGEMENT_ENABLE=false` both return an error naming the variable, nil logger).
  - `main_test.go`: update the two existing tests to pass a valid environ (management enabled,
    temp storage dir); add `TestRun_refusesJMX`: empty environ → exit 1, stderr starts with
    `reaper: REAPER_HTTP_MANAGEMENT_ENABLE:`, stdout still has the version line.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/config/ ./cmd/reaper/ -v`. Expected:
  build failure.
- [ ] **Step 3: Implement `startup.go` and change `main.go`.** Apply decision 7 to `go.yml`.
- [ ] **Step 4: Run the tests.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/cmd: run startup guards before serving (RGO-03)`.

### Task 3: Final check

- [ ] **Step 1: Map the ticket.** Each refusal, each warning family and each acceptance criterion
  maps to a test.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0. Also run
  `./bin/reaper; echo $?` with an empty environment (`env -i ./bin/reaper`) and confirm exit 1
  and the JMX message.
- [ ] **Step 3: Report.** Status, head commit, deviations (accepting `sqlite`; checks 4 and 6 are
  parity additions; `Load` change for `sqlite`), judgment calls, and a reminder that the guard policy is a proposed builder's
  call for the user to confirm. Do not merge or push.

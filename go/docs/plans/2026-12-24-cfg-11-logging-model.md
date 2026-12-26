# CFG-11 Logging configuration and the routing handler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Go reads Dropwizard's whole `logging` block (levels per logger, per-logger appenders,
additivity, console and file appenders, thresholds), and a routing `slog.Handler` applies it with
logback's semantics, while Docker mode's log output stays byte-identical.

**Architecture:** the model types and the handler live in `internal/logging`; `internal/config`
imports them (`Config.Logging` becomes a `logging.Config`), never the reverse.
`decodeLogging` (the CFG-05 hook) fills it from YAML with CFG-05's decoder helpers.
`logging.NewHandler` resolves, per logger name, the effective level (nearest configured
ancestor, else root) and the appender list (own, then ancestors', stopping after the first
`additive: false`, else ending with root's), and caches the result per name. Each appender is a
threshold, a `Formatter` and a `Sink`. This ticket's only formatter is a placeholder that prints
exactly what today's `slog.TextHandler` prints, and its only sink is the console; CFG-12 and
CFG-13 add the rest. The env loader fills `logging.Config` with the root level and one console
appender, so Docker mode is unchanged.

**Tech Stack:** Go stdlib `log/slog`. Java oracle: the master jar
`cassandra-reaper-5.3.0-SNAPSHOT.jar` built from master `86623305` in
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/` (Dropwizard 5.0.2,
logback as it bundles), with CFG-05's capture tools; Dropwizard sources from
`mvn dependency:get -Dartifact=io.dropwizard:dropwizard-logging:5.0.2:jar:sources` into the
scratchpad.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Logging), ticket
`go/docs/tickets/cfg/CFG-11-logging-model.md` (its notes from CFG-01, 05 and 09 are binding),
ledger `go/docs/tickets/cfg/LEDGER.md`, and CFG-07's plan
`go/docs/plans/2026-12-22-cfg-07-server-block.md` as the model for decoding a Dropwizard block.

## Global Constraints

- Shared names fixed by the ledger, exactly: `logging.Config`, `LoggerConfig`, `Appender`,
  `FileAppender`, `Formatter`, `Sink`,
  `NewHandler(cfg Config, stdout, stderr io.Writer) (slog.Handler, io.Closer, error)`; the field
  lists the ticket gives. `decodeLogging(d *decoder, n *yamldoc.Node, cfg *Config)` replaces the
  stub in `yaml_config.go`.
- `type Formatter interface{ Format(r slog.Record, logger string) []byte }` and
  `type Sink interface{ io.WriteCloser }`, as the ticket says. The record passed to `Format` holds
  every attribute the logger carries (its `With` attributes, groups applied, then the record's
  own), so a formatter needs nothing else; `logger` is the name, "" for none.
- **Docker mode's log bytes do not change.** `REAPER_LOGGING_LOGGERS` and the console
  `logFormat` stay ignored with today's warnings until CFG-15.
- Use CFG-05's decoder helpers (`d.object`, `d.fail`, `d.warn`, `d.refuse`, `d.violate`,
  `*shape`), never a second set. Two path forms: validation violations print `a[0].b`; decode
  errors and refusals print `a.[0].b`. Error order: decode errors, then validation, then
  refusals. Captures go under `go/internal/config/testdata/yaml/` as `logging-*.yml`/`.out`, with
  CFG-05's `cases.sh` and `capture.sh <dir>`, checked by the existing `TestFromYAML_captures`.
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.** A capture contradicting the spec or a ledger decision, or a field that fits none of
  the classification rules, is a stop: report `blocked`.
- Classification rule (spec): a key whose effect Go reproduces is accepted; a key whose
  absence of effect changes what Reaper does or exposes (lines dropped or kept, output going
  elsewhere, a format) is refused unless it is at its default; a key that only tunes performance
  (async queues, buffers) is warned. Ledger decision: appender types other than `console` and
  `file` are refused.
- No secrets: messages name paths, never values.
- No new module. `make lint test build` green in `go/`; mutation ≥ 90 % on the new files
  (`make mutation PKG=./internal/logging` and `./internal/config`, as CI runs them). Commit
  prefix `go/logging:` or `go/config:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-11-logging-model`. Do not merge or push.

## Merged facts to use

- CFG-01: `yamldoc.Node` reads return `(value, present, err)`; `Level()` follows Dropwizard
  (unquoted `off` is OFF, `on` is TRACE, an unknown name is INFO without error); `loggers`
  values are a level string or an object: walk `Entries()`. `logging.loggers: ~` fails binding
  in Java. Polymorphic `appenders` items: a missing or unknown `type` fails at the item's path.
  Dropwizard durations and sizes must be text; size units are case-insensitive.
- CFG-05/07 helpers already merged: `d.object(n, fields{...})`, `d.fail`, `d.warn`, `d.refuse`,
  `d.violate`, `d.shaped(*shape)`, `primInt`, `primBool`, `wrapInt`, `wrapBool`, `wrapStr`,
  `wrapList`, and CFG-07's `d.warned(reason, bind)`, `primMin`, `wrapMin`, `durationMin`,
  `sizeMin` (`server_keys.go`). The capture scripts are
  `internal/config/testdata/yaml/cases.sh` and
  `internal/config/yamldoc/testdata/jackson/capture.sh`.
- CFG-05: the stub sets level INFO and console threshold **ALL** (Dropwizard's
  `AbstractAppenderFactory` default). `javaDefaults()` in `yaml_config.go` holds the defaults.
- CFG-09/10: the logger name comes from `With(logging.LoggerAttr, name)`, at the top level,
  before any group, exactly once (CFG-10's rule); it may also arrive as a record attribute
  (top level). An attribute added after `WithGroup` is not the name. `loggingtest.Checker` shows
  the tracking. CFG-10's guard allows exactly one `slog.New` root, `config.NewLogger`, through its
  `allowedRoots` list (`internal/logging/guard_test.go`, entry
  `internal/config/logging.go:NewLogger`): this ticket removes `NewLogger`, so replace that one
  entry with whatever builds the root logger now (expected `internal/config/startup.go:Startup`)
  and nothing else. Components take the unnamed root and name parts with `logging.Named`; tests
  can use `loggingtest.NewRecorder()` (records level, message, logger names). The `cmd/reaper`
  test `TestServer_everyRecordNamed` (exactly one non-empty `logger=` per line) must pass
  unchanged: it is a ready-made byte-level check of Docker-mode output.

## Review Focus

1. **Logger names that share a prefix but not a segment** (`a.bc` under `a.b`), names equal to
   a configured logger, the empty name (no `logger` attribute: root), and a configured logger
   named `ROOT` or with a trailing dot: logback's hierarchy is by dotted segment. Table test in
   Task 3; `ROOT`/trailing-dot behavior from a capture in Task 1 if Dropwizard accepts them.
2. **`slog.Logger.Enabled` before the name is known**: a handler without a name in its
   `WithAttrs` state must not drop a DEBUG record that a record-level `logger` attribute would
   route to a DEBUG logger. `Enabled` answers for the lowest level any route could take; `Handle`
   decides. Task 3.
3. **Groups and `With` attributes** must reach the formatter in slog's order, so the placeholder's
   bytes equal `slog.TextHandler`'s for `With`, `WithGroup`, nested groups, empty groups and
   `slog.Group` values. Task 4's byte-equality test.
4. **Concurrent logging** from many goroutines to one console appender: whole lines, never
   interleaved; `-race -count=10`. Task 4.
5. **A record routed to the same appender twice** (the same console appender reached through a
   logger and through root is two appenders in logback, so two lines; but one Go `Appender`
   value reached twice through caching must not double either): follow logback: one line per
   appender instance on the route. Task 3, with the Java behavior captured in Task 1
   (`loggers: {a: {appenders: [console]}}` plus root's console gives each `a` line twice in
   Java).

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/logging/config.go` | `Config`, `LoggerConfig`, `Appender`, `FileAppender`, level constants and `ParseLevel` (moved from `internal/config/logging.go`), `DefaultLogFormat` |
| `go/internal/logging/handler.go` | `NewHandler`, routing, level and appender resolution, `Formatter`, `Sink` |
| `go/internal/logging/text.go` | the placeholder formatter (`textFormatter`) |
| `go/internal/logging/console.go` | the console sink |
| `go/internal/config/logging_keys.go` | `decodeLogging`, the field classification |
| `go/internal/config/logging.go` | shrinks to what env mode still needs, or goes |
| `go/internal/config/config.go` | `Config.Logging logging.Config`; `Load` fills it |
| `go/docs/configuration.md` | the `logging` section, one row per 5.0.2 field |

---

### Task 1: Enumerate the fields and capture Java

**Files:**
- Create: `go/internal/config/testdata/yaml/logging-*.yml`, `.out`

- [ ] **Step 1: Read** Dropwizard 5.0.2's `DefaultLoggingFactory`, `LoggerConfiguration`,
  `AbstractAppenderFactory`, `AbstractOutputStreamAppenderFactory`, `ConsoleAppenderFactory`,
  `FileAppenderFactory`, the layout and filter factory types they hold, and
  `DropwizardLayout`/`DropwizardLayoutFactory` (sources into the scratchpad). List every JSON
  field (name, type, default, validation) in a scratch table. Copy the exact default
  `logFormat` (expected `%-5p [%d{ISO8601,UTC}] %c: %m%n%rEx`; the source wins). Check whether
  `ReaperApplication` on master changes any logger level at startup; if it does, those levels are
  part of Java's defaults.
- [ ] **Step 2: Write the cases** (CFG-05's probe format): no `logging` block; `logging: ~`;
  `logging: {}`; `level` each of `ALL TRACE DEBUG INFO WARN ERROR OFF`, `debug`, `off` unquoted,
  `on`, `bogus`; `loggers: ~`, `{}`, a level string, an object with `level`, `additive: false`
  and `appenders`; an object without `level` (its default); `additive: maybe`; `appenders: ~`,
  `[]`; a console appender with each of `target` (`stdout`, `STDERR`, `bogus`), `threshold`,
  `logFormat`, `timeZone` (`UTC`, `Europe/Paris`, `bogus`), `queueSize`, `discardingThreshold`,
  `neverBlock`, `messageRate`, `includeCallerData`, `filterFactories`, `layout`; a file appender
  with each field (`currentLogFilename`, `archive`, `archivedLogFilenamePattern`,
  `archivedFileCount` `0` and `-1`, `maxFileSize`, `totalSizeCap`, `bufferSize`,
  `immediateFlush`) and without `currentLogFilename`; `type` `syslog`, `tcp`, `udp`, `bogus`,
  missing; an unknown key at `logging`, in a logger object and in an appender; logger names
  `ROOT` and `a.`.
- [ ] **Step 3: Run `capture.sh`**; spot-check three failures with `check`.
- [ ] **Step 4: Capture routing** with the running jar (memory storage, ports 18080/18081, then
  `pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`): one config with root `WARN`,
  `io.cassandrareaper.service: DEBUG`, a logger with its own console appender and `additive:
  false`, and one with its own appender and `additive: true`. Keep the console output as
  `testdata/yaml/logging-routing.log` and note in the commit which lines appear once and which
  twice. This pins Review Focus 5.
- [ ] **Step 5: Commit** (`go/config: Java captures for the logging block (CFG-11)`).

### Task 2: The model types and the levels

**Files:**
- Create: `go/internal/logging/config.go`, test `config_test.go`.
- Modify: `go/internal/config/logging.go`, `config.go`, and every user of `config.Logging`,
  `config.LevelTrace/All/Off`, `config.ParseLevel`, `EffectiveLevel`.

**Interfaces:**
- Produces (`internal/logging`):
  - `Config{Level slog.Level; Loggers []LoggerConfig; Appenders []Appender}`;
  - `LoggerConfig{Name string; Level slog.Level; Additive bool; Appenders []Appender}`
    (`Additive` default true is the decoder's job);
  - `Appender{Type string; Threshold slog.Level; LogFormat string; TimeZone *time.Location;
    Target string; File *FileAppender}`, `Type` `"console"` or `"file"`, `Target` `"stdout"` or
    `"stderr"`;
  - `FileAppender{CurrentLogFilename string; Archive bool; ArchivedLogFilenamePattern string;
    ArchivedFileCount int; MaxFileSize int64; TotalSizeCap int64}`;
  - `LevelTrace = slog.LevelDebug - 4`, `LevelAll = LevelTrace`,
    `LevelOff = slog.Level(math.MaxInt32)`, `ParseLevel(s string) (slog.Level, error)` (moved
    as is: same names, same errors);
  - `const DefaultLogFormat` (Task 1's string);
  - `func DefaultConfig() Config`: level INFO, one console appender, stdout, threshold ALL, UTC,
    `DefaultLogFormat` (Dropwizard's defaults).
- `config.Config.Logging` is a `logging.Config`. `config.Logging` (the type) goes; `Loggers
  []FlowEntry` that env mode parses to warn about moves to wherever the warning needs it (an
  unexported field of the loader, or a separate `Config` field documented as env-only until
  CFG-15). `Load` fills `Level` from `REAPER_LOGGING_ROOT_LEVEL` and one console appender with
  `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD`, target stdout, zone UTC, `LogFormat` "".
- [ ] **Step 1:** Failing tests: `TestDefaultConfig`; `TestParseLevel` moved; the existing
  `internal/config` tests that read `cfg.Logging` updated to the new fields **without changing
  any expected value**.
- [ ] **Step 2:** Implement; fix the callers. `go build ./... && go test ./internal/config ./cmd/...`: PASS.
- [ ] **Step 3: Commit** (`go/logging: the logging model types (CFG-11)`).

### Task 3: The routing handler

**Files:**
- Create: `go/internal/logging/handler.go`, `console.go`, tests `handler_test.go`.

**Interfaces:**
- Consumes: Task 2's types.
- Produces: `NewHandler(cfg Config, stdout, stderr io.Writer) (slog.Handler, io.Closer, error)`.
  An appender of type `file` returns an error naming its path in the config
  (`logging.appenders.[0]` or `logging.loggers.<name>.appenders.[0]`) and saying file appenders
  come with CFG-13; nothing is opened. Construction builds one sink per `Appender` value and one
  writer lock per sink; the `io.Closer` closes every sink (console: a no-op that never closes
  stdout or stderr).
  - unexported `resolve(name string) route{level slog.Level; appenders []*appender}`, cached in a
    `sync.Map` keyed by name;
  - `Enabled(ctx, l)`: with a name known from `WithAttrs`, `l >= route.level && l >= min
    threshold of route`; with none, `l >=` the lowest level of any route (Review Focus 2);
  - `Handle`: takes the name from the `WithAttrs` state, else from a top-level record attribute
    `LoggerAttr`; checks the route's level, then each appender's threshold; formats once per
    distinct formatter and writes under the sink's lock.
- [ ] **Step 1: Failing tests** (a recording formatter and in-memory sinks):
  - `TestResolve_hierarchy`: loggers `a` DEBUG, `a.b` ERROR, root WARN: `a`→DEBUG, `a.b`→ERROR,
    `a.b.c`→ERROR, `a.bc`→DEBUG, `b`→WARN, ""→WARN.
  - `TestRoute_additivity`: `a` with appender A (additive), `a.b` with appender B
    (`additive: false`), root R: `a.b.c` goes to B only; `a.x` to A and R; `z` to R.
  - `TestRoute_sameConsoleTwice`: as captured in Task 1 (Review Focus 5).
  - `TestAppender_threshold`: root DEBUG, appender threshold WARN: INFO dropped, WARN written.
  - `TestLevels_offAndAll`: root OFF writes nothing (even ERROR); a logger at ALL under root OFF
    writes TRACE.
  - `TestEnabled_nameFromRecord` (Review Focus 2).
  - `TestNewHandler_fileAppender`: error naming the path; `TestClose`: stdout not closed.
- [ ] **Step 2:** `go test ./internal/logging -run 'Resolve|Route|Appender|Levels|Enabled|NewHandler|Close'`: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command: PASS; `go test -race -count=10 ./internal/logging`.
- [ ] **Step 5: Commit** (`go/logging: routing handler with logback semantics (CFG-11)`).

### Task 4: The placeholder formatter and the switch-over

**Files:**
- Create: `go/internal/logging/text.go`, test `text_test.go`.
- Modify: `go/internal/config/startup.go`, `go/internal/config/logging.go` (remove `NewLogger`,
  `EffectiveLevel`), `go/internal/logging/guard_test.go` (`allowedRoots`), `cmd/reaper` if it
  builds loggers.

**Interfaces:**
- Produces: unexported `textFormatter` (every appender uses it until CFG-12, whatever its
  `LogFormat`): formats the merged record with a `slog.TextHandler` (`Level: LevelAll`, no
  `ReplaceAttr`) into a buffer, so the bytes are slog's own. `config.Startup` builds the root
  logger as `slog.New(h)` from `logging.NewHandler(cfg.Logging, logOut, logOut)` and keeps its
  signature (`Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, error)`); the
  closer is dropped until CFG-13 needs it (say so in a comment and a forward note).
- [ ] **Step 1: Failing test** `TestPlaceholder_matchesTextHandler`: the same sequence of calls
  (plain, attrs, `With`, `WithGroup`, nested groups, an empty group, `slog.Group` values, every
  level, the `logger` attribute from `With`, a fixed time via a handler-level record) through
  `slog.New(slog.NewTextHandler(&a, &slog.HandlerOptions{Level: max(root, threshold)}))` (today's
  `NewLogger`) and through `slog.New(NewHandler(<env-mode config>))` gives identical bytes, for
  root INFO / threshold INFO, root DEBUG / threshold WARN, root OFF.
- [ ] **Step 2:** `TestPlaceholder_concurrent`: 50 goroutines × 200 records; every output line
  parses as one record (Review Focus 4); `-race -count=10`.
- [ ] **Step 3:** Implement; switch `Startup`; remove `NewLogger` and `EffectiveLevel`; update
  `allowedRoots`.
- [ ] **Step 4:** `go test ./...`: PASS, with `cmd/reaper`'s and `internal/config`'s log
  assertions unchanged.
- [ ] **Step 5: Commit** (`go/config: log through logging.NewHandler (CFG-11)`).

### Task 5: `decodeLogging`

**Files:**
- Create: `go/internal/config/logging_keys.go`, test `logging_keys_test.go`.
- Modify: `go/internal/config/yaml_config.go` (remove the stub; `javaDefaults` uses
  `logging.DefaultConfig()`).

**Interfaces:**
- Consumes: CFG-05's decoder helpers; Task 2's types.
- Produces: `decodeLogging(d *decoder, n *yamldoc.Node, cfg *Config)`.
- [ ] **Step 1: Failing tests:** the `logging-*` rows of `TestFromYAML_captures` (Task 1's
  captures); `TestDecodeLogging_classification`: one row per field of Task 1's table with its
  outcome (accepted into which field, warned with which path, refused with which path), so the
  table and the code cannot drift.
- [ ] **Step 2:** `go test ./internal/config -run 'FromYAML_captures|DecodeLogging'`: FAIL.
- [ ] **Step 3:** Implement. Loggers keep document order in `Config.Loggers`; a logger given as
  a level string is `LoggerConfig{Level, Additive: true}`. File appender fields are decoded and
  checked against their annotations (`@NotNull`, `@Min`, sizes); the `@ValidationMethod`
  combinations (`%i` needs `maxFileSize`, ...) are CFG-13's: leave a `// CFG-13:` comment where
  they go and a forward note.
- [ ] **Step 4:** Same command: PASS. Extend `FuzzFromYAML`'s seeds with three `logging` cases.
- [ ] **Step 5: Commit** (`go/config: decode the logging block (CFG-11)`).

### Task 6: Docs, notes, self-review

- [ ] **Step 1:** `go/docs/configuration.md`: the `logging` section, one row per 5.0.2 field
  with its outcome, as the `server` section does. Say that `logFormat` and file appenders take
  effect with CFG-12 and CFG-13 (file mode is not on yet).
- [ ] **Step 2:** Forward notes ("Note from CFG-11") in CFG-12 (the `Formatter` contract, the
  merged record, `textFormatter` to replace, `DefaultLogFormat`, the env-mode `LogFormat` ""),
  CFG-13 (the `file` error to replace, the `@ValidationMethod`s left, the closer `Startup`
  drops), CFG-14 (request-log appenders reuse `Appender`), CFG-15 (env mode still ignores
  `REAPER_LOGGING_LOGGERS` and the format; where the env-only `Loggers` went).
- [ ] **Step 3:** `cd go && make lint test build`: green. Mutation on the new files ≥ 90 %.
- [ ] **Step 4:** Self-review against the ticket's acceptance criteria ("startup log in Docker
  mode unchanged, byte for byte": name the test that proves it) and the Review Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-11 logging keys and notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java, every field's classification
that was a judgment call, what the routing capture showed, and notes for later tickets.

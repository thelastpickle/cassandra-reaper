# CFG-11: Logging configuration and the routing handler

**Estimate:** 2d · **Depends on:** CFG-01, CFG-09 · **Spec:** Logging (`logging.level`, `logging.loggers`, appenders, defaults)

## Why
Today Go has one level and one console output. Java's logging block gives levels per logger,
appenders per logger with additivity, and a threshold per appender.

## Scope
- Types in `internal/logging`. `config.Config.Logging` becomes a `logging.Config`;
  `internal/config` imports `internal/logging`, never the reverse.
  - `Config{Level slog.Level; Loggers []LoggerConfig; Appenders []Appender}`.
  - `LoggerConfig{Name string; Level slog.Level; Additive bool /* default true */; Appenders []Appender}`.
  - `Appender{Type string /* "console" | "file" */; Threshold slog.Level; LogFormat string; TimeZone *time.Location; Target string /* "stdout" | "stderr" */; File *FileAppender}`.
  - `FileAppender{CurrentLogFilename string; Archive bool; ArchivedLogFilenamePattern string; ArchivedFileCount int; MaxFileSize int64; TotalSizeCap int64}`.
- Logback levels `ALL`, `TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`, `OFF` map to slog levels,
  with TRACE below DEBUG and OFF above everything. Extend `ParseLevel`.
- `decodeLogging` in `internal/config/logging_keys.go`, called by `FromYAML`:
  - a `loggers:` entry is either a level string or an object with `level`, `additive` and
    `appenders`;
  - `console` and `file` appenders are decoded;
  - `syslog`, `tcp`, `udp` and any other type are refused;
  - enumerate `DefaultLoggingFactory`, `AbstractAppenderFactory`,
    `AbstractOutputStreamAppenderFactory`, `ConsoleAppenderFactory` and `FileAppenderFactory` at
    Dropwizard 5.0.2, and classify each field under the spec's rule (async keys such as
    `queueSize`, `discardingThreshold` and `neverBlock` warn);
  - Dropwizard's validation constraints, with captured messages.
- Defaults with no `logging` block: Dropwizard 5.0.2's, meaning level INFO and one console
  appender to stdout in UTC with the default `logFormat`. Copy the exact string from the 5.0.2
  source into a constant.
- `logging.NewHandler(cfg Config, stdout, stderr io.Writer) (slog.Handler, io.Closer, error)`
  routes records by the `LoggerAttr` name, with logback's semantics:
  - the effective level is the level of the nearest configured ancestor (by dotted prefix:
    `a.b` covers `a.b.c` but not `a.bc`), otherwise the root level;
  - a record goes to its logger's appenders and those of each ancestor, stopping after the
    first one with `additive: false`, and otherwise ending with the root appenders;
  - each appender drops records below its threshold.
- Formatting goes through `type Formatter interface{ Format(r slog.Record, logger string) []byte }`.
  This ticket ships a placeholder formatter that keeps today's text output. CFG-12 replaces it.
  Sinks go through `type Sink interface{ io.WriteCloser }`: this ticket ships console. CFG-13
  adds file.
- Replace `config.NewLogger` and `EffectiveLevel` with `logging.NewHandler`. The old env loader
  fills `logging.Config` from `REAPER_LOGGING_ROOT_LEVEL` and the console threshold, and keeps
  ignoring loggers and format until CFG-15.

## Tests
- Hierarchy table (`a`, `a.b`, `a.bc`, root).
- Additivity on and off.
- Appender thresholds.
- Per-logger appenders.
- `OFF` and `ALL`.
- Decoding of every key, with refusals and warnings and their paths.

## Acceptance criteria
- The startup log in Docker mode is unchanged by this ticket, byte for byte.

## Note from CFG-01

- **Paths use Jackson's form, with a dot before an index:** `server.applicationConnectors.[0].port`.
  Messages and tests use that form, not `[0]` without the dot.
- **Null is not always absent.** A primitive setter (`int`, `boolean`, `double`) turns an explicit
  null, `""` or `"null"` into 0 or false, and the key then passes `@NotNull`. A wrapper setter
  leaves the field null, so the getter default applies. An explicit null also replaces a
  field-initializer default with null. Tell the cases apart with `n != nil` alongside `present`.
- **Enums are case-insensitive** (`parallel`): read them with `Str()` and match by name.
- **Java reports the first error in document order.** Calling `CheckKeys` before reading values
  can report an unknown key where Java reports an earlier type error. The file is refused either
  way.
- **More captures:** `internal/config/yamldoc/testdata/jackson/Capture.java` probes getters by path
  (`@level` gives a logback level). Run `./cases.sh .`, then `./capture.sh <jar>`.
- **Polymorphic lists:** a missing or unknown `type` fails at the item's path
  (`server.applicationConnectors.[0]`). Each type then has its own key set.
- **Dropwizard durations and sizes must be text.** A bare `10` is refused. Duration units are
  case-sensitive; size units are not.
- **`logging.loggers` values** are a level or a logger object: walk `Entries()`, not
  `StringMap()`. `Level()` follows Dropwizard: unquoted `off` is OFF, `on` is TRACE, and an unknown
  name is INFO without error. `logging.loggers: ~` fails binding in Java.

## Note from CFG-09

- `logging.For` adds `logger` with `.With`, before any group. The routing handler sees it in
  `WithAttrs` at the top level, and it can also come as a record attribute. An attribute added
  after `WithGroup` is not the logger name; `loggingtest.Checker`'s `WithAttrs`/`WithGroup`
  shows how to track that.
- `For` resolves `slog.Default()` at each call, and the guard refuses a package-level
  `logging.For`, so `slog.SetDefault` at startup takes effect everywhere.
- `SegmentGenerator.Logger`, when injected, is used as given; no production code sets it.

## Note from CFG-05

- **Hook:** `decodeLogging(d *decoder, n *yamldoc.Node, cfg *Config)` is a stub that accepts any
  content. It sets Dropwizard's defaults: level INFO, and console threshold **ALL** (from
  Dropwizard's source, not INFO).
- The decoder helpers are the same as for CFG-07: see that ticket's note from CFG-05.
- **Path forms:** Bean Validation paths print as `a[0].b`; Jackson's decode errors as `a.[0].b`.

## Note from CFG-10

- **One `logger` per record.** Every record of the module carries exactly one top-level
  `logger` attribute (the `cmd/reaper` app test `TestServer_everyRecordNamed` checks every line
  from startup to shutdown). Components take the root logger, unnamed, and name each part with
  `logging.Named(base, name)` (nil base: `logging.For`). The routing handler can rely on a
  single name.
- **Go-only names** (see `internal/logging/doc.go`): `http.request` for the API's "HTTP request"
  debug line, `org.eclipse.jetty.server.Server` for net/http's error log and "HTTP server
  stopped", `org.eclipse.jetty.server.AbstractConnector` for "Started ... connector",
  `io.dropwizard.jersey.errors.LoggingExceptionMapper` for "Error handling a request",
  `io.cassandrareaper.ReaperApplication` for `config.Startup`'s warnings (logged before
  `slog.SetDefault`, on the logger `Startup` builds).
- **The guard's only production root** is `config.NewLogger`'s `slog.New`, allowed by the exact
  entry `internal/config/logging.go:NewLogger` in `allowedRoots`
  (`internal/logging/guard_test.go`). When CFG-11 replaces `NewLogger`, update that entry to the
  new root (and nothing else). The other entries are `internal/logging`'s own implementation.
- `loggingtest.Recorder` records each record's level, message and logger names, for tests that
  assert on names.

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

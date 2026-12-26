# CFG-13: File appender with rotation

**Estimate:** 2d · **Depends on:** CFG-11 · **Spec:** Logging (appenders: `file`)

## Why
Java's shipped sample writes `/var/log/cassandra-reaper/reaper.log` and keeps 99 daily gzipped
archives. If Go did not write that file, the logs would be lost without warning.

## Scope
- A `file` sink in `internal/logging`, with no new dependency:
  - Open `CurrentLogFilename` in append mode. Create the parent directories, as logback does.
  - `archive: false`: no rotation.
  - `archive: true`:
    - a time-based rollover at the granularity of the `%d{…}` in
      `ArchivedLogFilenamePattern` (`%d` alone means daily);
    - size-and-time rollover when the pattern has `%i` and `MaxFileSize` is set;
    - compression by suffix: `.gz` with `compress/gzip`, `.zip` with `archive/zip`;
    - retention by `ArchivedFileCount`, and by `TotalSizeCap` when set;
    - rollover happens on the first write after the boundary, as in logback.
  - Dropwizard's validation of these fields: required combinations, such as `%i` requiring
    `maxFileSize`, with captured messages.
- Safe for concurrent writers. `Close` flushes on shutdown.
- An injectable clock for tests.

## Tests
With a fake clock and a temp directory:
- daily rollover;
- size rollover with `%i`;
- gzip and zip archives that are readable afterwards;
- retention deleting the oldest archives;
- `archive: false` never rotating;
- writes from many goroutines (`-race -count=10`).

## Acceptance criteria
- Java's packaged sample's file appender (`src/packaging/resource/cassandra-reaper.yaml`)
  produces `reaper.log` and `reaper-<date>.log.gz` archives with Java's names.

## Note from CFG-11

- **The error to replace.** `builder.appenders` in `internal/logging/handler.go` returns
  `<path>: file appenders are not supported yet (CFG-13 adds them)` for `Type == "file"`, with the
  path `logging.appenders.[i]` or `logging.loggers.<name>.appenders.[i]`. Build a file `Sink`
  there (one per distinct `CurrentLogFilename`, so two appenders on one file share a lock) and
  add it to `core.sinks`, which the `io.Closer` closes.
- **The closer.** `config.Startup` drops `NewHandler`'s `io.Closer` (console sinks never close
  stdout or stderr). File sinks need it closed at shutdown: return it from `Startup` or keep it
  where `cmd/reaper` stops the server.
- **Validation done.** `decodeLogging` already ports `FileAppenderFactory`'s five
  `@ValidationMethod`s (with Java's messages, captured in `logging-file-*`), `@Min(0)` on
  `archivedFileCount`, `@MinDataSize(1)` on `bufferSize`, and refuses `bufferSize: ~` (Java's
  build dereferences it). `FileAppender.MaxFileSize` and `TotalSizeCap` are 0 when absent.
- **Not validated: file appenders under `loggers`.** Dropwizard binds logger objects at startup
  without Bean Validation, so a logger's file appender with `archive: true` and no pattern loads,
  and Java then fails in logback (`The FileNamePattern option must be set before using
  TimeBasedRollingPolicy`). Decide what Go does with such an appender when it builds it.
- `bufferSize` and `immediateFlush` are warned as performance keys; revisit if the file sink
  buffers.

## Note from CFG-12

- `builder.appenders` returns the file-appender error before it builds the appender's
  formatter. When it builds file sinks, call `b.format(a)` for file appenders too: a formatter
  error is returned as `<appender path>.logFormat: <error>`. Formatters are shared by
  (`LogFormat`, zone) across console and file appenders; `config.decodeAppender` already refuses a
  bad `logFormat` for both types.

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

# CFG-16: `reaper server <file>` and `reaper schema-migration <file>`

**Estimate:** 1.5d · **Depends on:** CFG-06, CFG-08, CFG-13, CFG-14, CFG-15 · **Spec:** Commands

## Why
This turns on file mode. It comes last because the anti-goals forbid ignoring a setting that
changes behavior, so every key family must be honored before files are accepted.

## Scope
- `cmd/reaper`:
  - `server <file>` runs the server, and `schema-migration <file>` migrates and exits 0, as in
    Java.
  - Without a file argument, both commands behave as today.
  - Extra arguments are a usage error (exit 2).
  - A missing or unreadable file exits 1 and names the path.
  - Update the usage text.
- `config.StartupFile(path string, environ []string, stdout, stderr io.Writer)`, or `Startup`
  with a source argument (the plan decides): read → `Substitute` with the process environment →
  `yamldoc.Parse` → `FromYAML` → `Validate` → handler.
- In file mode, warnings and errors name YAML paths, `IgnoredVarWarnings` does not run, and
  `REAPER_*` variables count only through `${…}`.
- Startup logs `Reading configuration from <path>`.

## Tests
- `main_test`: each command with and without a file, a missing file, and extra arguments.
- `binary_test`: the built binary starts from a file and serves `/ping`.
- A file that references `${REAPER_AUTH_PASSWORD}` logs in with that password.

## Acceptance criteria
- Java's packaged `cassandra-reaper-memory.yaml`, with `persistenceStoragePath` added, starts
  the Go server.

## Note from CFG-02

- **An empty variable stays empty.** A variable set to `""` does not fall back to its default:
  `${REAPER_X:-def}` gives `""`, so in YAML `k: ${REAPER_X:-def}` becomes `k: `, which is null.
- **Values go in verbatim, then the second pass substitutes them again.** `$` in a value stays
  (`p$$q`). A value of `$${A}` reaches the second pass as `${A}` and is filled in.
- **A variable name runs to the first `}`.** `${A:-${B}}` works only because of the second pass.
  `${A:-${UNSET}}` gives `alpha}`.
- **Substitution ignores YAML.** It runs inside comments, quotes and keys, so an undefined `${X}`
  in a comment is an error.
- **Reading a file:** call `config.DecodeSource(bytes)` (JDK 17's UTF-8 decoding: malformed input
  becomes U+FFFD the way Java splits it, and a BOM is kept), then
  `config.Substitute(text, os.LookupEnv)`.
- **Errors:** an undefined variable is a `*config.SubstitutionError{Name}` with Java's message,
  `Cannot resolve variable 'NAME' (enableSubstitutionInVariables=false).`. A cycle gives
  `Infinite loop in property interpolation: A->B`, which is Java's message without the text, a
  deliberate deviation. Check how Dropwizard's `BaseConfigurationFactory` and the `server` command
  wrap these messages before printing them.

## Note from CFG-05

- **Warnings:** `Warning.Var` holds the YAML path; the message is
  `<path> is set but ignored by Go Reaper (<reason>)`.
- **Refusals** are `*StartupError` with `Var` set to the YAML path. `Validate`'s messages still
  name `REAPER_*` variables: map them in env mode, and rename them in file mode.
- **`ValidationError.Error()`** prints `  * <path> <msg>` lines without Dropwizard's header. The
  caller adds `<file> has an error:` (one violation) or `<file> has the following errors:`
  (several).
- **Unstable text:** Jackson's "Did you mean" list changes order between runs, so never compare it.

## Note from CFG-06

- **`clusterTimeoutInDays: 0` (or `~`)** gives the facade's fallback of 7 in Go, where Java uses a
  zero-day timeout. A deviation visible only in file mode: list it with the file-mode release
  notes. `TestClusterFacade_clusterTimeoutInDays` pins it.
- `repairThreadCount`, `segmentCount` (debug line only) and
  `autoScheduling.subrangeIncrementalRepair` now take effect from `Config`; nothing else to wire.

## Note from CFG-13

- **Closer.** File mode's `Startup` returns the log files' closer; `cmd/reaper` already defers it
  (`closeLogs`) after the shutdown's last line, in the server and schema-migration commands.
  Keep it last for any new command.
- **The packaged sample** writes `/var/log/cassandra-reaper/reaper.log`. Go creates the missing
  directories, as logback does, but refuses to start when it cannot open the file (Java starts
  and silently drops the file appender's lines). The packages and the docs must create the
  directory or say so; list it in the file-mode release notes.
- **System zone.** A `%d` without a zone in `archivedLogFilenamePattern` names (and rolls)
  archives in the system zone, `time.Local` when `NewHandler` runs. `cmd/reaper`'s `startup` sets
  `time.Local = UTC` *before* `config.Startup`, so Go names archives in UTC, where Java uses the
  JVM's zone (the machine's). Same issue as CFG-12's `[%d]` note: decide once for both (read the
  zone before setting UTC, or document UTC).
- **Deviations to list:** see `go/docs/configuration.md`, "Log files" (the fixed window's size
  check, refusals where logback's appender never starts, a logger's file appender validated).

## Note from CFG-14

- **Release note: file mode logs every request to the console by default.** A file without
  `server.requestLog` (absent, `~` or `{}`) gets Dropwizard's default, one console appender, as
  in Java: one logback-access line per request on stdout. `appenders: []` turns it off. List it in
  the file-mode release notes, with the deviations in `go/docs/configuration.md` ("`requestLog`":
  Go refuses a custom logback-access `logFormat`, a short zone ID and a `classic` uri filter;
  writes synchronously; prints no logback status lines).
- `startup` returns the request log; `runServer` passes it to `api.New`; the schema-migration
  command ignores it (Java's command starts no server). Add a file-mode test that a request-log
  file appender gets a line per request through `runServer` (the acceptance criterion is checked
  in `internal/api`'s `TestRequestLog_fileAppender` only, through `api.New`).
- A request-log file appender and a logging one on the same file share one sink (same
  `filepath.Clean` key, equal settings), as CFG-13's note asks.
- The JWT in an `access_token` query parameter is logged with the query, as in Java (Review
  Focus 5: no Reaper endpoint takes a password in a query string; `/login` reads the form body).

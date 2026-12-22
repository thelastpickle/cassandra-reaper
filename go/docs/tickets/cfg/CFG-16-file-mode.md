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

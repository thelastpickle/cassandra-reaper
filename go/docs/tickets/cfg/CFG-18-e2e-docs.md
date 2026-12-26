# CFG-18: End-to-end behavior and documentation

**Estimate:** 1.5d · **Depends on:** CFG-16, CFG-17 · **Spec:** Verification ("Behavior"), Goals

## Why
Unit tests prove the pieces. This ticket proves the running binary honors a config file, and
leaves operators a complete reference.

## Scope
- In-process tests in `cmd/reaper`, each starting the server from a temp config file:
  - two application connectors (http and https from file settings) answer;
  - `bindHost` is honored;
  - a `users:` list of three users with different roles logs in, and each role reaches only its
    endpoints;
  - a per-logger `DEBUG` level shows that logger's debug lines and no others;
  - a file appender writes, and rotates under a fake clock.
- Image smoke (`internal/tools/imagecheck/smoke.sh`): a file mounted at
  `/etc/cassandra-reaper/cassandra-reaper.yml` is honored in Docker mode.
- Docs:
  - finish `go/docs/configuration.md` (every key: supported, warned or refused, and why; the
    `%t` choice; commands);
  - README: running with a config file;
  - release notes for the epic.

## Acceptance criteria
- All of the above is green in CI.
- `configuration.md` has a row for every key enumerated in CFG-05, CFG-07 and CFG-11.

## Note from CFG-08

- e2e from a file: several application and admin connectors (each serving, port clashes failing
  the startup with the address), an https connector with `needClientAuth`/`wantClientAuth`,
  `certAlias`, and a JKS and a PKCS12 key store. `internal/api/testdata/connectors` holds the
  Java captures (configs, stores, outcomes) to reuse.
- Release notes: a PKCS12 key store holding several keys is refused (Java serves it); Go has no
  SNI host check (`disableSniHostCheck: false` serves what Jetty answers 400).

## Note from CFG-13

- Add an e2e case for log files: run the server with the packaged sample's `logging` block
  pointed at a writable directory, check `reaper.log` fills, and that stopping the server leaves
  it complete (the closer runs after the shutdown lines). A rollover cannot be forced from
  outside without waiting a period; `%d{yyyy-MM-dd_HH-mm}` (minutely) with a short run shows one.
- The unit-level oracle is `internal/logging/testdata/rolling` (`capture.sh`, master
  `86623305`); re-run it if logback or Dropwizard moves on `master`.

## Note from CFG-04

- The `image-equivalence` job of `go.yml` (`make image-equivalence`) runs on pull requests and
  is documented in the README's "CI gates". It needs no `go-e2e.yml` run. Its cases cover the
  rendered config only; the image smoke with a mounted template (this ticket) is still the only
  check that the Go image reads `/etc/cassandra-reaper/cassandra-reaper.yml`.
- `internal/config/imagetest` runs the Java scripts in the pinned `bash:5` image
  (`imagetest.Image`); reuse it for any e2e check that needs the Java image's rendered file.

## Note from CFG-14

- **e2e check of the access line.** Start Go Reaper from a file with a console (or file)
  request-log appender, make a few requests (an application one with a query, a 404, an admin
  `/healthcheck`), and check each line against the logback-access format of
  `internal/api/testdata/requestlog/access-utc.log` (times aside). Also check that the Docker
  image (`appenders: []`) writes none.
- The captures (`internal/api/testdata/requestlog`, `run.sh`, `requests.sh`) record Java's
  lines; two Go answers differ outside the request log (`apiDifferences` in
  `internal/api/request_log_test.go`): `/healthcheck`'s timestamps print the JVM's zone
  (`+01:00` in the captures) where Go prints `Z`, and `GET /x/../ping` gets Go's ServeMux 307
  where Jetty answers 404. Decide whether either matters for the docs.

## Note from CFG-15

Docker-mode checks worth an e2e case, now that Docker mode reads the image template:

- **Java log format.** Reaper's container log is in the image's pattern
  (`%-6level [%d] [%t] %logger{5} - %msg %n`, UTC). `e2e/logcheck.go` and
  `e2e/operator/check.sh` read both formats (continuation lines belong to the record before);
  check one line of each of a few loggers byte-for-byte against the Java image's, and that
  `REAPER_LOGGING_LOGGERS` raises one logger to DEBUG.
- **TLS suites.** With `REAPER_SERVER_TLS_ENABLE=true`, the app port negotiates the
  `jetty-default` suites of `internal/api/testdata/connectors/docker-tls-suites.txt` (unit-tested
  by `TestConnectorTLSConfig_dockerSuites`); an e2e handshake against the image with one
  `*_CBC_SHA` suite (refused) and one `*_CBC_SHA256` (accepted) would prove it end to end.
- **Option A changes worth a case:** `REAPER_ENABLE_CROSS_ORIGIN=yes` (CORS on),
  `REAPER_REPAIR_PARALLELISM=dc_parallel` (loads), `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`
  with `%highlight` (warned, default pattern, container starts), `JMX_ADDRESS_TRANSLATOR_TYPE`
  set (warned, starts), and `REAPER_STORAGE_TYPE=sqlite` with `REAPER_MEMORY_STORAGE_DIRECTORY`
  (the database lands there).

## Note from CFG-16

- **Helpers:** `cmd/reaper` has `configFile(t, extra)` (a file Go starts on: ports 0 on
  127.0.0.1, storage in a temp dir; `extra` appended), `startServerFile(t, file, environ)`,
  `runBinary(t, args, env, ready)` and `freePort(t)`. Reuse them for the in-process and binary
  cases.
- **Commands:** `server <file>`, `schema-migration [<file>]`. `server` alone and extra file
  arguments exit 1 (as Java's Dropwizard does, `testdata/javacli`); `cassandra-reaper x` ignores `x`, as `entrypoint.sh` does (orchestrator fix, Docker mode unchanged).
- **System zone (decided in CFG-16, both modes):** `%d` without a zone, archive names and
  `timeZone: system` use the host's zone (read before `time.Local` is forced to UTC). An e2e or
  image case with `TZ` set shows it; the docs and release notes already say so.
- **Docs left to finish:** `configuration.md` has "Commands and file mode" (commands, error form,
  `${…}` only, relative paths, system zone); README has one paragraph on running with a file,
  to complete; release notes have a "Configuration (file mode)" section.
- **Packaged sample:** needs `REAPER_READ_USER`/`REAPER_READ_USER_PASSWORD` set (comment
  substitution, as in Java), `persistenceStoragePath`, `httpManagement.enabled: true` and a
  creatable log directory; `TestServer_javaPackagedMemorySample` does it in-process.

## Note from CFG-17

- **Java's samples:** all 18 (`internal/config/testdata/java-samples`, master `86623305`) read in
  Go as `check` reads them in Java; the two Java refuses (unknown keys) print Java's message.
  None starts in Go as shipped: Cassandra storage, JMX (`httpManagement.enabled` false),
  `EACH`/`SIDECAR`, and `persistenceStoragePath` absent or `""` (the last is refused by Java's
  storage init, not by `check`). `configuration.md` has the per-file table ("Java's sample
  files"); the release notes can point to it.
- **`check` configures logging**: Java's `check` on `test/cassandra-reaper-https-at.yaml` creates
  `/tmp/log/reaper.log`; Go has no `check` command (out of the epic's scope), and its read
  touches no file (`TestJavaSamples_readLeavesNoFile`).
- An e2e case on a packaged sample needs the four `REAPER_AUTH_*`/`REAPER_READ_*` variables, a
  `persistenceStoragePath`, `httpManagement.enabled: true` and a creatable log directory, as
  `TestServer_javaPackagedMemorySample` does (CFG-16).

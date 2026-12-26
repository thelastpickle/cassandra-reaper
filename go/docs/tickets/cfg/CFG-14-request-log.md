# CFG-14: Request log

**Estimate:** 1d · **Depends on:** CFG-08, CFG-13 · **Spec:** "What each key does" (`server.requestLog.appenders`)

## Why
Some installs keep an access log of the API. CFG-07 refuses non-empty request-log appenders
until this ticket lands.

## Scope
- `server.requestLog.appenders`: `console` and `file`, reusing CFG-11's sinks and CFG-13's
  rotation. Decode it in `server_keys.go`, replacing CFG-07's refusal.
- Line format: Dropwizard 5.0.2's default request-log format. Capture it from the master jar run
  with a console request-log appender. A custom request-log `logFormat` is refused (spec).
- Which requests are logged (application connectors, admin connectors, or both) follows the
  capture.
- An `api` middleware records method, URI, protocol, status, bytes, duration, remote address,
  the authenticated user, `Referer` and `User-Agent`.

## Tests
- With a fixed clock, a request's line equals the captured Java line, field for field.
- The file appender writes and rotates.

## Acceptance criteria
- A file with a request-log file appender starts, and writes one line per request.

## Note from CFG-07

- **Refusals to replace:** `server.requestLog.appenders` ("request log appenders are not supported
  yet"), and an enabled `external` request log at `server.requestLog`.
- **Absent block:** when `requestLog` is absent, null or `{}`, Java still logs requests to the
  console (logback-access with a console appender). Go accepts that today and logs nothing.
- **`RequestLogFactory` types:**
  - `logback-access` has `appenders`.
  - `classic` has `appenders` and `timeZone`.
  - `external` has `enabled`.
  - An unknown type falls back to `logback-access`; a null `type` is an unknown field.
- **Not checked yet:** appender content (two `yamlDeviations` in the capture test refuse first).

## Note from CFG-10

- `http.request` is already the logger of the Go-only "HTTP request" debug line that
  `internal/api`'s `loggingMiddleware` logs for every request (`requestLogger` in
  `internal/api/middleware.go`). CFG-14 decides whether the request log replaces that line or
  takes another logger, so that `loggers: {http.request: ...}` still means what it means in Java.

## Note from CFG-11

- Request-log appenders can reuse `logging.Appender` and `config.decodeAppender` (console and
  file, `AbstractAppenderFactory`'s keys, the refused types). The request log's own
  `FilterFactory` is the `uri` filter (`UriFilterFactory{uris}`): `filterShape` in
  `logging_keys.go` already binds it; the logging block refuses filters, the request log may
  support them.
- Its layout is logback-access's, not `DropwizardLayout`: `DefaultLogFormat` does not apply.

## Note from CFG-08

- `api.Server` has one `http.Server` for the application chain and one for the admin chain;
  each serves every connector of its list (`Serve` per listener). The chains are built once in
  `api.New` (`s.appHandler`, `s.adminHandler`): the request log hooks into
  `loggingMiddleware` there and covers every connector of the list. Java logs requests of both
  the application and the admin connectors.

## Note from CFG-12

- `logging.ParsePattern` is logback-classic's converter map (`%level`, `%logger`, `%msg`, ...).
  A request log's pattern is logback-access's (`%h`, `%l`, `%u`, `%t{...}` as a date, `%r`, `%s`,
  `%b`), so `ParsePattern` cannot print it; since a custom request-log `logFormat` is refused,
  the default line is printed by code. What is reusable from `internal/logging/pattern.go` and
  `pattern_date.go`: the logback-core tokenizer (`tokenize`, `tokenizeOption`, `parseFormatInfo`)
  and the `java.time` date printing (`newDateFormat`, `javaZoneID`), unexported.
- `config.decodeAppender` now calls `ParsePattern` on every appender's `logFormat` (absent: the
  default). If request-log appenders are decoded with it, skip that check for them, or a
  request-log appender with an access pattern is refused for the wrong reason.

## Note from CFG-13

- **File sinks.** `builder.fileSink(a, at)` in `internal/logging/handler.go` opens a file appender's
  file (`newFileSink`, `file.go`) and shares one sink per file: the key is
  `filepath.Clean(currentLogFilename)`, else `"pattern " + archivedLogFilenamePattern`, and two
  appenders of one file must have equal `FileAppender` settings. A request-log file appender
  should go through the same code (and, if the request log has its own handler, the same
  builder or the same key map), so that an application and a request log on one file share a
  lock instead of rolling the file twice.
- `newFileSink` runs `FileAppenderFactory`'s five validation methods itself (`validateFile`),
  with Dropwizard's messages; it reports rollover failures through a `report func(string)`
  (the handler's stderr console sink).
- The rotation captures (`internal/logging/testdata/rolling`, `Rolling.java`) apply unchanged:
  logback-access's file appender is the same `FileAppenderFactory`.

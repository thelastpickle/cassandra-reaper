# CFG-14 Request log Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `server.requestLog` works as in Dropwizard 5.0.2: its console and file appenders get
one line per HTTP request, in the captured Java format, from every application and admin
connector; an absent block logs to the console as Java does; `appenders: []` (the image's) logs
nothing.

**Architecture:** `config.Server` gains `RequestLog` (type, zone, `[]logging.Appender`, URI
filters), decoded by `decodeRequestLog` with `decodeAppender` (CFG-11), replacing CFG-07's
refusals. `internal/logging` gets
`NewHandlers(cfg Config, requestLog RequestLogConfig, stdout, stderr io.Writer) (slog.Handler, *RequestLog, io.Closer, error)`,
which runs one `builder` for both, so a request-log file appender and an application appender
on the same file share CFG-13's sink (`builder.fileSink`, same key and equal-settings rule);
`NewHandler` stays, as `NewHandlers` with a disabled request log. `*RequestLog` (nil when
disabled) formats access events, not `slog.Record`s. `config.Startup` becomes
`(*Config, *slog.Logger, *logging.RequestLog, io.Closer, error)`; update `cmd/reaper` and the
ledger's shared-names rows (`Startup`, `NewHandlers`, `RequestLog`, `RequestLogConfig`). `internal/api`'s middleware (hooked where
`loggingMiddleware` is, in `api.New`, for the application chain and the admin chain alike) builds
one access event per request after the response and hands it to the request log.

**Tech Stack:** Go stdlib (`net/http`, `log/slog`, `time`). Java oracle: the master jar
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`), run as a server with memory storage on ports 18080/18081 and a config in the
scratchpad; stop it with `pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`. Sources:
dropwizard-request-logging 5.0.2 in `/private/tmp/claude-501/s/742683860893/scratchpad/dwrl`,
logback-access in the jar (`mvn dependency:get` its sources into the scratchpad if needed).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("What each key does",
`server.requestLog.appenders`), ticket `go/docs/tickets/cfg/CFG-14-request-log.md` (notes from
CFG-07, 08, 10, 11, 12 and 13 are binding), ledger `go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- **Docker mode does not change.** The image template sets `requestLog: appenders: []`, so no
  request log is built; env mode has no request log either. `cmd/reaper`'s log tests pass
  unchanged.
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.** Ticket text the captures contradict is reported, and the capture is followed.
- CFG-12 note: `decodeAppender` runs `logging.ParsePattern` on every appender's `logFormat`.
  Request-log appenders of type `logback-access` have logback-access patterns, which
  `ParsePattern` cannot read: skip that check for them (a custom `logFormat` is refused anyway,
  below). For `classic`, the appender's layout is a classic one: keep the check.
- Spec: a custom request-log `logFormat` is refused (at its path, message naming the key).
  `server.type: simple` stays refused (CFG-07).
- No new module. `make lint test build` green in `go/`, formatted with
  `GOTOOLCHAIN=go1.26.12 go fmt ./...`; `git status --ignored` before each commit. Mutation ≥
  90 % on `internal/logging`, `internal/config` and `internal/api`.
- Commit prefix `go/api:`, `go/logging:`, `go/config:` or `go/docs:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-14-request-log`. Do not merge or push.
- Reuse existing test helpers in `internal/api`, `internal/logging`, `internal/config`
  (`grep -h '^func \|^type \|^var ' <pkg>/*_test.go` first); never redeclare one.

## Facts settled from the sources (Task 1's captures win)

1. **`logback-access`** (the default type, `LogbackAccessRequestLogFactory`): its layout is
   `LogbackAccessRequestLayout`,
   `%h %l %u [%t{dd/MMM/yyyy:HH:mm:ss Z,<zone ID>}] "%r" %s %b "%i{Referer}" "%i{User-Agent}" %D`,
   with the appender's `timeZone` (default UTC). The appenders' default is one console appender
   (`isEnabled()` is `!appenders.isEmpty()`). Building it calls
   `getLogger("http.request").setAdditive(false)`.
2. **`classic`** (`LogbackClassicRequestLogFactory`): Jetty's `CustomRequestLog` with
   `ClassicLogFormat.pattern(timeZone)`,
   `%{client}a - %u %{dd/MMM/yyyy:HH:mm:ss Z|<zone>}t "%m %U %H" %s %O "%{Referer}i" "%{User-Agent}i" %{ms}T`,
   written as a logback-classic event of logger `http.request` (non-additive) through the
   appenders, so each appender's own classic layout (`DefaultLogFormat` unless `logFormat`)
   wraps the line. Use CFG-12's `ParsePattern` for that wrapping.
3. **Fields** (check each in the captures): `%h`/`%{client}a` the client IP (no reverse
   lookup); `%l` `-`; `%u` the authenticated user or `-` (find what Java's auth sets as remote
   user, if anything: Reaper's Shiro/JWT filters may leave it `-` even when logged in; follow the
   capture); `%r` `METHOD URI?query PROTOCOL`; `%s` the status; `%b` bytes of the body or `-` for
   0, `%O` bytes sent (headers included in Jetty: capture it); `%D`/`%{ms}T` elapsed
   milliseconds; `%i{...}` the header or `-`.
4. **Connectors.** Java logs requests from the application and the admin connectors (CFG-08
   note): confirm with the capture.
5. **`http.request` additivity.** When the request log is enabled, Java's `http.request` logger
   is non-additive. Go's Go-only "HTTP request" debug line (CFG-10, `requestLogger` in
   `internal/api/middleware.go`) is named `http.request`: give the routing the same
   non-additivity when the request log is enabled (a `logging.Config` way to mark a logger
   non-additive without setting its level, e.g. a `LoggerConfig` with a flag that keeps the
   inherited level: name it and add it to the ledger's shared names), so that the debug line
   stops reaching root's appenders exactly where Java's events of that logger would. When the
   request log is disabled (Docker), nothing changes.
6. **Filters.** The request log's `filterFactories` may hold `uri` filters
   (`UriFilterFactory{uris}`: a request whose URI equals one of `uris` is not logged; check the
   matching rule in the source). CFG-11's `filterShape` binds it: support it here; other filter
   types stay refused.
7. **Thresholds.** Access events have no level; Dropwizard uses a `NullLevelFilterFactory`, so
   an appender's `threshold` does nothing for logback-access: capture it, and warn on a
   non-default threshold if so.

## Review Focus

1. **Every field of one request** equals Java's for: `GET` with a query string, `POST` with a
   body, a 404, a 401 from the auth filter, a `HEAD`, a request with `Referer` and
   `User-Agent`, one without them, a logged-in user, IPv6 loopback (`[::1]`), the admin
   connector's `/healthcheck`, and HTTPS (`HTTP/1.1` vs `HTTP/2.0` in `%r`: check what Go's
   server negotiates against what Jetty does; Jetty without h2 configured answers `HTTP/1.1`, so
   Go must not offer h2 on these connectors if it does today: capture and report).
2. **Time**: `%t`'s zone from the appender's `timeZone`, `Z` as `+0000`, month names in
   English, a fixed clock in tests.
3. **The status and bytes** of a handler that panics (recovered by middleware), of a hijacked
   or streaming response, and of `http.ServeContent` ranges.
4. **No line is lost or torn** under concurrent requests (`-race -count=10`), and the request
   log never blocks a response on a slow sink longer than the application log does.
5. **Secrets**: the line holds the URI with its query; Java logs it as is. Do not redact (that
   would differ), but check that no Reaper endpoint takes a password in a query string; if one
   does, report it (do not change it here).

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/logging/access.go` | `AccessEvent`, the two access line formats, `NewRequestLog` |
| `go/internal/logging/handler.go` | the sink builder shared with `NewHandler`; non-additive marking |
| `go/internal/config/server_keys.go` | `decodeRequestLog` with real appenders and filters |
| `go/internal/config/config.go` | `Server.RequestLog` |
| `go/internal/api/middleware.go` | the access middleware on both chains |
| `go/internal/api/testdata/requestlog/` | Java captures |
| `go/docs/configuration.md` | the `requestLog` rows |

---

### Task 1: Java captures

- [ ] **Step 1: Read** `LogbackAccessRequestLogFactory`, `LogbackAccessRequestLayout`,
  `LogbackClassicRequestLogFactory`, `ClassicLogFormat`, `DropwizardSlf4jRequestLogWriter`,
  `UriFilterFactory`, and how Dropwizard's server factory attaches the request log
  (`AbstractServerFactory` in dropwizard-core: which handlers it wraps). Note disagreements with
  the facts above.
- [ ] **Step 2:** Run the jar with four configs in turn (console request log; `type: classic`
  with a console appender; `appenders` absent; `appenders: []`), each with `timeZone` UTC and
  one with `Europe/Paris`, and with `loggers: {http.request: DEBUG}` once. Drive Review Focus
  1's requests with `curl` (log in through the UI's login endpoint for the authenticated
  case). Keep stdout as `internal/api/testdata/requestlog/<name>.log`, with the exact curl
  commands in `requests.sh`. Also one `type: file` request-log appender, to check its file.
- [ ] **Step 3: Commit** (`go/api: Java captures for the request log (CFG-14)`), with the
  master commit in the message.

### Task 2: Decoding

- [ ] **Step 1: Failing tests:** replace the CFG-07 refusal rows in
  `TestDecodeServer_classification` (or its successor) and `yamlDeviations` with: appenders
  console and file accepted into `Server.RequestLog`; absent, null and `{}` give one default
  console appender; `appenders: []` disabled; custom `logFormat` refused at
  `server.requestLog.appenders.[0].logFormat`; `uri` filters accepted, others refused;
  `external` enabled still refused (Go cannot hand the log to Jetty's slf4j writer: refuse as
  today) unless the capture shows it is just `classic` through logger `http.request` with no
  appenders of its own; then support it that way. Add capture rows under
  `testdata/yaml/server-requestlog-*` with CFG-05's `cases.sh`.
- [ ] **Step 2:** FAIL; implement; PASS. Commit (`go/config: decode the request log (CFG-14)`).

### Task 3: The access line and the request log

- [ ] **Step 1: Failing tests:** `TestAccessLine_logbackAccess` and `TestAccessLine_classic`,
  field for field against Task 1's lines (fixed clock, fixed duration); `TestRequestLog_file`
  (CFG-13's file sink writes and rotates the request log); `TestRequestLog_sharedFile` (the same
  path as an application appender shares one sink); `TestHandler_nonAdditive` (fact 5).
- [ ] **Step 2:** FAIL; implement; PASS; `-race -count=10`. Request-log file appenders go
  through `builder.fileSink` (CFG-13 note); `TestFileSink_captures`' rotation captures apply.
  Commit (`go/logging: request log lines and appenders (CFG-14)`).

### Task 4: The middleware

- [ ] **Step 1: Failing tests** in `internal/api`: a server with a request log on a buffer gets
  one line per request on both chains, equal to the capture for each Review Focus 1 case (fixed
  clock); `appenders: []` writes nothing; a URI filter drops its URI; the existing
  `loggingMiddleware` debug line still logs when the request log is off and stops reaching root
  when it is on.
- [ ] **Step 2:** FAIL; implement (wrap the response writer once for status and bytes; keep
  `http.Flusher`/`http.Hijacker` working); PASS. Wire `cmd/reaper` to build the request log
  from `cfg.Server.RequestLog` and close it on shutdown with the logging closer.
- [ ] **Step 3: Commit** (`go/api: request log on every connector (CFG-14)`).

### Task 5: Docs, notes, self-review

- [ ] **Step 1:** `go/docs/configuration.md`: the `requestLog` rows (types, format, what Go
  prints for `%u`, filters, threshold).
- [ ] **Step 2:** Forward notes ("Note from CFG-14") in CFG-16 (file mode logs requests to the
  console when `requestLog` is absent, as Java does: list it in the release notes) and CFG-18
  (an e2e check of the access line).
- [ ] **Step 3:** `cd go && make lint test build`; mutation ≥ 90 %.
- [ ] **Step 4:** Self-review against the acceptance criterion and the Review Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-14 request log and notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java, the facts above the captures
corrected, judgment calls, notes for later tickets, mutation scores.

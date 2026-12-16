# RGO-35 HTTP servers, routing, errors, CORS, ping, health Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The `internal/api` HTTP skeleton: app and admin `http.Server`s (app optionally
HTTPS), Jersey-compatible path matching, Dropwizard-compatible error bodies, Jetty
`CrossOriginFilter` behavior, `/ping`, the admin `/healthcheck` and `/ping`, request logging and
panic recovery. Later tickets (RGO-36 to 42) register their handlers on it.

**Architecture:** `api.Server` owns two `http.ServeMux`es. The app chain is
recover → log → CORS (when enabled) → path normalisation → router (JSON 404/405, OPTIONS
auto-response). The admin chain is recover → log → mux. `HealthCheck` is a translation of
`ReaperHealthCheck`; ping and the admin health servlet read it. Behavior was captured from the
real Java server (Dropwizard 5.0.2, Jetty 12.1.10) into `internal/api/testdata/java/`, which
is committed with this plan; tests compare against those files.

**Tech Stack:** Go 1.26 stdlib (`net/http`, `log/slog`, `crypto/tls`); `internal/config`,
`internal/storage`, `internal/management/tlsstore` (server key and trust stores),
`internal/testutil` (FakeClock).

**Spec:** `go/docs/tickets/RGO-35-http-skeleton.md` (including "Note from RGO-02: server
TLS"); README "Porting rules" 2, 5, 6; design spec "Scope of the REST API", "Architecture".

Java sources: `resources/PingResource.java`, `resources/ReaperHealthCheck.java`,
`resources/RequestUtils.java`, `RequestUtilsTest.java`, `ReaperApplication.java` lines
211–231 (CORS filter, health check, ping), `src/main/docker/configure-server.sh`.
Dropwizard internals checked in the shaded jar: `LoggingExceptionMapper` (500 message
`There was an error processing your request. It has been logged (ID %016x).`, log line
`Error handling a request: %016x`), `ErrorMessage` (`code`, `message`), metrics-json
`HealthCheckModule` (field order `healthy`, `message`, `error`, `duration`, `timestamp`; error
object `type`, `message`, `stack`, `cause`).

Merged Go code to read first: `internal/config/config.go` (`Server`, `Connector`, `ServerTLS`,
`ServerTLSPassword`, `EnableCrossOrigin`), `internal/storage/storage.go`
(`IsStorageConnected`, `ClusterDao`, `RepairScheduleDao`, `Close`), `internal/storage/faults.go`
(`WithFaults`, to fail a DAO in tests), `internal/management/tlsstore/keystore.go`
(`LoadStore`, `Store`), `internal/management/tlsstore/testdata/` (`gen.sh` says which store
holds which cert), `internal/testutil/clock.go`.

## What Java does (captured, see `internal/api/testdata/java/*.txt`)

- **Errors.** Unmatched path: 404, `Content-Type: application/json`,
  `{"code":404,"message":"HTTP 404 Not Found"}`. Wrong method: 405, same shape with
  `"HTTP 405 Method Not Allowed"`, plus an `Allow` header. Resources that return a string
  entity (e.g. `Cluster with name "x" not found`) send it **as plain text with
  `Content-Type: application/json`** (their `@Produces`); RGO-38–40 use `writeText` for those.
  Uncaught exception: 500 `{"code":500,"message":"There was an error processing your request. It has been logged (ID 1f2e...)."}`.
- **Trailing slash.** `/ping/`, `/cluster/`, `/cluster/x/`, `/repair_run/cluster/x/` match like
  the path without it. `//` (empty segment) and `%2F` in a segment are rejected by Jetty with 400
  (`Ambiguous URI empty segment`, `Ambiguous URI path separator`), HTML body.
- **OPTIONS** on a known path: 200, `Content-Type: text/plain`, `Allow: HEAD,GET,OPTIONS`
  (no spaces), body `HEAD, GET, OPTIONS`. On an unknown path: the JSON 404.
- **CORS** (app port only, when enabled; the admin port has none):
  - every response gets `Vary: Origin`, with or without an `Origin` header;
  - request with `Origin` that is not a preflight (any method, including OPTIONS without
    `Access-Control-Request-Method`): `Access-Control-Allow-Origin: <the Origin value, verbatim>`
    and `Access-Control-Allow-Credentials: true`;
  - preflight (`OPTIONS` + `Origin` + `Access-Control-Request-Method`): if the requested method
    is in the allowed list (**case-sensitive**: `get` fails) and every requested header is in the
    allowed list (**case-insensitive**, comma-separated, spaces trimmed, empty list passes):
    the two headers above plus `Access-Control-Max-Age: 1800`,
    `Access-Control-Allow-Methods: OPTIONS,GET,PUT,POST,DELETE,HEAD,PATCH`,
    `Access-Control-Allow-Headers: X-Requested-With,Content-Type,Accept,Origin,Authorization`.
    Otherwise no CORS headers at all. Either way the request then continues to the router
    (Jetty's `chainPreflight` default), which answers OPTIONS as above;
  - CORS headers are on error responses too (404 with `Origin` carries them).
- **Ping.** `GET`/`HEAD /ping`: 204 healthy, 500 with empty body unhealthy. No auth annotations.
- **Admin.** `GET /healthcheck`: 200 when all healthy, else 500; `Content-Type:
  application/json`, `Cache-Control: must-revalidate,no-cache,no-store`, body keys sorted:
  `{"deadlocks":{"healthy":true,"duration":0,"timestamp":"..."},"reaper":{...}}`.
  Timestamp layout `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` in the process time zone (Go
  `2006-01-02T15:04:05.000Z07:00`). The cached `reaper` result keeps the timestamp of when it was
  computed. `/healthcheck/` is 404. `GET /ping`: 200, `Content-Type: text/plain;charset=iso-8859-1`,
  same `Cache-Control`, body `pong\n`. k8ssandra-operator probes `/healthcheck` on the admin
  port.
- **Dropped routes.** `/snapshot/*`, `/diag_event/*` already 404 in Java with the JSON body;
  `/crypto/*` and `/node/tpstats/*` still exist in Java. Go serves none of them: JSON 404.

## Global Constraints

- **Branch.** `rgo-35-http-skeleton`, created from `go-rewrite`, with this plan and the Java
  captures committed. Commits `go/<area>: ... (RGO-35)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 2: HTTP is written fresh in idiomatic Go; statuses, headers, bodies match the
  captures. `ReaperHealthCheck`, `PingResource` and `RequestUtils` keep
  `// Java: <Class>.<method>` markers. A `// Java member | Go member | Notes` table at the top of
  `health_check.go`, `ping.go`, `request_utils.go`.
- No web framework, no new dependency. `log/slog` via `slog.Default()` unless a logger is
  injected.
- Do not edit the captured `.txt` files (they hold CRLF line endings on purpose). If a capture
  needs refreshing, re-run `capture.sh` against a Java server and say so in the report.
- Tests: `TestPingResource_*`, `TestReaperHealthCheck_*`, `TestRequestUtils_<javaName>` for the
  3 ported `RequestUtilsTest` cases, `TestServer_*` / `TestCORS_*` / `TestRouter_*` for the rest.

## Decisions (builder's calls)

1. **Files** (package `api`):
   - `server.go`: `Options`, `Server`, `New`, `HandleApp`, `HandleAdmin`, `AppHandler`,
     `AdminHandler`, `Start`, `AppAddr`, `AdminAddr`, `Shutdown`; timeouts; TLS.
   - `router.go`: path normalisation and the router (404/405/OPTIONS).
   - `cors.go`: the CORS middleware.
   - `errors.go`: response writers.
   - `middleware.go`: logging and panic recovery.
   - `health_check.go`, `ping.go` (app `/ping`), `admin.go` (admin `/healthcheck`, `/ping`),
     `request_utils.go`.
2. **API.**
   ```go
   type Clock interface{ Now() time.Time } // testutil.FakeClock satisfies it
   type HealthStorage interface {           // *storage.Storage satisfies it
       IsStorageConnected() bool
       ClusterDao() storage.ClusterDAO
       RepairScheduleDao() storage.RepairScheduleDAO
   }
   type Options struct {
       Config  *config.Config // Server and EnableCrossOrigin are read
       Storage HealthStorage
       Clock   Clock        // nil → wall clock
       Logger  *slog.Logger // nil → slog.Default()
   }
   func New(opts Options) (*Server, error)                // TLS stores load here; errors name the path
   func (s *Server) HandleApp(pattern string, h http.Handler)   // Go 1.22 pattern, e.g. "GET /cluster/{name}"
   func (s *Server) HandleAdmin(pattern string, h http.Handler)
   func (s *Server) AppHandler() http.Handler   // full app chain (tests, httptest)
   func (s *Server) AdminHandler() http.Handler
   func (s *Server) Start() error               // binds both listeners synchronously, then serves in goroutines
   func (s *Server) AppAddr() net.Addr          // after Start; port 0 in tests
   func (s *Server) AdminAddr() net.Addr
   func (s *Server) Shutdown(ctx context.Context) error // both servers; errors.Join
   func (s *Server) HealthCheck() *HealthCheck  // RGO-43 may log it at startup
   ```
   `New` registers `GET /ping` on the app mux and `GET /healthcheck`, `GET /ping` on the admin
   mux. `Start` binds `net.JoinHostPort(BindHost, strconv.Itoa(Port))`; a bind failure closes
   the other listener and returns an error naming the address. A `Serve` error other than
   `http.ErrServerClosed` is logged at Error. Handlers registered after `Start` are fine (the
   mux is live), but RGO-43 registers before.
3. **Timeouts.** Both servers: `ReadHeaderTimeout 10s`, `ReadTimeout 60s`,
   `WriteTimeout 5m` (cluster registration and run creation call nodes synchronously),
   `IdleTimeout 30s` (Jetty's default idle timeout). Constants in `server.go`.
4. **Server TLS** (Note from RGO-02). When `Config.Server.TLS.Enabled`: load the keystore with
   `tlsstore.LoadStore(path, config.ServerTLSPassword)`, require at least one certificate
   (`no private key in <path>`); load the truststore the same way when its path is non-empty
   and put its `Trusted` certs in `ClientCAs`; `ClientAuth` true →
   `tls.RequireAndVerifyClientCert` (Jetty `needClientAuth`), else `tls.NoClientCert`;
   `MinVersion: tls.VersionTLS12`. The app listener is wrapped with `tls.NewListener`; admin stays
   plain HTTP. `DisableSNI`: Go has no SNI host check, so the setting has nothing to disable;
   comment it (deviation: with `DisableSNI=false` Jetty rejects a Host/SNI that does not match the
   certificate; Go accepts it). Store load errors surface from `New`, before any bind.
5. **Response writers** (`errors.go`), used by RGO-36–40:
   ```go
   func writeError(w http.ResponseWriter, status int, msg string)  // {"code":status,"message":msg}, application/json
   func writeStatusError(w http.ResponseWriter, status int)        // msg "HTTP <status> <http.StatusText(status)>"
   func writeText(w http.ResponseWriter, status int, contentType, body string)
   func writeJSON(w http.ResponseWriter, status int, v any) error   // Jackson-like: no HTML escaping, no trailing newline
   ```
   `writeError` is the ticket's `{"message"}` plus Java's `code` (Dropwizard `ErrorMessage`,
   `details` omitted when empty). `writeJSON` marshals with an `Encoder` that has
   `SetEscapeHTML(false)` and trims the final `\n`; on a marshal error it logs and answers
   `writeError(w, 500, <the LoggingExceptionMapper message>)`.
6. **Path normalisation** (`router.go`, app only), before routing, on `r.URL.EscapedPath()`:
   1. a `%2F`/`%2f` anywhere → `writeError(w, 400, "Ambiguous URI path separator")`;
   2. an empty segment (`//`) → `writeError(w, 400, "Ambiguous URI empty segment")`;
   3. a path longer than `/` that ends in `/` loses exactly one trailing `/` (set both
      `r.URL.Path` and `r.URL.RawPath`, the latter only if it was set).
   Deviation: Java's 400 bodies are Jetty HTML pages; Go sends the JSON error shape. Path
   values then come from the mux's `r.PathValue`, already unescaped (`a%20b` → `a b`).
7. **Router** (`router.go`). `func newRouter(mux *http.ServeMux) http.Handler`:
   - `_, pattern := mux.Handler(r)`; if `pattern != ""`, call `mux.ServeHTTP(w, r)` (this
     sets path values; `mux.Handler` alone does not).
   - Otherwise run `mux.ServeHTTP` into a capturing writer (header map, status, body buffer)
     and translate: 404 → `writeStatusError(w, 404)`; 405 with method `OPTIONS` → 200,
     `Content-Type: text/plain`, `Allow` = the mux's `Allow` methods plus `OPTIONS` joined by
     `,`, body the same list joined by `, `; other 405 → `Allow` as before (with `OPTIONS`
     added) and `writeStatusError(w, 405)`; any other status (the mux's 301 for an unclean
     path) is replayed unchanged.
   - Method order in `Allow`: the mux's order, then `OPTIONS` (Java's order is Jersey-internal;
     deviation, tests compare as sets).
   - The mux maps `HEAD` to `GET` routes itself; no explicit HEAD routes.
8. **CORS** (`cors.go`). `func corsMiddleware(next http.Handler) http.Handler`, wired only
   when `Config.EnableCrossOrigin`. Constants `corsAllowedMethods = "OPTIONS,GET,PUT,POST,DELETE,HEAD,PATCH"`,
   `corsAllowedHeaders = "X-Requested-With,Content-Type,Accept,Origin,Authorization"`,
   `corsMaxAge = "1800"`. Behavior exactly as "What Java does → CORS": `Header().Add("Vary",
   "Origin")` always; any non-empty `Origin` matches (allowed origins `*`); headers are set
   before calling `next`, so they survive on every status. Comment that it replicates Jetty
   `CrossOriginFilter` as configured in `ReaperApplication.run`.
9. **RequestUtils** (`request_utils.go`). `func isOptionsRequest(r *http.Request) bool`
   (nil → false; `strings.EqualFold(r.Method, http.MethodOptions)`). `isCorsEnabled` becomes
   `Server.corsEnabled bool` set from config (Java's mutable static has no Go equivalent; table
   row says so). `sessionTimeout` belongs to RGO-36 (table row: "RGO-36"). Java uses neither
   helper outside the class today; RGO-36's auth filters may.
10. **HealthCheck** (`health_check.go`), translation of `ReaperHealthCheck` plus the
    `HealthCheck.execute` wrapper:
    ```go
    const healthCheckInterval = 5 * time.Second // Java: ReaperHealthCheck.interval.seconds default 5
    type HealthResult struct {
        Healthy   bool
        Message   string
        Err       error
        Duration  time.Duration // set by Execute
        Timestamp time.Time     // when the result was created
    }
    func NewHealthCheck(st HealthStorage, clock Clock) *HealthCheck
    func (h *HealthCheck) Execute(ctx context.Context) HealthResult // Java: HealthCheck.execute
    func (h *HealthCheck) check(ctx context.Context) HealthResult   // Java: ReaperHealthCheck.check
    ```
    `check`: storage connected → if `now.After(nextCheck)`: `nextCheck = now + interval`, call
    `ClusterDao().GetClusters(ctx)` then `RepairScheduleDao().GetAllRepairSchedules(ctx)`;
    either error → `lastResult = unhealthy(err)` (Message `err.Error()`, Err set), else
    healthy; return `lastResult`. Not connected → unhealthy with Message
    `storage not connected` (no Err), not cached. Guard `nextCheck`/`lastResult` with a mutex
    held across the DAO calls (Java's volatiles race; one check at a time is the intent).
    `Execute` times `check` with the clock and returns a copy with `Duration` set.
11. **Ping** (`ping.go`). `GET /ping` (HEAD by the mux): Debug log `ping called`;
    `Execute(r.Context()).Healthy` → 204, else 500 with no body.
12. **Admin** (`admin.go`).
    - `GET /healthcheck`: runs `Execute`, writes 200 or 500, headers as captured, body via an
      ordered struct (not a map): `{"deadlocks":<result>,"reaper":<result>}`; `deadlocks` is
      always `{"healthy":true,"duration":0,"timestamp":<now>}`. Result JSON: `healthy`, then
      `message` (omitted when empty), `error` (omitted when nil), `duration` (milliseconds),
      `timestamp`. `error` = `{"type":"<%T of err>","message":"<err.Error()>","stack":[]}` plus
      `"cause"` (same shape, recursive) when `errors.Unwrap(err) != nil`. Deviation: Go types
      and an empty stack instead of Java class names and frames.
    - `GET /ping`: `pong\n` as captured.
    - Unknown admin paths: the mux's plain-text 404 (Java's is a Jetty HTML page; deviation,
      nothing parses it). Dropwizard's admin menu (`/`), `/threads`, `/metrics`, `/pprof` are not
      served (deviation; `/prometheusMetrics` is RGO-41's via `HandleAdmin`).
13. **Middleware** (`middleware.go`).
    - `loggingMiddleware(logger, next)`: wraps the writer to record status and bytes (the
      wrapper has `Unwrap() http.ResponseWriter` so `http.ResponseController` works), then
      `logger.Debug("HTTP request", "method", ..., "path", ..., "status", ..., "bytes", ..., "duration", ...)`.
    - `recoverMiddleware(logger, next)`: on panic, re-panic `http.ErrAbortHandler`; otherwise
      `id := rand.Uint64()` (`math/rand/v2`), `logger.Error(fmt.Sprintf("Error handling a request: %016x", id), "panic", v, "stack", string(debug.Stack()))`
      and, if nothing was written yet, `writeError(w, 500, fmt.Sprintf("There was an error processing your request. It has been logged (ID %016x).", id))`.
      It sits outermost, so its 500 still passes through logging; it shares the status-recording
      writer to know whether headers went out. CORS headers set before the panic stay
      (Java's filter also runs first).
14. **No gzip.** Dropwizard gzips bodies ≥ 256 bytes when asked (`Vary: Accept-Encoding`); Go
    does not compress. Clients decompress transparently, so this is a recorded deviation, not
    implemented.

## Review Focus

1. **A handler that itself answers 404** (e.g. RGO-38's `Cluster with name "x" not found`)
   must not be rewritten into the router's JSON 404: only unmatched routes are.
   `TestRouter_handlerNotFoundUntouchedGoExtra` registers `GET /thing/{id}` writing
   `writeText(w, 404, "application/json", "thing x not found")` and checks the body is kept.
2. **Path parameters with escapes and trailing slashes**: `GET /thing/a%20b/` reaches the handler
   with `r.PathValue("id") == "a b"`; `/thing/a%2Fb` → 400 JSON; `/thing//` → 400 JSON.
   `TestRouter_pathNormalisationGoExtra`.
3. **CORS disabled** (`EnableCrossOrigin=false`): no `Vary: Origin`, no `Access-Control-*` on a
   request with `Origin` or a preflight; OPTIONS still answers 200 with `Allow`.
   `TestCORS_disabledGoExtra`.
4. **Health check after storage close**: `/healthcheck` 500 with
   `"message":"storage not connected"`, `/ping` 500; and a DAO error (`WithFaults` making
   `GetClusters` fail) → unhealthy with the error object, cached until the interval passes
   (fake clock: still unhealthy at +5 s exactly, healthy again once the fault is removed and the
   clock is past +5 s). `TestReaperHealthCheck_*`.
5. **Shutdown with a request in flight**: `Shutdown(ctx)` waits for a slow handler to finish
   and its client gets the full response; after it, both ports refuse connections.
   `TestServer_shutdownGracefulGoExtra`.

---

### Task 1: Response writers, router, path normalisation, middleware

**Files:** create `go/internal/api/errors.go`, `router.go`, `middleware.go`,
`errors_test.go`, `router_test.go`, `middleware_test.go`, and `capture_test.go` holding
`func loadJavaCapture(t *testing.T, name string) *http.Response` (reads
`testdata/java/<name>` with `http.ReadResponse`; body read into memory) and
`func assertLikeCapture(t *testing.T, got *http.Response, want *http.Response, headers ...string)`
(same status; each named header equal; `Allow` compared as a set of methods; body equal when the
capture has one).

**Interfaces:** Produces Decision 5's writers, `newRouter`, `normalisePath` middleware,
`loggingMiddleware`, `recoverMiddleware`, the capture helpers.

- [ ] **Step 1: Failing tests.** Router over a mux holding only a `GET /ping` stub answering
  204 (enough to compare with the captures):
  - `not-found.txt`: `GET /nonexistent` → status, `Content-Type`, body.
  - `method-not-allowed.txt`: `POST /ping` → status, `Content-Type`, `Allow` (set), body.
  - `options-no-origin.txt`: `OPTIONS /ping` → status, `Content-Type`, `Allow`, body (body
    compared as a set of `, `-separated methods).
  - `get-trailing-slash.txt`: `GET /ping/` → 204.
  - `dropped-snapshot.txt`, `dropped-diag-event.txt`, and `GET /crypto/encrypt/x`,
    `GET /node/tpstats/c/h`: the JSON 404.
  - Review Focus 1, 2.
  - `writeJSON` of `map[string]string{"a":"<&>"}` is exactly `{"a":"<&>"}`; `writeError`
    body `{"code":400,"message":"m"}` with `Content-Type: application/json`.
  - Panic handler → 500, body matches
    `^\{"code":500,"message":"There was an error processing your request\. It has been logged \(ID [0-9a-f]{16}\)\."\}$`,
    one Error log record whose message has the same ID (capture with a `slog` handler writing
    to a buffer); a panic with `http.ErrAbortHandler` propagates.
  - Logging middleware emits one Debug record with method, path and status.
- [ ] **Step 2: Run** `go test ./internal/api/` — FAIL (undefined).
- [ ] **Step 3: Implement** Decisions 5, 6, 7, 13.
- [ ] **Step 4: Run** `go test -race ./internal/api/` — PASS.
- [ ] **Step 5: Commit** `go/api: add error writers, Jersey-style routing and middleware (RGO-35)`.

### Task 2: CORS and RequestUtils

**Files:** create `go/internal/api/cors.go`, `request_utils.go`, `cors_test.go`,
`request_utils_test.go`.

**Interfaces:** Consumes Task 1's router and capture helpers. Produces `corsMiddleware`,
`isOptionsRequest`.

- [ ] **Step 1: Failing tests.** CORS middleware in front of the Task 1 router (same stub
  mux), requests built exactly as in `capture.sh`:
  - `preflight-allowed.txt`, `preflight-bad-header.txt`, `preflight-bad-method.txt`,
    `options-origin-no-request-method.txt`, `get-origin.txt`, `get-no-origin.txt`,
    `not-found-origin.txt`: compare status and `Access-Control-Allow-Origin`,
    `Access-Control-Allow-Credentials`, `Access-Control-Max-Age`,
    `Access-Control-Allow-Methods`, `Access-Control-Allow-Headers` (absent in the capture →
    absent in Go), and that `Vary` contains `Origin`.
  - Extra: `Origin: null` preflight → `Access-Control-Allow-Origin: null`; preflight with
    `Access-Control-Request-Headers: ` (empty) → allowed.
  - Review Focus 3.
  - `TestRequestUtils_testIsOptionsRequestInvalidInputReturnsFalse` (nil),
    `..._testIsOptionsRequestOptionsServletInputReturnsTrue`,
    `..._testIsOptionsRequestGetServletInputReturnsTrue` (Java's name; asserts false).
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 8, 9.
- [ ] **Step 4: Run** `go test -race ./internal/api/` — PASS.
- [ ] **Step 5: Commit** `go/api: replicate Jetty's CrossOriginFilter and port RequestUtils (RGO-35)`.

### Task 3: Health check, ping, admin endpoints

**Files:** create `go/internal/api/health_check.go`, `ping.go`, `admin.go`,
`health_check_test.go`, `ping_test.go`, `admin_test.go`.

**Interfaces:** Consumes `writeText`, `writeJSON`, `HealthStorage`, `Clock`. Produces
`NewHealthCheck`, `HealthCheck.Execute`, `HealthResult`, `pingHandler(h *HealthCheck) http.Handler`,
`adminHealthHandler(h *HealthCheck, clock Clock) http.Handler`, `adminPingHandler() http.Handler`.

- [ ] **Step 1: Failing tests** (real `storage.NewStorage("", storage.Options{})`, closed in
  `t.Cleanup`; `testutil.NewFakeClock`):
  - `TestReaperHealthCheck_healthy`: healthy, Timestamp = clock time.
  - `TestReaperHealthCheck_cachedWithinInterval`: a `ClusterDao` fault counting
    `GetClusters` calls: two `Execute`s at the same instant and one at +5 s exactly → 1 call;
    at +5 s + 1 ms → 2 calls. The cached result keeps its first Timestamp.
  - `TestReaperHealthCheck_daoError` and `..._storageClosed`: Review Focus 4 (result level).
  - `TestPingResource_getPing` / `_headPing`: 204 healthy, 500 with empty body after
    `Close()` (Java has no PingResource test; these are the Go ones, no `GoExtra` suffix needed
    since they pin Java behavior).
  - Admin: `admin-healthcheck.txt` → status, `Content-Type`, `Cache-Control`; body unmarshals
    to the same keys, with `healthy` true and `duration`/`timestamp` present; the timestamp
    parses with layout `2006-01-02T15:04:05.000Z07:00`. Exact bytes with a fake clock at
    `2026-12-16T10:20:48.644Z` in UTC:
    `{"deadlocks":{"healthy":true,"duration":0,"timestamp":"2026-12-16T10:20:48.644Z"},"reaper":{"healthy":true,"duration":0,"timestamp":"2026-12-16T10:20:48.644Z"}}`.
    Unhealthy (closed storage) → 500 and
    `"reaper":{"healthy":false,"message":"storage not connected","duration":0,"timestamp":...}`.
    DAO fault returning `fmt.Errorf("wrap: %w", errors.New("boom"))` → `error.type`,
    `error.message` `wrap: boom`, `error.stack` `[]`, `error.cause.message` `boom`.
  - `admin-ping.txt` → status, `Content-Type`, `Cache-Control`, body.
  - `GET /healthcheck/` on the admin mux → 404.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 10, 11, 12.
- [ ] **Step 4: Run** `go test -race -count=5 ./internal/api/` — PASS.
- [ ] **Step 5: Commit** `go/api: port ReaperHealthCheck, PingResource and the admin health endpoints (RGO-35)`.

### Task 4: Server, listeners, TLS, shutdown

**Files:** create `go/internal/api/server.go`, `server_test.go`; adjust `doc.go` (one paragraph:
the two servers and the chain order).

**Interfaces:** Consumes everything above. Produces Decision 2's API.

- [ ] **Step 1: Failing tests** (config built in the test: ports 0, bind host `127.0.0.1`):
  - `TestServer_startAndServe`: `Start`, then real HTTP `GET /ping` on `AppAddr` → 204 with
    `Vary: Origin` (CORS on); `GET /healthcheck` on `AdminAddr` → 200; `GET /healthcheck` on the
    app port → JSON 404; `GET /ping` on the admin port → `pong\n`.
  - `TestServer_bindError`: occupy a port, configure it as the admin port → `Start` returns an
    error naming the address, and the app listener is closed (dialing it fails).
  - `TestServer_tls`: no committed keystore holds a server key (`gen.sh`: `keystore.*` hold
    the client key). In the test, build a PKCS12 keystore in `t.TempDir()` from
    `../management/tlsstore/testdata/server.pem` + `server-key.pem` (cert for 127.0.0.1,
    signed by `ca.pem`) with `pkcs12.Modern.Encode(key, cert, nil, config.ServerTLSPassword)`
    (`software.sslmate.com/src/go-pkcs12`, already a dependency); truststore
    `testdata/truststore.p12` (the CA). An HTTPS client trusting `ca.pem` gets 204 from
    `/ping`; admin stays plain HTTP. With `ClientAuth` true, a client without a certificate
    fails (handshake or first request) and one presenting `client.pem`/`client-key.pem`
    succeeds.
  - `TestServer_tlsBadKeystore`: missing keystore path → `New` returns an error containing
    the path.
  - `TestServer_handleAppGoExtra`: a route added with `HandleApp` gets the whole chain
    (CORS headers, trailing slash).
  - Review Focus 5.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decisions 1–4.
- [ ] **Step 4: Run** `go test -race -count=5 ./internal/api/...` — PASS.
- [ ] **Step 5: Commit** `go/api: add the app and admin servers with TLS and graceful shutdown (RGO-35)`.

### Task 5: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes (coverage gate included).
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria (a test for each of
  items 1–8; CORS compared with the Java capture; `/healthcheck` 200 healthy and 500 with
  storage closed) and the decisions above.
- [ ] **Step 3: Forward notes** ("Note from RGO-35"), commit
  `go/docs: forward notes from RGO-35 (RGO-35)`:
  - RGO-36: routes go through `Server.HandleApp`; wrap per-route handlers for roles. CORS runs
    before routing and the router answers OPTIONS itself, so preflights never reach auth
    (Java: the CORS filter and Jersey's OPTIONS handling run before the resource's
    `@RolesAllowed`); check Java's auth filters for OPTIONS and match. `isOptionsRequest` is in
    `request_utils.go`.
  - RGO-38, 39, 40: string-entity errors use `writeText(w, status, "application/json", msg)`
    (Java sends them as text with the resource's JSON content type); Dropwizard-generated
    errors use `writeError`/`writeStatusError`; JSON bodies use `writeJSON`. Unmatched routes
    and wrong methods are handled by the router.
  - RGO-41: register `/prometheusMetrics` with `Server.HandleAdmin`.
  - RGO-43: `api.New(api.Options{Config, Storage, Clock, Logger})`, `Start()` after resume
    (Java's order), `Shutdown(ctx)` at shutdown.
  - RGO-45: deviations for the contract suite to tolerate: no gzip; `Allow` order; Jetty's 400
    HTML for `//` and `%2F` is JSON in Go; admin 404 bodies; no admin menu.

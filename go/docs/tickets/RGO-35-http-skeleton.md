# RGO-35: HTTP servers, routing, errors, CORS, ping, health

**Estimate:** 1.5d · **Depends on:** RGO-02, RGO-11 · **Spec:** Architecture → HTTP; Constraints (ports and paths); REST API scope

## Scope
Package `internal/api`.
1. Two `http.Server`s: **app** on `REAPER_SERVER_APP_BIND_HOST:REAPER_SERVER_APP_PORT` (8080) and
   **admin** on `..._ADMIN_...` (8081). Stdlib `http.ServeMux` with Go 1.22 patterns. Sensible
   read and write timeouts. Graceful shutdown via `Shutdown(ctx)`.
2. **Path matching.** Jersey matches paths with and without a trailing slash, and decodes
   `%2F`-free path params. Write a tiny adapter so `/cluster/` and `/cluster` both work wherever
   Jersey accepted both. Test against Java with the contract suite later; for now, read the
   Jersey defaults.
3. **Errors.** `writeError(w, status, msg)` produces `{"message": "<msg>"}` with
   `Content-Type: application/json`. Find out exactly how Java produces error bodies: Dropwizard's
   `ErrorMessage` (`{"code":…, "message":…}`), or resources returning a plain-text entity with
   `Response.status(...).entity("...")`. **Many Reaper resources return plain-text bodies.**
   Capture a sample of each kind from the Java server and match them per endpoint. RGO-38–40
   use these helpers. The spec's "errors as JSON `{message}`" is the minimum `reaper-client-go`
   needs. Where Java returns plain text, return plain text too.
4. **CORS.** When `REAPER_ENABLE_CROSS_ORIGIN=true` (the image default!), replicate Jetty's
   `CrossOriginFilter` as configured in `ReaperApplication`: allowed origins `*`, headers
   `X-Requested-With,Content-Type,Accept,Origin,Authorization`, methods
   `OPTIONS,GET,PUT,POST,DELETE,HEAD,PATCH`, and preflight handling. Also port
   `resources/RequestUtils.java` (`isCorsEnabled`, OPTIONS handling) and `RequestUtilsTest`.
5. **Ping.** `GET /ping` and `HEAD /ping` (`resources/PingResource.java`): 204 when healthy, and
   the status code Java uses when unhealthy. No auth required; check Java's annotations.
6. **Health.** `resources/ReaperHealthCheck.java`: healthy if storage is connected and, at most
   once per `HEALTH_CHECK_INTERVAL`, `getClusters()` and `getAllRepairSchedules()` succeed. The
   result is cached. Serve it on the admin port at `/healthcheck` in Dropwizard's JSON format
   (`{"reaper":{"healthy":true,"duration":…}, "deadlocks":{…}}`). Include a `deadlocks` entry
   that is always healthy, because the operator or a liveness probe may parse it. Check which
   admin paths k8ssandra-operator probes (likely `/healthcheck` on 8081) and keep those. Also
   serve Dropwizard's `GET /ping` on the admin port (`pong`) if Dropwizard exposes it.
7. **Dropped routes.** `/snapshot/*`, `/diag_event/*`,
   `/node/{tpstats,dropped,clientRequestLatencies,compactions}/*`, and `/crypto/*` return 404 with
   the standard error body.
8. A request-logging middleware (slog, at debug level) and a panic-recovery middleware (500 plus a
   log line).

## Acceptance criteria
- Tests for each item. The CORS preflight test compares headers to a Java capture.
- Admin `/healthcheck` returns 200 with JSON when healthy and 500 when storage is closed.

## Note from RGO-02: server TLS
k8ssandra-operator (`pkg/reaper/deployment.go`) sets `REAPER_SERVER_TLS_ENABLE=true`,
`REAPER_SERVER_TLS_KEYSTORE_PATH`, `REAPER_SERVER_TLS_TRUSTSTORE_PATH`,
`REAPER_SERVER_TLS_CLIENT_AUTH` (only with a client cert) and `REAPER_SERVER_TLS_DISABLE_SNI` when
`spec.encryption.serverCertName` is set. Java's `configure-server.sh` then serves HTTPS on the app
port; the admin port stays HTTP. So Go supports it:
- `config.Load` fills `Config.Server.TLS`. As in the script (`[ -z ... ]`), **any non-empty
  `REAPER_SERVER_TLS_ENABLE` enables TLS**, including `false`; Load adds a warning for values other
  than `true`.
- Both stores use the password `changeit` (`config.ServerTLSPassword`).
- Load the key and trust stores with RGO-14's loader. `ClientAuth` maps to Jetty's
  `needClientAuth` (require and verify a client certificate); `DisableSNI` to
  `disableSniHostCheck`.

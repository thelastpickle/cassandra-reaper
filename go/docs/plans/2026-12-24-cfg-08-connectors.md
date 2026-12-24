# CFG-08 Serve every configured connector Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `api.Server` listens on every `server.applicationConnectors` and `adminConnectors`
entry, each plain HTTP or HTTPS with that connector's own TLS settings, drains within
`shutdownGracePeriod`, and `config.Server.App`, `Admin` and `TLS` are gone, with Docker mode
serving exactly what it serves today.

**Architecture:** one `http.Server` for the application handler chain and one for the admin
chain, as today; each serves several listeners (`Serve` per listener). `Start` binds every
connector in order (application ones first, then admin ones), closes all of them if one fails,
and logs one line per connector. A `tls.Config` per `https` connector comes from
`api.connectorTLSConfig(*config.HTTPSConnector)`. `config.Load` fills the two lists and the grace
period from `REAPER_*`, as `configure-server.sh` would write them.

**Tech Stack:** Go stdlib (`net`, `net/http`, `crypto/tls`); `internal/management/tlsstore`
(JKS/PKCS12). Java oracle: the master jar `cassandra-reaper-5.3.0-SNAPSHOT.jar` built from
master `86623305` in `/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/`
(Dropwizard 5.0.2, Jetty 12.1.10, JDK 17), run on ports 18080/18081 and up.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Goal 3: several connectors,
HTTPS, `bindHost`), ticket `go/docs/tickets/cfg/CFG-08-connectors.md` (its "Note from CFG-07"
is binding), ledger `go/docs/tickets/cfg/LEDGER.md` (the CFG-07 TLS decisions).

## Global Constraints

- Shared names (ledger, CFG-07): `config.Connector{Type, Port, BindHost, HTTPS}`,
  `config.HTTPSConnector` with `TLSVersions()` and `CipherSuites()`,
  `Server.ApplicationConnectors`, `Server.AdminConnectors`, `Server.ShutdownGracePeriod`. Do not
  rename them. This ticket removes `Server.App`, `Server.Admin`, `Server.TLS`, `config.ServerTLS`
  (and `ServerTLSPassword` if nothing else needs it), and updates the ledger row.
- **Docker mode does not change**, byte for byte where tests can see it: the same two
  listeners, the same TLS behavior (TLS 1.2 minimum, Go's default cipher suites, the same client
  auth), the same log lines, the same errors. See "Docker TLS" below: this is the one place where
  the new code must not apply Jetty's resolution to env mode.
- Errors name the address or the path and the key, never a password.
- No new module. `make lint test build` green in `go/`; `-race -count=10` on the new server
  tests; mutation ≥ 90 % on the new code. Commit prefix `go/api:`, `go/config:`, `go/cmd:`,
  `go/management:` (tlsstore); each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- `internal/api` tests share one package: list the existing helpers first
  (`grep -h '^func ' go/internal/api/*_test.go`) and reuse them, never redeclare one. Reuse the
  test keystores the existing server TLS tests use.
- Work on branch `cfg-08-connectors`. Do not merge or push.

## Merged facts to use (CFG-10)

- `api.Server` names its records with `logging.Named(base, name)` from an unnamed base logger:
  "Started application/admin connector" is `org.eclipse.jetty.server.AbstractConnector`; "HTTP
  server stopped" and each `http.Server.ErrorLog` are `org.eclipse.jetty.server.Server` (WARN).
  Keep exactly that for every connector; `cmd/reaper`'s `TestServer_everyRecordNamed` (one
  `logger=` per line) must keep passing. Use `loggingtest.NewRecorder()` to assert names.
- `internal/api`'s `TestMain` sets `time.Local = time.UTC` once; tests never write
  `time.Local` while servers run (a race found in batch 2).

## Docker TLS (settled here)

Env mode's https connector has no protocol or cipher-suite lists. Resolving those as Jetty does
(CFG-07: Dropwizard's excluded protocols and Jetty's default cipher exclusions) would change the
suites the Go image accepts today (for example Jetty excludes `.*_SHA$`, so the ECDHE CBC-SHA
suites Go offers by default would go). That is a Docker-mode change, which is a stop condition
for the user, so this ticket keeps today's behavior: `HTTPSConnector` gets one exported field,
`GoTLSDefaults bool` ("serve crypto/tls defaults with TLS 1.2 as the minimum, ignoring the
lists; set by `Load` only, until CFG-15"), documented as temporary. `FromYAML` never sets it.
Task 1 lists the exact suites that would differ (Go's default TLS 1.2 suites versus
`CipherSuites()` of an https connector with no lists), for the batch report: the user decides
before CFG-15 whether Docker moves to Java's suites.

## Review Focus

1. **Port 0 on several connectors** (each gets its own free port), and **two connectors on the
   same address** (the second bind fails, the first is closed, the error names the address).
   Tasks 3 and 4.
2. **No application or no admin connector** (an empty list is valid, CFG-07): `Start` serves
   what there is; `AppAddr()`/`AdminAddr()` return nil; `cmd/reaper`'s ready hook and
   `Initialization complete!` ordering still work. Task 3.
3. **`bindHost` forms**: `127.0.0.1` (loopback only), `::1`, `0.0.0.0`, `""` (all interfaces),
   a host name (`localhost`). `net.JoinHostPort` brackets IPv6. Task 3.
4. **Client certificates**: `needClientAuth` (no cert → handshake fails; a cert not from the
   trust store fails), `wantClientAuth` (no cert → served; an untrusted cert → the handshake
   fails, as `VerifyClientCertIfGiven`: captured), neither; and both set (`needClientAuth` wins:
   captured). With no `trustStorePath`, the key store is the trust store (captured). A trust
   store with no password: JKS loads without its integrity check and trusts its entries; a
   keytool PKCS12 loads but trusts nothing (captured). Task 2.
5. **Store types and aliases** (corrected by the Task 1 captures): a `keyStoreType` or
   `trustStoreType` that does not match the file is **not** an error in Java (both directions
   serve), so the store type is ignored and the format detected. `certAlias` naming no entry, a
   trusted-cert entry, or a key under another case (`WRONG` for `wrong`) starts, and the
   handshake fails (no certificate). An SNI name matching a key entry's certificate (Jetty's
   `X509.matches`) selects that entry even over `certAlias`. Without `certAlias` and no SNI
   match, Java serves the first key alias in `java.util.HashMap` order (SunX509), not the first
   in alias order. Task 1 and 2.

---

### Task 1: Capture Java

**Files:**
- Create: `go/internal/api/testdata/connectors/` with each config used, the keystores it
  needs (generated with `keytool` in the scratchpad if the existing test stores do not cover
  it; commit them with their passwords in a `README.md`), and the outcomes (`<case>.out`: the
  startup error, or the `curl`/`openssl s_client` results).

- [ ] **Step 1:** Write configs from master's memory-storage sample with: two application
  connectors (`http` on 18080, `https` on 18443) and two admin connectors (18081, 18082);
  `bindHost: 127.0.0.1`; an https connector with `keyStoreType: PKCS12` on a JKS file and the
  reverse; `certAlias` existing, missing, and on a trusted-certificate entry; a key store with
  two keys and no `certAlias`; `needClientAuth`, `wantClientAuth`, both; no `trustStorePath`; two
  connectors on the same port.
- [ ] **Step 2:** Run each (`java -jar <jar> server <config>`), record what starts or the error,
  probe with `curl -sk` (and `--cert` for client auth) and
  `openssl s_client -connect 127.0.0.1:18443 -servername localhost` (which certificate), then
  `pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`.
- [ ] **Step 3:** In Go, compute and save `testdata/connectors/docker-tls-suites.txt`: the TLS 1.2
  suites `crypto/tls` offers by default versus `(&config.HTTPSConnector{}).CipherSuites()`, by
  name, with the difference (for the batch report, see "Docker TLS").
- [ ] **Step 4:** Correct this plan's Review Focus 4 and 5 expectations from the captures and
  record each correction in the commit message.
- [ ] **Step 5: Commit** (`go/api: Java captures for connectors and HTTPS (CFG-08)`).

### Task 2: TLS per connector

**Files:**
- Modify: `go/internal/management/tlsstore/keystore.go` (aliases; a type check if Task 1 shows
  Java refuses a mismatch), its tests.
- Create: `go/internal/api/connector_tls.go`, test `connector_tls_test.go`; remove
  `serverTLSConfig` from `server.go`.

**Interfaces:**
- Produces:
  - `tlsstore.Store.Aliases []string`, parallel to `Certificates` (lower-cased, as the JDK
    reports JKS aliases; check PKCS12 friendly names); and, only if Task 1 needs it,
    `tlsstore.LoadStoreType(path, password, storeType string) (*Store, error)` where `storeType`
    "" means "detect".
  - `func connectorTLSConfig(h *config.HTTPSConnector) (*tls.Config, error)`:
    - key store with `KeyStorePassword`; `CertAlias` selects the entry (no such key entry →
      error naming the alias and the path); without an alias, Java's choice (capture: the first
      in alias order, or SNI-based selection across all keys — follow it);
    - trust store with `TrustStorePassword` (none given: an empty password loads, CFG-07), or the
      key store when `TrustStorePath` is ""; `ClientCAs` from its `Trusted`;
    - `NeedClientAuth` → `RequireAndVerifyClientCert`; `WantClientAuth` →
      `VerifyClientCertIfGiven`; both → as captured;
    - `MinVersion`/`MaxVersion` from `TLSVersions()`, `CipherSuites` from `CipherSuites()`,
      unless `GoTLSDefaults` (then `MinVersion: tls.VersionTLS12` and nothing else, as today);
    - `DisableSNIHostCheck` keeps today's documented deviation (Go has no SNI host check).
  - `config.HTTPSConnector.GoTLSDefaults bool` (see "Docker TLS").
- [ ] **Step 1: Failing tests:** `TestConnectorTLSConfig_*`: alias selection, a missing alias,
  the store-type cases per the capture, client-auth modes (handshakes with `tls.Dial` against an
  `httptest`-free listener), protocol and suite lists applied (a TLS 1.3-only connector refuses
  a TLS 1.2 client), `GoTLSDefaults` gives exactly today's `tls.Config` fields, no password in any
  error (`strings.Contains(err.Error(), password)` is false).
- [ ] **Step 2:** `go test ./internal/api ./internal/management/tlsstore -run 'ConnectorTLSConfig|Aliases'`: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command: PASS.
- [ ] **Step 5: Commit** (`go/api: a TLS config per https connector (CFG-08)`).

### Task 3: Every connector served

**Files:**
- Modify: `go/internal/api/server.go`; tests `server_connectors_test.go` (new) and the existing
  `server_test.go` (unchanged expectations).

**Interfaces:**
- Consumes: Task 2's `connectorTLSConfig`; `Config.Server.ApplicationConnectors`,
  `AdminConnectors`.
- Produces:
  - `New` builds one `tls.Config` per https connector (errors name
    `server.applicationConnectors.[i]` or `server.adminConnectors.[i]` and the store path);
  - `Start() error` binds every connector, application ones first, in list order; on a failure
    closes every listener already open and returns `listen on <addr>: <err>`; logs one
    `Started application connector` / `Started admin connector` line per connector with `scheme`
    and `address` (today's message and attributes, one line each);
  - `AppAddrs() []net.Addr`, `AdminAddrs() []net.Addr` (bound order); `AppAddr()` and
    `AdminAddr()` stay, returning the first or nil;
  - `Shutdown(ctx)` drains both servers (all listeners) as today.
- [ ] **Step 1: Failing tests:** two application connectors (http and https) both serve
  `/ping`; two admin connectors both serve `/healthcheck`; `bindHost: 127.0.0.1` is not
  reachable on another local address (skip when the host has none, with a reason); the second
  connector's bind failure closes the first (the first's port can be bound again right after);
  no application connector; port 0 twice gives two different ports.
- [ ] **Step 2:** `go test ./internal/api -run Connectors`: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test -race -count=10 ./internal/api -run 'Connectors|Server'`: PASS; the
  existing `server_test.go` passes unchanged.
- [ ] **Step 5: Commit** (`go/api: serve every configured connector (CFG-08)`).

### Task 4: Env mode fills the lists; `App`/`Admin`/`TLS` go; grace period

**Files:**
- Modify: `go/internal/config/config.go` (`Load`, remove the old fields and `ServerTLS`),
  `config_test.go`, `redact.go` if it names the old fields; `go/cmd/reaper/app.go`
  (`ShutdownGracePeriod`, `AppAddrs`); `go/docs/operator-dropin.md` only if a row stops being
  true (it must not).

**Interfaces:**
- `Load` fills `ApplicationConnectors` with one connector: `{Type: "http", Port, BindHost}`, or
  with `REAPER_SERVER_TLS_ENABLE` non-empty `{Type: "https", Port, BindHost, HTTPS:
  &HTTPSConnector{KeyStorePath, KeyStorePassword: "changeit", TrustStorePath,
  TrustStorePassword: "changeit", NeedClientAuth, DisableSNIHostCheck, GoTLSDefaults: true}}`
  (store types "" as the script writes none); `AdminConnectors` with one `http` connector;
  `ShutdownGracePeriod` 30 s (Dropwizard's default; the template sets none). The existing
  warnings (`REAPER_SERVER_TLS_ENABLE` not `true`) stay.
- `cmd/reaper`: the HTTP drain is bounded by `cfg.Server.ShutdownGracePeriod` (a context with
  that timeout around `srv.Shutdown`, inside the existing overall shutdown); the ready hook gets
  the first addresses as today.
- [ ] **Step 1: Failing tests:** the existing `config_test.go` server cases rewritten to the
  new fields with **the same values** (no expected value changes); `TestLoad_serverTLS` gives the
  https connector above; `Config.Redacted` hides both passwords in the lists;
  `cmd/reaper`: a test with a short grace period and a hanging request (a handler that blocks)
  shows `Shutdown` returns within about that period.
- [ ] **Step 2:** Run: FAIL. **Step 3:** Implement. **Step 4:** `go test ./...`: PASS.
- [ ] **Step 5:** Operator check: `go/docs/operator-dropin.md`'s `REAPER_SERVER_TLS_*` rows are
  still true; `make -C go operator-dropin` if Docker and `kind` are available (otherwise say so in
  the report; CI's `Go e2e` covers it later).
- [ ] **Step 6: Commit** (`go/config: env mode fills the connector lists; drop Server.App/Admin/TLS (CFG-08)`).

### Task 5: Docs, notes, self-review

- [ ] **Step 1:** `go/docs/configuration.md`: the `server` rows for connectors, HTTPS keys,
  `bindHost` and `shutdownGracePeriod` say they take effect (file mode comes with CFG-16).
- [ ] **Step 2:** Ledger: the CFG-07 shared-names row loses nothing; add `GoTLSDefaults`
  (defined in 08, removed or kept by 15) and note the removal of `Server.App/Admin/TLS`.
  Forward notes ("Note from CFG-08") in CFG-14 (the server's handler chain per connector, where
  a request log would hook in), CFG-15 (`GoTLSDefaults` and the suites list from Task 1: the user
  decides before CFG-15), CFG-18 (the e2e cases for several connectors and HTTPS from file).
- [ ] **Step 3:** `cd go && make lint test build`: green.
- [ ] **Step 4:** Self-review against the ticket's acceptance criteria and the Review Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-08 notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java, the captures that corrected this
plan, the Docker TLS suite difference (Task 1, Step 3), judgment calls, and notes for later
tickets.

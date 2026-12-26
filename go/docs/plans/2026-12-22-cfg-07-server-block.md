# CFG-07 The Dropwizard `server` block Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `decodeServer` reads Dropwizard 5.0.2's `server` block (connectors, HTTPS keys, bind
hosts, shutdown grace period) into `Config.Server` with Dropwizard's defaults and validation,
and supports, warns about or refuses every field under the spec's rule, proven against Java
captures.

**Architecture:** `server_keys.go` replaces CFG-05's `decodeServer` stub. It decodes
`DefaultServerFactory` (with `AbstractServerFactory`'s fields), the connector lists (polymorphic
on `type: http|https`, `HttpConnectorFactory` and `HttpsConnectorFactory`) and `requestLog`
(`RequestLogFactory`). It fills the new fields and leaves the old `App`, `Admin` and `TLS`
fields to `Load` only. Validation violations go into CFG-05's `ValidationError`. JSSE protocol
and cipher-suite names are mapped to `crypto/tls` in a table of their own.

**Tech Stack:** Go stdlib (`crypto/tls` for the names), `internal/config/yamldoc` (CFG-01),
CFG-05's `decoder`, `Warning`, `ValidationError`. Java oracle: CFG-01's `Capture.java` and
`capture.sh`, master jar from master `86623305`; Dropwizard 5.0.2 and Jetty 12.1.10 sources.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("What each key does", server
rows), ticket `go/docs/tickets/cfg/CFG-07-server-block.md`, ledger `go/docs/tickets/cfg/LEDGER.md`
(shared names; decisions: `server.type: simple` and context paths are refused; Java's validation
is ported).

## Global Constraints

- Shared names fixed by the ledger, exactly: `config.Connector`, `config.HTTPSConnector`,
  `Server.ApplicationConnectors`, `Server.AdminConnectors`, `Server.ShutdownGracePeriod`.
- `Connector` already exists (`Port`, `BindHost`) and `Server.App`/`Admin` use it: extend it
  with `Type` and `HTTPS`, do not add a second type. `Server.App`, `Admin`, `TLS` stay, filled
  by `Load` only, until CFG-08 removes them. `Load`'s behavior and tests do not change; `Load`
  does not fill the new fields (CFG-08 decides how env mode reaches them).
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.** A capture contradicting the spec or a ledger decision is a stop (`blocked`).
- A field that fits none of the classification rules is a stop: report `blocked` with it.
- Errors and warnings never hold a password or any value read from the file, only paths and,
  for refused names (protocols, cipher suites), the name itself.
- No new module. `make lint test build` green; mutation ≥ 90 % on the new files. Commit prefix
  `go/config:`; each message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Do not merge or push. Work on branch `cfg-07-server-block`.

## Merged facts to use (CFG-01, read its "Note from CFG-01" in the ticket)

- Paths are Jackson's form: `server.applicationConnectors.[0].port` (dot before the index).
- `yamldoc` API as merged: `Parse`, `Node{Kind, Path, Line, …}`, `Get`, `Entries`, `Items`,
  `IsAbsent`, `CheckKeys`, `Str`, `Int`, `Long`, `Float`, `Bool`, `Level`, `ISODuration`,
  `DWDuration`, `DataSize`, `StringList`, `StringMap`, `*PathError`. A read returns
  `(value, present, err)`; an explicit null gives `present == false` with `n != nil`.
- Captures: `internal/config/yamldoc/testdata/jackson/Capture.java` with `cases.sh` and
  `capture.sh <jar>`; reuse them (point them at this ticket's testdata directory), do not write a
  second capture program.

## Merged facts to use (CFG-05, read its "Note from CFG-05" in the ticket)

- Replace the `decodeServer(d *decoder, n *yamldoc.Node, cfg *Config)` stub in `yaml_config.go`.
- Use CFG-05's decoder helpers, never a second set: `d.object(n, fields{...})` (keys in document
  order, unknown key gives Dropwizard's error), `d.fail`, `d.warn(path, reason)`,
  `d.refuse(path, msg)` (a `*StartupError` with `Var` set to the path) and `d.violate(path, msg)`
  (a validation violation), plus the declarative `*shape` checker (polymorphic types with a
  fallback, `notNull`, a minimum list size, `min0`). Polymorphic connectors use `*shape`'s
  polymorphic support.
- **Two path forms:** validation violations print `a[0].b` (Bean Validation); decode errors and
  refusals print Jackson's `a.[0].b`. Tests assert the form the captures show.
- **Error order:** decode errors, then validation, then refusals.
- Captures go under `go/internal/config/testdata/yaml/` with CFG-05's `cases.sh` and
  `capture.sh <dir>` (`Capture.java` supports `x()` method probes and reads a list index past the
  end as null). Add `server-*` rows to the existing capture test, `TestFromYAML_captures`.

## Review Focus

1. **`applicationConnectors: []`** (no connector) and an admin connector on the same port as an
   application one: Dropwizard's outcome at load time is captured; Go follows it (a clash only
   Jetty would detect at bind time is CFG-08's, and the report says so). Tasks 1, 2.
2. **A connector with no `type`**: Jackson's default subtype or an error; capture and follow
   (Tasks 1, 2).
3. **`keyStorePassword` given while `keyStorePath` is missing, and the reverse**, and
   `keyStoreType` in lower case (`jks`, `pkcs12`) or an unsupported one (`JCEKS`,
   `Windows-MY`): Java's load-time validation (`HttpsConnectorFactory`'s `@ValidationMethod`s)
   is ported; a type Go's readers cannot open is refused by name. Tasks 1, 3.
4. **JSSE names Go cannot serve** (`TLSv1`, `SSLv3`, `TLS_RSA_WITH_3DES_EDE_CBC_SHA`, a
   `TLS_DHE_*` suite) and **TLS 1.3 suites in `supportedCipherSuites`** (Go does not let them be
   configured): refuse by name with a message saying why, or accept with a warning where Java
   would serve the same thing anyway; the table in Task 3 settles each class and the report lists
   it. Task 3.
5. **`port: 0`** (any free port) and `port: 65536`, `bindHost: ""`, an IPv6 `bindHost`: follow
   the captures and Dropwizard's `@Min`/`@Max` (`@PortRange`); `0` must stay "pick a free port"
   for CFG-08. Tasks 1, 2.

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/config/server_keys.go` | `decodeServer`, connector and request-log decoding, field classification |
| `go/internal/config/server_tls.go` | `HTTPSConnector` decoding, JSSE → `crypto/tls` protocol and cipher-suite tables |
| `go/internal/config/config.go` | `Connector.Type`, `Connector.HTTPS`, `HTTPSConnector`, `Server.ApplicationConnectors`, `AdminConnectors`, `ShutdownGracePeriod` |
| `go/internal/config/server_keys_test.go`, `server_tls_test.go` | tests |
| `go/internal/config/testdata/yaml/server-*.yml`, `.out` | captures |
| `go/docs/configuration.md` | the `server` section, one row per 5.0.2 field |

---

### Task 1: Enumerate the fields and capture Java

**Files:**
- Create: `go/internal/config/testdata/yaml/server-*.yml`, `.out`

- [ ] **Step 1: Read** Dropwizard 5.0.2's `DefaultServerFactory`, `AbstractServerFactory`,
  `SimpleServerFactory` (only to refuse it), `HttpConnectorFactory`, `HttpsConnectorFactory`,
  `RequestLogFactory`, `ServerPushFilterFactory`, `GzipHandlerFactory` and any other factory a
  `server` field holds, plus `@PortRange`, `@MinDuration`, `@MinDataSize`, `@MaxDataSize`
  (sources via `mvn dependency:get -Dartifact=io.dropwizard:<artifact>:5.0.2:jar:sources`, into
  the scratchpad). List every JSON field (name, type, default, validation) in a scratch table.
  Check `DefaultServerFactory`'s default connectors and `shutdownGracePeriod` there.
- [ ] **Step 2: Write the cases** (CFG-01's probe format; probing `server.*` getters, extend
  `Capture.java`'s probe syntax if a list index is needed): no `server` block; `server: ~`;
  `server: {}`; `type: simple`; two application connectors (`http` 8080 and `https` 8443 with
  every HTTPS key) and two admin connectors; a connector without `type`; `type: bogus`;
  `applicationConnectors: []`; `port: 0`, `-1`, `65535`, `65536`; `bindHost` `127.0.0.1`, `::1`,
  `""`; each HTTPS key with a valid value; `keyStoreType: jks`, `JCEKS`; `keyStorePassword` without
  `keyStorePath`; `supportedProtocols: [TLSv1.2, TLSv1.3]`, `[SSLv3]`;
  `supportedCipherSuites` with a valid and an unknown name; `excludedProtocols`; `rootPath`,
  `applicationContextPath`, `adminContextPath`; three Jetty tuning keys (`maxThreads`,
  `minThreads`, `acceptQueueSize`) with valid and invalid (negative) values; `shutdownGracePeriod`
  `5s`, `0s`, `1 minute`; `requestLog: {appenders: []}`; `requestLog` with a console appender;
  `requestLog` with a custom `logFormat`; `gzip`, `serverPush`, `registerDefaultExceptionMappers`,
  `enableThreadNameFilter` (whatever 5.0.2 has); an unknown key at `server`, at a connector and
  at `requestLog`.
- [ ] **Step 3: Run `capture.sh`**, spot-check three failures with `check`, commit —
  `go/config: Java captures for the server block (CFG-07)`.

### Task 2: Connectors and the `server` block

**Files:**
- Create: `go/internal/config/server_keys.go`, `server_keys_test.go`
- Modify: `go/internal/config/config.go`, `go/internal/config/yaml_config.go` (remove the stub)

**Interfaces:**
- Consumes: CFG-05's `decoder` (`fail`, `warn`), `ValidationError`/`Violation`, the
  `decodeServer(d *decoder, n *yamldoc.Node, cfg *Config)` hook. **Read the merged signatures
  first and use them.**
- Produces:

```go
type Connector struct {
    Type     string          // type: "http" or "https" (new; Load leaves it "")
    Port     int             // port
    BindHost string          // bindHost; "" means all interfaces
    HTTPS    *HTTPSConnector // non-nil when Type is "https" (new)
}
type Server struct {
    App, Admin             Connector     // Load only (CFG-08 removes)
    TLS                    ServerTLS     // Load only (CFG-08 removes)
    ApplicationConnectors  []Connector   // server.applicationConnectors; FromYAML only
    AdminConnectors        []Connector   // server.adminConnectors; FromYAML only
    ShutdownGracePeriod    time.Duration // server.shutdownGracePeriod
}
```

- [ ] **Step 1: Write failing tests:** `TestDecodeServer_captures` over the `server-*` captures
  (or rows in CFG-05's `TestFromYAML_captures`, if that table is the natural home: follow what
  merged); `TestDecodeServer_defaults` (no block, `~`, `{}` → one `http` connector `:8080`, one
  admin `:8081`, grace period from 5.0.2's source, as the capture shows);
  `TestDecodeServer_twoOfEach`; `TestDecodeServer_refused` (`type: simple`, each context path →
  error naming the path, saying it changes URL paths); `TestDecodeServer_jettyTuning` (each tuning
  key → one warning at its path, reason `Go has no Jetty thread pools`, and an invalid value
  still fails as Java does); `TestDecodeServer_requestLog` (absent and `appenders: []` accepted;
  non-empty → error at `server.requestLog.appenders`, message
  `request log appenders are not supported yet`).
- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run TestDecodeServer`. Expected: FAIL.
- [ ] **Step 3: Implement** `decodeServer` and the connector decoding (HTTP keys only; HTTPS keys
  in Task 3, which for now are checked as known keys and left unread).
- [ ] **Step 4: Run** the same command. Expected: PASS.
- [ ] **Step 5: Commit** — `go/config: the server block's connectors (CFG-07)`.

### Task 3: HTTPS keys, protocols and cipher suites

**Files:**
- Create: `go/internal/config/server_tls.go`, `server_tls_test.go`

**Interfaces:**
- Produces:

```go
type HTTPSConnector struct {
    KeyStorePath, KeyStorePassword, KeyStoreType       string // KeyStoreType upper-cased: "JKS" or "PKCS12"
    TrustStorePath, TrustStorePassword, TrustStoreType string
    CertAlias                                          string
    NeedClientAuth, WantClientAuth, DisableSNIHostCheck bool
    SupportedProtocols, SupportedCipherSuites          []string // JSSE names as written; nil when absent
}
func tlsVersion(jsse string) (uint16, bool)       // "TLSv1.2" → tls.VersionTLS12
func tlsCipherSuite(jsse string) (uint16, bool)   // IANA/JSSE name → crypto/tls ID
```

- [ ] **Step 1: Write failing tests:** `TestHTTPSConnector_keys` (each key read, defaults from
  5.0.2: store type, `keyStoreType` default, `disableSniHostCheck`, `needClientAuth` …);
  `TestHTTPSConnector_validation` (Java's `@ValidationMethod`s and `@NotEmpty` from the
  captures); `TestHTTPSConnector_storeTypes` (`JKS`, `PKCS12` any case accepted; `JCEKS` and
  others refused naming the path and type, since the existing readers in
  `internal/management/tlsstore` open only those two); `TestTLSNames` (every name
  `tls.CipherSuites()` and `tls.InsecureCipherSuites()` know maps from its IANA name, which JSSE
  uses; `TLSv1.2`, `TLSv1.3` map; `TLSv1`, `TLSv1.1`, `SSLv3`, an unknown suite are refused
  naming the entry, e.g. `server.applicationConnectors.[1].supportedCipherSuites.[0]: cipher suite
  "X" is not supported by Go Reaper`); `TestHTTPSConnector_noSecretsInErrors`.
  Settle in the table and in a comment: TLS 1.3 suites listed in `supportedCipherSuites` are
  accepted (Go always enables all of them, which is what JSSE does by default) with no warning
  when every one is a TLS 1.3 suite Go has; `TLSv1`/`TLSv1.1` are refused (Go 1.26 can still
  speak them only with `MinVersion` lowered and a GODEBUG; serving them silently or not at all
  would both change what is exposed).
- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run 'TestHTTPSConnector|TestTLSNames'`.
  Expected: FAIL.
- [ ] **Step 3: Implement** `server_tls.go`.
- [ ] **Step 4: Run** the same command. Expected: PASS.
- [ ] **Step 5: Commit** — `go/config: HTTPS connector keys and TLS names (CFG-07)`.

### Task 4: Every field classified, fuzzing, docs

**Files:**
- Modify: `go/docs/configuration.md` (the `server` section), `go/internal/config/fuzz_test.go`
  (seed `FuzzFromYAML` with the `server-*` captures)

- [ ] **Step 1: Write `TestDecodeServer_everyFieldClassified`**: a table in the test lists every
  5.0.2 field from Task 1's enumeration (server, http connector, https connector, request log)
  with its treatment; the test asserts each one is in the decoder's known-key set (setting it
  does not give "Unrecognized field"), and that its treatment (supported, warned, refused)
  matches the decoder's.
- [ ] **Step 2: Write the `server` section of `configuration.md`**: one row per field, same
  columns as the Reaper table (key, Java type, default, `REAPER_*` variable from the image's
  `configure-server.sh` where there is one, treatment, note).
- [ ] **Step 3: Run** `cd go && make lint test build`, the fuzz target for 1m, and
  `make mutation PKG=internal/config`; kill survivors in the new files. Expected: green, ≥ 90 %.
- [ ] **Step 4: Commit** — `go/config: classify every server field; document them (CFG-07)`.

### Final self-review

Acceptance: every 5.0.2 field is classified in `configuration.md`. Report: status, head commit,
deviations from Java, judgment calls (every field classified under the rule rather than by the
spec, the TLS name decisions, captures that contradicted the plan), and notes for CFG-08 (what
`port: 0`, an empty connector list and the TLS tables mean for serving; `Load` does not fill the
new fields) and CFG-14 (the request-log error to replace, the `RequestLogFactory` fields).

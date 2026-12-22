# CFG-07: The Dropwizard `server` block

**Estimate:** 1.5d · **Depends on:** CFG-01 · **Spec:** "What each key does" (server rows)

## Why
Hand-written files declare their own connectors: several of them, HTTPS with their own stores,
and bind addresses. Ignoring any of that changes what Reaper exposes.

## Scope
- `decodeServer` in `internal/config/server_keys.go`, called by `FromYAML`.
- New types in `config`:
  - `Server.ApplicationConnectors []Connector`, `Server.AdminConnectors []Connector`,
    `Server.ShutdownGracePeriod time.Duration`.
  - `Connector{Type string /* "http" | "https" */; Port int; BindHost string; HTTPS *HTTPSConnector}`.
  - `HTTPSConnector{KeyStorePath, KeyStorePassword, KeyStoreType, TrustStorePath, TrustStorePassword, TrustStoreType, CertAlias string; NeedClientAuth, WantClientAuth, DisableSNIHostCheck bool; SupportedProtocols, SupportedCipherSuites []string}`.
- Keep the existing `Server.App`, `Admin` and `TLS` fields, filled by the old env loader as
  today. CFG-08 removes them.
- Defaults from Dropwizard 5.0.2's `DefaultServerFactory`: one `http` application connector on
  8080, one `http` admin connector on 8081, all interfaces, and a 30s shutdown grace period.
  Check each value against the 5.0.2 source.
- Enumerate every field of `DefaultServerFactory`, `AbstractServerFactory`,
  `HttpConnectorFactory`, `HttpsConnectorFactory` and `RequestLogFactory` at 5.0.2. Classify each
  under the spec's rule:
  - support everything above;
  - refuse `type: simple`, `rootPath`, `applicationContextPath` and `adminContextPath`;
  - warn on Jetty tuning keys;
  - put every field not named in the spec under the same rule, and list it in
    `go/docs/configuration.md`.
- `requestLog`: absent or `appenders: []` is accepted. Non-empty appenders fail with "request
  log appenders are not supported yet" until CFG-14 replaces that.
- Dropwizard's validation constraints (port range and so on), with captured messages.
- HTTPS protocols and cipher suites: JSSE names map to Go's `crypto/tls` names. A name Go cannot
  serve is refused by name.

## Tests
- Defaults with no `server` block.
- Two application connectors (http and https) and two admin connectors.
- Each HTTPS key.
- Refusals and warnings, with their paths.
- An unknown cipher suite.

## Acceptance criteria
- Every 5.0.2 field is classified in `go/docs/configuration.md`.

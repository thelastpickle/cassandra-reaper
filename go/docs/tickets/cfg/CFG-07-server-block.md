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

## Note from CFG-01

- **Paths use Jackson's form, with a dot before an index:** `server.applicationConnectors.[0].port`.
  Messages and tests use that form, not `[0]` without the dot.
- **Null is not always absent.** A primitive setter (`int`, `boolean`, `double`) turns an explicit
  null, `""` or `"null"` into 0 or false, and the key then passes `@NotNull`. A wrapper setter
  leaves the field null, so the getter default applies. An explicit null also replaces a
  field-initializer default with null. Tell the cases apart with `n != nil` alongside `present`.
- **Enums are case-insensitive** (`parallel`): read them with `Str()` and match by name.
- **Java reports the first error in document order.** Calling `CheckKeys` before reading values
  can report an unknown key where Java reports an earlier type error. The file is refused either
  way.
- **More captures:** `internal/config/yamldoc/testdata/jackson/Capture.java` probes getters by path
  (`@level` gives a logback level). Run `./cases.sh .`, then `./capture.sh <jar>`.
- **Polymorphic lists:** a missing or unknown `type` fails at the item's path
  (`server.applicationConnectors.[0]`). Each type then has its own key set.
- **Dropwizard durations and sizes must be text.** A bare `10` is refused. Duration units are
  case-sensitive; size units are not.

## Note from CFG-05

- **Hook:** `decodeServer(d *decoder, n *yamldoc.Node, cfg *Config)` is a stub in
  `yaml_config.go` that accepts any content. Replace it.
- **Decoder:**
  - `d.object(n, fields{...})` reads keys in document order; an unknown key gives Dropwizard's
    error.
  - `d.fail`, `d.warn(path, reason)`, `d.refuse(path, msg)` (a `*StartupError` with `Var` set to
    the path) and `d.violate(path, msg)` (a validation violation).
  - A declarative `*shape` checker handles polymorphic types with a fallback, `notNull`, a minimum
    list size and `min0`.
- **Two path forms:** Bean Validation paths print as `a[0].b`; Jackson's decode errors as `a.[0].b`.
- **Error order:** decode errors first, then validation (sorted and deduplicated as Dropwizard does),
  then refusals.
- **Enums** follow Dropwizard's fuzzy rule (any case, `-` and `.` read as `_`, or the `toString`
  value), not plain name matching.

# CFG-08: Serve every configured connector

**Estimate:** 2d · **Depends on:** CFG-07 · **Spec:** Goal 3 (several connectors, HTTPS, `bindHost`)

## Why
`api.Server` serves exactly one application listener and one admin listener today, with one TLS
setup that comes from the image's fixed settings.

## Scope
- `api.Server` listens on every `ApplicationConnectors` and `AdminConnectors` entry, each
  plain or TLS. If any bind fails, close every listener already opened, and the error names the
  address.
- A `tls.Config` per `https` connector, built from that connector's settings:
  - `tlsstore` loads the stores with their own passwords. If `KeyStoreType` or `TrustStoreType`
    is given and does not match the file, it is an error, as in Java.
  - `CertAlias` selects the key entry.
  - `NeedClientAuth` → `RequireAndVerifyClientCert`; `WantClientAuth` → `VerifyClientCertIfGiven`.
  - `SupportedProtocols` and `SupportedCipherSuites` are applied.
  - Keep the existing `DisableSNI` behavior as the `DisableSNIHostCheck` setting.
- Shutdown uses `ShutdownGracePeriod`.
- Remove `config.Server.App`, `Admin` and `TLS`. The old env loader now fills the lists: one
  connector each, plus https when `REAPER_SERVER_TLS_ENABLE` is set, with the `changeit`
  passwords as today. Docker behavior does not change.
- One startup log line per connector, giving its scheme and address.

## Tests
- Two application connectors (http and https) both serve `/ping`.
- Two admin connectors both serve `/healthcheck`.
- `bindHost: 127.0.0.1` binds only loopback.
- Client certificate: required, optional, and absent.
- A failure binding the second connector closes the first.
- The existing `internal/api` server tests pass unchanged.

## Acceptance criteria
- `go/docs/operator-dropin.md`'s `REAPER_SERVER_TLS_*` rows remain true. The operator drop-in
  flow does not change.

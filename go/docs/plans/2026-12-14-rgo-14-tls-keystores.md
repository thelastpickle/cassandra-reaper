# RGO-14 JKS/PKCS12 Keystores, Per-Cluster Truststores, Reload Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `internal/management/tlsstore` builds the Management API client `*tls.Config` from the
same Java keystores k8ssandra-operator mounts, with Java's file naming, password, trust rules and
reload, so swapping the image needs no operator change.

**Architecture:**
- `keystore.go`: read a JKS or PKCS12 file (detected by magic bytes) into client certificates and
  trusted certificates, as `java.security.KeyStore` + `KeyManagerFactory`/`TrustManagerFactory` do.
- `settings.go`: the three `REAPER_HTTP_MANAGEMENT_*` paths, Java's `useMtls` rule and
  `getTruststoreComponentPath`.
- `tlsconfig.go`: `ClientTLSConfig(settings, clusterName)` with Java's "chain verified, hostname
  not verified" rule.
- `watcher.go`: a dependency-free poll every 10 s that fires `OnChange` callbacks when a watched
  store changes (content hash), surviving k8s `..data` symlink swaps.

**Tech Stack:** Go 1.26; `github.com/pavlo-v-chernykh/keystore-go/v4` **v4.6.0** (JKS) and
`software.sslmate.com/src/go-pkcs12` **v0.8.0** (PKCS12). Justification for the README's
dependency rule: cert-manager, which issues the operator's stores, writes JKS with exactly
keystore-go v4.6.0 and PKCS12 with exactly go-pkcs12 v0.8.0 (its `go.mod`); both are small,
stdlib-only, and maintained. `keytool` (Java 17) generates committed test stores.

**Spec:** `go/docs/tickets/RGO-14-tls-keystores.md`; design spec "Management API TLS"
(option a).

Java source: `src/server/src/main/java/io/cassandrareaper/management/http/HttpManagementConnectionFactory.java`
(constructor lines ~107–122, `connectImpl` lines ~190–245, `createSslContext`, `getTrustManagers`,
`getTruststoreComponentPath`, `createSslWatcher`, `clearHttpConnections`).

Facts established while planning:
- **Password:** the constant `KEYSTORE_PASSWORD = "changeit"`, used for the store and the key,
  for both keystore and truststore. No env var.
- **Store type:** `KeyStore.getInstance(KeyStore.getDefaultType())`: PKCS12 on Java 17, with JKS
  auto-detection.
- **`useMtls`** = keystore non-empty **or** truststoresDir non-empty. A truststore alone gives
  plain `http`.
- **Paths:** if the node's cluster name is `""` or truststoresDir is unset (`""` in Go, null in
  Java) → the global truststore/keystore paths; else `<dir>/<cluster>-truststore.jks` and
  `<dir>/<cluster>-keystore.jks`. No normalisation of the cluster name, no fallback to the global
  stores if a per-cluster file is missing (the load fails). Paths are made absolute.
- **Hostname:** Java installs `hostnameVerifier((h, s) -> true)`: the chain is verified against
  the truststore, the host name is not.
- **Reload:** Java watches the keystore's parent dir, the truststore's parent dir (only when the
  keystore is also set and the dirs differ) and the truststores dir (only if it is a directory at
  startup; any `*.jks` event). On a change it logs Info `Detected change in the SSL/TLS
  certificates, reloading.` and clears all cached connections; new connections build a new
  `SSLContext`.

## Global Constraints

- **Branch.** `rgo-14-tls-keystores`, already created from `go-rewrite`, with this plan
  committed. Commit per task, `go/tlsstore: ... (RGO-14)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** `// Java: HttpManagementConnectionFactory.<method>` above each port; each file
  opens with a short parity note.
- **Production code imports no test helpers.** Test-store generation lives in `_test.go` files
  and `testdata/`.

## Decisions (builder's calls)

1. **API.**

   ```go
   const Password = "changeit"                    // Java KEYSTORE_PASSWORD
   const KeystoreComponent, TruststoreComponent = "keystore.jks", "truststore.jks"

   type Settings struct{ Keystore, Truststore, TruststoresDir string } // from config.HTTPManagement
   func (s Settings) UseTLS() bool                                      // Java useMtls
   func (s Settings) ComponentPath(clusterName, component string) (string, error) // absolute

   type Store struct {
       Certificates []tls.Certificate   // one per private-key entry, alias order
       Trusted      []*x509.Certificate // trusted-cert entries, plus chain[0] of each key entry
   }
   func LoadStore(path, password string) (*Store, error)               // JKS or PKCS12 by magic
   func ClientTLSConfig(s Settings, clusterName string) (*tls.Config, error)
   ```

2. **Format detection.** First 4 bytes `FE ED FE ED` → JKS (keystore-go, store and key
   password `Password`); `CE CE CE CE` → error `JCEKS keystores are not supported`; first byte
   `0x30` → PKCS12 (go-pkcs12: `DecodeChain` for key entries, `DecodeTrustStore` for
   certificate-only stores; a file with both kinds of entries must load both). Anything else →
   error naming the path.
3. **Trust set = Java's.** JDK's `TrustManagerFactory` over a `KeyStore` trusts every
   trusted-certificate entry and the first certificate of every private-key entry. Port that.
   An empty trust set is an error (`no trusted certificates in <path>`). Java accepts it and
   every handshake fails later; failing at load is a deviation that only moves the error earlier.
4. **Verification without host name.** `ClientTLSConfig` sets `InsecureSkipVerify: true` and a
   `VerifyConnection` that runs `x509.Verify` with `Roots` = the trust set, `Intermediates` =
   `PeerCertificates[1:]`, `KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}`, and no
   `DNSName`. `MinVersion` stays Go's default. `Certificates` = the keystore's.
   Add the comment `// Java: hostnameVerifier((hostname, session) -> true)`.
5. **The keystore must hold a key** when TLS is on; `ClientTLSConfig` errors otherwise (Java's
   `KeyManagerFactory` would produce no client cert and the mTLS handshake would fail later; we
   fail earlier with a clearer message). If `UseTLS()` is false, `ClientTLSConfig` returns
   `nil, nil`.
6. **Watcher.**

   ```go
   func NewWatcher(s Settings, interval time.Duration) *Watcher // interval 0 → 10s
   func (w *Watcher) OnChange(f func())                         // callbacks run in registration order
   func (w *Watcher) Poll() bool                                 // one check; true if changed; fires callbacks
   func (w *Watcher) Run(ctx context.Context)                    // Poll every interval until ctx done
   ```

   - Watched: the keystore file (if set), the truststore file (if set), and every `*.jks` entry
     of the truststores dir (if it is a directory when `NewWatcher` runs; the set of names is
     part of the fingerprint, so CREATE and DELETE count).
   - Fingerprint per file: sha256 of its contents read through the path (so a `..data` symlink
     swap is seen), or a "missing" marker. The first `Poll` after `NewWatcher` compares with the
     fingerprint taken in `NewWatcher`.
   - On change: log Info `Detected change in the SSL/TLS certificates, reloading.` with
     `slog.Default()`, then run the callbacks.
   - Deviation: Java watches the truststore's directory only when the keystore is also set; Go
     polls every configured file. It can only cause an extra reload.
7. **Test stores.**
   - `testdata/gen.sh` uses `keytool` (and `openssl` only if `keytool` can't do a step) to make,
     with validity 36500 days and password `changeit`: a CA; a server cert for `127.0.0.1`
     **and** a server cert for `wrong.example` (both signed by the CA, EKU serverAuth); a client
     cert; then `keystore.jks`/`truststore.jks` (JKS) and `keystore.p12`/`truststore.p12`
     (PKCS12), plus PEM copies of the server certs/keys for `httptest`. A second CA (`other-ca`)
     gives `other-truststore.jks` for the reload test. Commit the outputs and the script.
   - cert-manager's layout is reproduced in Go inside tests (`certmanager_test.go`): build stores
     with keystore-go (`PrivateKeyEntry` alias `certificate` with the chain, `TrustedCertificateEntry`
     alias `ca`) and go-pkcs12 (`Modern2023.Encode` and `LegacyRC2.Encode`, and
     `Modern2023.EncodeTrustStore`), password `changeit`, written to `t.TempDir()`.

## Review Focus

1. **mTLS against a server that requires a client cert**, from both keytool stores and both
   cert-manager-style stores. (Task 2: `TestClientTLSConfig_mTLS/*`.)
2. **Host name not checked, chain still checked:** a server cert for `wrong.example` signed by
   the CA is accepted at `127.0.0.1`; a self-signed cert is refused. (Task 2.)
3. **Per-cluster resolution:** cluster `prod` with a dir → `<dir>/prod-truststore.jks`; cluster
   `""` → global; dir `""` → global; a cluster name with a space or `/` is used as is (Java does
   no normalisation); a missing per-cluster file is an error, not a fallback. (Task 1.)
4. **Symlink-swap reload:** a `..data` → `..2026_01` layout with `truststore.jks` →
   `..data/truststore.jks`; swapping `..data` to a dir with `other-truststore.jks` contents makes
   `Poll` return true once, then false; new `ClientTLSConfig` calls trust the new CA. (Task 3.)
5. **Wrong password or corrupt file** gives an error naming the path, never a panic; a JCEKS
   magic gives the JCEKS message. (Task 1.)

## File Structure

```
go/internal/management/tlsstore/
  keystore.go           create: Store, LoadStore, Password, component names
  keystore_test.go      create
  settings.go           create: Settings, UseTLS, ComponentPath
  settings_test.go      create
  tlsconfig.go          create: ClientTLSConfig
  tlsconfig_test.go     create
  certmanager_test.go   create: cert-manager-style store builders
  watcher.go            create: Watcher
  watcher_test.go       create
  testdata/gen.sh       create
  testdata/*            generated by gen.sh, committed
go/go.mod, go/go.sum    modify: the two libraries
```

---

### Task 1: Store loading and path rules

**Interfaces:**
- Produces: decision 1's `Password`, component constants, `Settings`, `UseTLS`, `ComponentPath`,
  `Store`, `LoadStore`.

- [ ] **Step 1: Generate test stores.** Write and run `testdata/gen.sh`; commit its outputs with
  the tests in Step 5.
- [ ] **Step 2: Write the failing tests:**
  - `TestLoadStore`: keytool JKS and PKCS12 keystores → one certificate with a private key and
    the CA in `Trusted` (chain[0] rule: the client cert itself is in `Trusted`); truststores → the
    CA, no certificates; cert-manager-style JKS and both PKCS12 encodings → same results; wrong
    password, truncated file, random bytes, JCEKS magic → errors containing the path (Review
    Focus 5).
  - `TestSettings_UseTLS`: Java's rule, including truststore-only → false.
  - `TestSettings_ComponentPath`: Review Focus 3, plus absolute-path conversion of a relative
    global path.
- [ ] **Step 3: Run them.** `cd go && go test ./internal/management/tlsstore/ -v`. Expected: build failure.
- [ ] **Step 4: Implement** `keystore.go` and `settings.go`; `go get` the two libraries at the
  pinned versions.
- [ ] **Step 5: Run the tests.** Expected: PASS. Commit:
  `go/tlsstore: load JKS and PKCS12 stores with Java's password and path rules (RGO-14)`.

### Task 2: Client TLS config

**Interfaces:**
- Consumes: Task 1.
- Produces: `ClientTLSConfig`, used by RGO-18 for `http.Transport.TLSClientConfig`.

- [ ] **Step 1: Write the failing tests** (`tlsconfig_test.go`): an `httptest.NewUnstartedServer`
  with `ClientAuth: tls.RequireAndVerifyClientCert`, `ClientCAs` = the CA, server cert from the
  PEM copies; `TestClientTLSConfig_mTLS` with four sub-tests (Review Focus 1);
  `TestClientTLSConfig_hostnameNotVerified` and `TestClientTLSConfig_untrustedRefused` (Review
  Focus 2); `TestClientTLSConfig_noTLS` (`UseTLS` false → nil, nil);
  `TestClientTLSConfig_keystoreWithoutKey` (decision 5); `TestClientTLSConfig_perCluster`
  (the dir holds `prod-keystore.jks`/`prod-truststore.jks` copies).
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `tlsconfig.go`.**
- [ ] **Step 4: Run them.** Expected: PASS. Commit:
  `go/tlsstore: build Management API client TLS config with Java's trust rules (RGO-14)`.

### Task 3: Reload watcher

**Interfaces:**
- Consumes: Task 1's `Settings`.
- Produces: decision 6's `Watcher`, used by RGO-18 to drop cached clients.

- [ ] **Step 1: Write the failing tests** (`watcher_test.go`): no change → `Poll` false;
  rewrite the keystore → true once, callbacks run in order; Review Focus 4 (symlink swap);
  create and delete `x.jks` in the truststores dir → true each time; a non-`.jks` file in the
  dir → false; `Run` with a 10 ms interval fires a callback and returns when the context is
  cancelled (deadline 5 s); a truststores dir that doesn't exist at `NewWatcher` is not watched.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `watcher.go`.**
- [ ] **Step 4: Run them** with `-race`. Expected: PASS. Commit:
  `go/tlsstore: poll keystores and truststores for changes (RGO-14)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Scope 1–6, the three test bullets and the acceptance criterion
  each map to a test or a decision.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 5 and 6), the library
  justification, judgment calls, and the API for RGO-18 (`ClientTLSConfig`, `Watcher.OnChange`)
  and RGO-35 (`LoadStore` for `REAPER_SERVER_TLS_*`, same password). Do not merge or push.

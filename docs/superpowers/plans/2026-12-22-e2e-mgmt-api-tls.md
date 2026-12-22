# Management API TLS e2e Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A separate e2e suite (`go/e2e/tls`, `make e2e-tls`) in which two Cassandra nodes serve the Management API over mutual TLS and the Go Reaper repairs through it with global and per-cluster stores, and is refused when either side's certificate is untrusted.

**Architecture:** One compose project (`reaper-e2e-tls`): two Cassandra nodes with `MGMT_API_TLS_*` set, four Go Reaper containers with different store settings, committed certificate fixtures mounted read-only. A Go test package with its own `TestMain` (copied, trimmed start-up helpers) reuses the exported `e2e.Client`, `e2e.Poll`, `e2e.UnexpectedErrors`, `e2e.LogLines`. Its own Make target and CI job.

**Tech Stack:** Go 1.26 tests (`//go:build e2e`), Docker Compose v2, `k8ssandra/cass-management-api:4.1.12` (digest pinned), keytool (JDK 17+) and openssl for fixtures.

**Spec:** `docs/superpowers/specs/2026-12-22-e2e-mgmt-api-tls-design.md`

## Global Constraints

- Store password `changeit` (Java's `KEYSTORE_PASSWORD`); Reaper store files are JKS.
- Cassandra image: `${E2E_CASSANDRA_IMAGE:-k8ssandra/cass-management-api:4.1.12@sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf}`; no `USE_MGMT_API` (RGO-46).
- Reaper image: `${E2E_GO_IMAGE:-cassandra-reaper:e2e-go}` (same tag as `make e2e`).
- Compose project `reaper-e2e-tls`; ports published on `127.0.0.1` with random host ports.
- Stored cluster name `testcluster`; per-cluster Reaper registers with `seedHost=cassandra-1@testcluster`.
- Keyspaces `e2e_tls_global`, `e2e_tls_dir`: `SimpleStrategy` RF 2, tables `t1`, `t2` `(id int PRIMARY KEY, v text)`.
- Repairs: full subrange, `segmentCountPerNode=4`, `repairParallelism=PARALLEL`, DONE within 10 minutes, every segment DONE.
- `make e2e` behaviour unchanged (must not run `./e2e/tls`). No change to Reaper's product code or its logging (Java parity; the per-hostname cache is issue #1775).
- Out of scope: certificate rotation, Reaper's own server TLS, CQL TLS, metrics TLS, Java Reaper.

## Review Focus

1. **TLS 1.3 client-certificate rejection surfacing as EOF/reset.** With TLS 1.3 the server checks the client certificate after the client finished its handshake, so the refusal may reach Reaper as `remote error: tls: ...` or as a bare `EOF`. Test03's cause regex must match what is really logged; if it is only `EOF`/`connection reset`, stop and report (do not widen the regex to match any error). Owned by Task 4.
2. **Management API not enforcing client certificates.** If `--tlscacert` does not make client auth mandatory, `reaper-badclient` registers. Test03 then fails; report it, do not drop the test. Owned by Task 4.
3. **Stored cluster name differs from the `@` name.** Registration uses `testcluster-*` files, every later connection uses the stored name; if the stored name were not `testcluster`, registration passes and the repair fails to connect. Test02 asserts `GET /cluster/testcluster` answers 200 before starting the run. Owned by Task 3.
4. **Server key unreadable or in the wrong format for the Management API** (non-PKCS8 PEM, file mode). Symptom: node healthy (nodetool) but every Reaper registration fails. Task 1's test asserts `server-key.pem` starts with `-----BEGIN PRIVATE KEY-----`; Task 2's Test01 registers and would show it.
5. **`make e2e` picking up the new package.** Task 5 verifies with `go list -tags e2e` on the narrowed pattern.

---

## File Structure

| File | Responsibility |
|---|---|
| `go/e2e/tls/doc.go` | untagged package doc (`package tlse2e`) so `./...` tools see a package |
| `go/e2e/tls/certs/gen.sh` | regenerates every fixture below |
| `go/e2e/tls/certs/{ca,other-ca,server}.pem`, `server-key.pem` | node side |
| `go/e2e/tls/certs/global/{keystore,truststore}.jks` | `reaper-global` |
| `go/e2e/tls/certs/dir/{testcluster,badclient,badserver}-{keystore,truststore}.jks` | per-cluster Reapers |
| `go/e2e/tls/certs_test.go` | untagged unit test: the fixtures have the trust relations the scenarios rely on |
| `go/e2e/tls/compose.yaml` | the stack |
| `go/e2e/tls/env_test.go` | `//go:build e2e`: TestMain, compose helpers, data, Reaper clients |
| `go/e2e/tls/helpers_test.go` | `//go:build e2e`: scenario/log/run helpers keyed by Reaper service |
| `go/e2e/tls/tls_test.go` | `//go:build e2e`: Test01–Test04 |
| `go/e2e/tls/README.md` | suite docs |
| `go/Makefile`, `.github/workflows/go-e2e.yml`, `go/e2e/README.md` | wiring and docs |

---

### Task 1: Certificate fixtures

**Files:**
- Create: `go/e2e/tls/doc.go`, `go/e2e/tls/certs/gen.sh`, the fixtures listed above, `go/e2e/tls/certs_test.go`

**Interfaces:**
- Consumes: `tlsstore.LoadStore(path, password string) (*tlsstore.Store, error)` and `tlsstore.Password` from `github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore` (`Store.Certificates []tls.Certificate` with `Leaf` set, `Store.Trusted []*x509.Certificate`).
- Produces: the fixture paths above (relative to `go/e2e/tls/certs`), used by Task 2's compose file.

- [ ] **Step 1: Write the failing test** `certs_test.go` (package `tlse2e`, no build tag):

```go
// helper: verify(t, leaf *x509.Certificate, roots ...*x509.Certificate) error
// using x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}

func TestFixtures(t *testing.T) {
	ca, otherCA := readPEM(t, "certs/ca.pem"), readPEM(t, "certs/other-ca.pem")
	server := readPEM(t, "certs/server.pem")
	// node side
	must(verify(t, server, ca))
	mustFail(verify(t, server, otherCA))
	key, _ := os.ReadFile("certs/server-key.pem")
	if !bytes.HasPrefix(key, []byte("-----BEGIN PRIVATE KEY-----")) { t.Error("server key is not PKCS8 PEM") }
	// Reaper side: client leaf (Certificates[0].Leaf) and truststore roots (Trusted)
	for _, c := range []struct{ ks, ts string; clientCA, trustedCA *x509.Certificate }{
		{"global/keystore.jks", "global/truststore.jks", ca, ca},
		{"dir/testcluster-keystore.jks", "dir/testcluster-truststore.jks", ca, ca},
		{"dir/badclient-keystore.jks", "dir/badclient-truststore.jks", otherCA, ca},
		{"dir/badserver-keystore.jks", "dir/badserver-truststore.jks", ca, otherCA},
	} {
		// LoadStore both; exactly one key entry in ks;
		// leaf verifies against c.clientCA and NOT against the other CA;
		// server verifies against ts.Trusted iff c.trustedCA == ca
	}
}
```

- [ ] **Step 2: Run** `cd go && go test ./e2e/tls/ -run TestFixtures -v` — Expected: FAIL (files missing).

- [ ] **Step 3: Write `certs/gen.sh`** modelled on `internal/management/tlsstore/testdata/gen.sh` (same `make_ca`/`make_leaf`/`export_pem` helpers, `PW=changeit`, `DAYS=36500`, `set -euo pipefail`, deletes and rewrites every output). CAs `ca` (CN `Reaper TLS e2e CA`) and `other-ca` (CN `Reaper TLS e2e Other CA`); leaves `server` (CN `cassandra`, signed by `ca`, `eku=serverAuth`), `client` (CN `reaper-client`, by `ca`, `eku=clientAuth`), `badclient` (CN `reaper-client`, by `other-ca`, `eku=clientAuth`). `server.pem`/`server-key.pem` via `export_pem` (PKCS8 through `openssl pkey`). JKS stores via `keytool -importkeystore -deststoretype JKS` for keystores (one key entry, chain to its CA) and `keytool -importcert -storetype JKS` for truststores. `global/*` and `dir/testcluster-*` hold the same content; `badclient-truststore.jks` trusts `ca`; `badserver-keystore.jks` = client key, `badserver-truststore.jks` trusts `other-ca` only. Header comment lists outputs as the testdata script does. Run it; `chmod 0644` every output.

- [ ] **Step 4: Write `doc.go`**: `// Package tlse2e is the end-to-end suite for Reaper against a Management API that requires mutual TLS. See README.md.` / `package tlse2e`.

- [ ] **Step 5: Run** `cd go && go test ./e2e/tls/ -v && go vet ./e2e/tls/` — Expected: PASS.

- [ ] **Step 6: Commit** `git add go/e2e/tls && git commit -m "go/e2e/tls: certificate fixtures for the Management API TLS suite"`

---

### Task 2: Stack, start-up and the global-stores repair (Test01) + `make e2e-tls`

**Files:**
- Create: `go/e2e/tls/compose.yaml`, `go/e2e/tls/env_test.go`, `go/e2e/tls/helpers_test.go`, `go/e2e/tls/tls_test.go`
- Modify: `go/Makefile` (new target after `e2e`)

**Interfaces:**
- Consumes: `e2e.NewClient(baseURL string) *e2e.Client`, `(*Client).Login`, `.Do(ctx, method, path, url.Values) (int, []byte, error)`, `.Call(ctx, method, path, url.Values, out any) error`, `e2e.Poll(ctx, what string, interval, limit time.Duration, cond func() (bool, error)) error`, `e2e.UnexpectedErrors(logs string, since time.Time, expected []*regexp.Regexp) []string`, `e2e.LogLines(logs string, since time.Time, re *regexp.Regexp) []string` (import `github.com/thelastpickle/cassandra-reaper/go/e2e`).
- Produces (package `tlse2e`, tagged files):
  - consts `composeProject = "reaper-e2e-tls"`, `clusterName = "testcluster"`, `owner = "e2e-tls"`, `ksGlobal = "e2e_tls_global"`, `ksDir = "e2e_tls_dir"`; `nodes = []string{"cassandra-1", "cassandra-2"}`; `reaperServices = []string{"reaper-global", "reaper-dir", "reaper-badclient", "reaper-badserver"}`
  - `var reapers map[string]*e2e.Client` (logged-in, by service)
  - `compose(args ...string) (string, error)`, `composeIn(stdin *strings.Reader, args ...string) (string, error)` (both `-f compose.yaml -p reaper-e2e-tls`), `composeLogs(tail string)`
  - `scenario(t *testing.T, svc string, expected ...*regexp.Regexp)` — as `e2e/helpers_test.go`'s, reading `svc`'s log
  - `reaperLogLines(t *testing.T, svc string, since time.Time, re *regexp.Regexp) []string`
  - `register(t *testing.T, svc, seedHost string) (status int, body string)` — `POST /cluster?seedHost=...` via `Do`, 2-minute context
  - `repairToDone(t *testing.T, svc, keyspace string)` — create run (`clusterName`, `keyspace`, `owner`, `cause=e2e-tls`, `repairParallelism=PARALLEL`, `segmentCountPerNode=4`, `intensity=1.0`), `PUT /repair_run/{id}/state/RUNNING`, poll every 2 s up to 10 min to DONE (fail at once on ERROR/ABORTED/DELETED), then assert every segment of `GET /repair_run/{id}/segments` is DONE
  - `assertNodesUp(t *testing.T, svc string)` — `GET /cluster/testcluster` lists both nodes `NORMAL - UP` (struct as `e2e/scenarios_env_test.go` Test01)

- [ ] **Step 1: Write `compose.yaml`.** `x-cassandra` anchor as `go/e2e/compose.yaml` (env `MAX_HEAP_SIZE: 500M`, `HEAP_NEWSIZE: 100M`, `CASSANDRA_SEEDS: cassandra-1`, nodetool `Mode: NORMAL` healthcheck, same timings) plus `MGMT_API_TLS_CA_CERT_FILE: /certs/ca.pem`, `MGMT_API_TLS_CERT_FILE: /certs/server.pem`, `MGMT_API_TLS_KEY_FILE: /certs/server-key.pem`, volume `./certs:/certs:ro`; no published ports needed for nodes. `cassandra-2` depends on `cassandra-1` healthy. `x-reaper` anchor: env `REAPER_STORAGE_TYPE: memory`, `REAPER_HTTP_MANAGEMENT_ENABLE: "true"`, `REAPER_AUTH_ENABLED: "true"`, `REAPER_AUTH_USER/PASSWORD: admin`, `JWT_SECRET: e2e-tls-suite-secret-0123456789-0123456789-abcd`, `TZ: UTC`, `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS: "10"`; volume `./certs:/certs:ro`; port `127.0.0.1::8080`; depends on `cassandra-2` healthy. Services: `reaper-global` (+ `REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH: /certs/global/keystore.jks`, `REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH: /certs/global/truststore.jks`); `reaper-dir`, `reaper-badclient`, `reaper-badserver` (each + `REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR: /certs/dir` only). Header comment: why four Reapers (per-hostname connection cache, #1775) and why no `USE_MGMT_API`.

- [ ] **Step 2: Write `env_test.go`** following `go/e2e/env_test.go`: `TestMain` → `runMain` with steps `compose` (`down -v --remove-orphans`, `up -d`, then wait until both nodes see 2 `UN` in `nodetool status`, 5 min, fail fast on stopped services), `schema and data` (retry schema for up to 60 s as `loadData`; COPY 2000 rows from a generated CSV into both tables of both keyspaces on `cassandra-1`; `nodetool flush` on both nodes), `reapers` (for each service: `compose port <svc> 8080`, wait `/ping` → 204 for 2 min, `e2e.NewClient`, `Login("admin","admin")`). Honour `E2E_KEEP=1` (no `down` at exit). On failure print `composeLogs("100")`, after a failed `m.Run()` `composeLogs("200")`. No `E2E_REUSE`. No registration in TestMain (scenarios register).

- [ ] **Step 3: Write `helpers_test.go`** with the Produces helpers above.

- [ ] **Step 4: Write `tls_test.go` Test01** (file comment: scenarios run in source order):

```go
// Test01_global_repair: with the global keystore and truststore, Reaper registers the cluster
// over mTLS, sees both nodes and repairs to DONE.
func Test01_global_repair(t *testing.T) {
	scenario(t, "reaper-global")
	if st, body := register(t, "reaper-global", "cassandra-1"); st < 200 || st > 299 {
		t.Fatalf("register: %d %s", st, body)
	}
	assertNodesUp(t, "reaper-global")
	repairToDone(t, "reaper-global", ksGlobal)
}
```

- [ ] **Step 5: Add `e2e-tls` to `go/Makefile`** after `e2e` (add to `.PHONY`), comment in the style of the `e2e` one:

```make
e2e-tls:
ifneq ($(E2E_SKIP_IMAGE),1)
	$(MAKE) image VERSION=e2e IMAGE=$(E2E_GO_IMAGE)
endif
	E2E_GO_IMAGE=$(E2E_GO_IMAGE) go test -tags e2e -count=1 -timeout 30m -v ./e2e/tls/...
```

- [ ] **Step 6: Run** `cd go && go vet -tags e2e ./e2e/tls/ && make e2e-tls` — Expected: `--- PASS: Test01_global_repair` and the run DONE. If registration fails, read the `reaper-global` and node logs (Review Focus 4) before changing anything.

- [ ] **Step 7: Commit** `go/e2e/tls/{compose.yaml,env_test.go,helpers_test.go,tls_test.go}`, `go/Makefile` — `"go/e2e/tls: two-node mTLS stack, repair with the global stores"`

---

### Task 3: Per-cluster stores repair (Test02)

**Files:** Modify `go/e2e/tls/tls_test.go`

**Interfaces:** Consumes Task 2's `scenario`, `register`, `assertNodesUp`, `repairToDone`, `ksDir`.

- [ ] **Step 1: Write Test02**:

```go
// Test02_per_cluster_repair: with only REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR, Reaper picks
// testcluster-keystore.jks / testcluster-truststore.jks: by the @name at registration, by the
// stored cluster name afterwards (Review Focus 3: the two must agree).
func Test02_per_cluster_repair(t *testing.T) {
	scenario(t, "reaper-dir")
	if st, body := register(t, "reaper-dir", "cassandra-1@"+clusterName); st < 200 || st > 299 {
		t.Fatalf("register: %d %s", st, body)
	}
	assertNodesUp(t, "reaper-dir") // GET /cluster/testcluster must answer 200
	repairToDone(t, "reaper-dir", ksDir)
}
```

- [ ] **Step 2: Run** `cd go && make e2e-tls E2E_SKIP_IMAGE=1` — Expected: Test01 and Test02 PASS.

- [ ] **Step 3: Commit** — `"go/e2e/tls: repair with per-cluster stores"`

---

### Task 4: Refusals (Test03, Test04)

**Files:** Modify `go/e2e/tls/tls_test.go`, `go/e2e/tls/helpers_test.go`

**Interfaces:**
- Produces: `assertRefused(t *testing.T, svc, name string, cause *regexp.Regexp)` in `helpers_test.go`: `since := time.Now()`; `register(t, svc, "cassandra-1@"+name)` must not be 2xx (log the status and body with `t.Logf`); `GET /cluster` on `svc` must return `[]`; `reaperLogLines(t, svc, since, regexp.MustCompile(`msg="?Unreachable host`))` must be non-empty and every line must match `cause`.
- Expected ERROR for both scenarios: `regexp.MustCompile(`failed to find cluster with seed hosts`)` with the reason comment "registration through an untrusted TLS peer is refused; the cause is on the INFO line".

- [ ] **Step 1: Write the tests**:

```go
var expectRefusal = regexp.MustCompile(`failed to find cluster with seed hosts`)

// Test03_untrusted_client_refused: the nodes do not trust badclient's client certificate (signed
// by other-ca); its truststore is the good one, so only the client side can fail.
func Test03_untrusted_client_refused(t *testing.T) {
	scenario(t, "reaper-badclient", expectRefusal)
	assertRefused(t, "reaper-badclient", "badclient", regexp.MustCompile(`remote error: tls|bad certificate|certificate required|unknown ca`))
}

// Test04_untrusted_server_refused: badserver trusts only other-ca, so it rejects the nodes'
// certificate; its client certificate is the good one.
func Test04_untrusted_server_refused(t *testing.T) {
	scenario(t, "reaper-badserver", expectRefusal)
	assertRefused(t, "reaper-badserver", "badserver", regexp.MustCompile(`x509|unknown authority|certificate signed by`))
}
```

- [ ] **Step 2: Run** `cd go && make e2e-tls E2E_SKIP_IMAGE=1` — Expected: all four PASS. If Test03 registers successfully (Review Focus 2) or its INFO line only says `EOF`/`connection reset` (Review Focus 1): stop, keep the test, report the exact log line to your human partner. Do not widen the regex beyond TLS-specific text.

- [ ] **Step 3: Commit** — `"go/e2e/tls: untrusted client and server certificates are refused"`

---

### Task 5: Wiring and docs

**Files:**
- Modify: `go/Makefile` (`e2e` target), `.github/workflows/go-e2e.yml`, `go/e2e/README.md`
- Create: `go/e2e/tls/README.md`

- [ ] **Step 1: Narrow `make e2e`**: `./e2e/...` → `./e2e` in the `e2e` target's `go test` line (lint/vuln keep `./e2e/...`).

- [ ] **Step 2: Verify** `cd go && go list -tags e2e ./e2e` prints only `github.com/thelastpickle/cassandra-reaper/go/e2e`, and `make lint` passes (it vets and staticchecks `./e2e/...` with the tag, so it covers `e2e/tls`).

- [ ] **Step 3: CI job** `e2e-tls` in `go-e2e.yml`, alongside `e2e`: same checkout/setup-go steps, `timeout-minutes: 40`, `make -C go e2e-tls` with `E2E_KEEP: '1'`, on failure collect `docker compose -f compose.yaml -p reaper-e2e-tls logs --no-color --timestamps` from `go/e2e/tls` into `e2e-tls-logs.txt` and upload as artifact `e2e-tls-logs`. Update the header comment to mention the TLS suite. Validate YAML: `python3 -c 'import yaml,sys; yaml.safe_load(open(".github/workflows/go-e2e.yml"))'`.

- [ ] **Step 4: `go/e2e/tls/README.md`** in the style of `go/e2e/README.md`: running it (`make e2e-tls`, `E2E_SKIP_IMAGE=1`, `E2E_KEEP=1`, `E2E_GO_IMAGE`, `E2E_CASSANDRA_IMAGE`), the environment table (nodes with `MGMT_API_TLS_*`; the four Reapers and their store settings), the fixtures and `certs/gen.sh`, the scenarios table, durations measured in Tasks 2–4 (fill from the real run), and a "Known limitation" paragraph: connections are cached per hostname regardless of cluster name (Java parity, #1775), hence one Reaper per refusal case. Not covered: rotation, Reaper server TLS, CQL TLS, metrics TLS.

- [ ] **Step 5: `go/e2e/README.md`**: replace the "TLS to the Management API" bullet under "Not covered here" with a pointer to [`tls/`](tls/README.md) and remove the claim that the operator suite sets up the mTLS keystores (its `check.sh` reports TLS as SKIP).

- [ ] **Step 6: Run the whole suite once more** `cd go && make e2e-tls E2E_SKIP_IMAGE=1 && make test` — Expected: four scenarios PASS, unit tests PASS.

- [ ] **Step 7: Commit** — `"go/e2e/tls: make and CI wiring, docs"`

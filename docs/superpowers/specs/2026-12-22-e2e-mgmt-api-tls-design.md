# E2E: Reaper repairs through a TLS Management API

Date: 2026-12-22. Branch: `go-rewrite`. Status: design.

## Intent

No test anywhere runs the Go Reaper against a Management API that only accepts mutual TLS. The
compose suite (`go/e2e`) uses plain HTTP; its README says TLS is covered by the operator suite
(RGO-49), but `go/e2e/operator/check.sh` reports it as SKIP (no `httpManagement.keystores` in that
config). The TLS code (`internal/management/tlsstore`, `internal/management/httpproxy`) is only
unit-tested against local `httptest` servers.

This adds an end-to-end suite where a real two-node Cassandra cluster serves the Management API
over mTLS, and Reaper registers the cluster and runs repairs to DONE through it, with the global
stores and with per-cluster stores, and is refused when either side's certificate is not trusted.

## Goals

- Repair to DONE over mTLS with the global stores (`REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH`,
  `REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH`).
- Repair to DONE over mTLS with per-cluster stores (`REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR`,
  `<cluster>-keystore.jks` / `<cluster>-truststore.jks`).
- Registration is refused when the nodes do not trust Reaper's client certificate, and when Reaper
  does not trust the nodes' server certificate.
- Two Cassandra nodes (the minimum for a repair to have a replica to sync with).
- Runs as its own target and CI job, so the existing suite's time (about 42 of 60 minutes) is
  unchanged.

## Non-goals

- Certificate rotation / store reload (the `tlsstore.Watcher`): out of scope, decided.
- TLS on Reaper's own REST port (`REAPER_SERVER_TLS_*`), CQL TLS, metrics TLS
  (`REAPER_MGMT_API_METRICS_TLS`).
- Pause/resume, restart, schedules, incremental: the plain-HTTP suite covers them; the transport
  is the only thing that differs here.
- Java Reaper: Go only.
- Changing the per-hostname connection cache (see Environment). Decided 2026-12-22: keep the
  current behaviour (Java parity), file it as a separate bug, and note it in `go/e2e/tls/README.md`.

## Anti-goals

- Making the existing `make e2e` slower or switching it to TLS (plain HTTP is what most users run).
- A test that passes without TLS actually being enforced: each refusal case must fail on a
  certificate that is not trusted, not on some unrelated misconfiguration (see "Proving
  enforcement").

## Approaches considered

1. **Separate package `go/e2e/tls`** with its own compose file, `make e2e-tls`, and its own CI job
   running in parallel with the existing one. Picked: no added time on the existing suite, a TLS
   failure is its own CI signal. Cost: a second job; some start-up helpers that live in
   `_test.go` files of package `e2e` are copied or moved.
2. Second compose stack inside the existing `go test` run, after the current scenarios. Rejected:
   about +10 minutes on a suite already near its 60-minute timeout.
3. Switch the existing stack to TLS. Rejected: loses plain-HTTP coverage.

## Facts the design rests on (checked)

- The image's entrypoint (`k8ssandra/cass-management-api:4.1.12`, `/docker-entrypoint.sh`) passes
  `MGMT_API_TLS_CA_CERT_FILE`, `MGMT_API_TLS_CERT_FILE`, `MGMT_API_TLS_KEY_FILE` to the Management
  API server as `--tlscacert/--tlscert/--tlskey` independently of `USE_MGMT_API`, so the nodes can
  keep running without `USE_MGMT_API` (RGO-46) as in the existing suite.
- Reaper verifies the server's chain against its truststore but not the hostname
  (`tlsstore/tlsconfig.go:57`, as Java). One server certificate serves both nodes; no IP SANs.
- Reaper uses https and mTLS when a keystore or a truststores dir is set
  (`tlsstore.Settings.UseTLS`); a truststore alone means plain http, as in Java.
- Per-cluster stores are looked up by `core.Node.ClusterName`
  (`httpproxy/factory.go:241` → `Settings.ComponentPath`). At registration that is the name after
  `@` in `seedHost` (`api/cluster.go:438`), empty without `@` (→ global stores, which are not set
  in the per-cluster Reaper → error). After registration it is the stored cluster name (from the
  node, `testcluster` for the image's `Test Cluster`). So the per-cluster Reaper registers with
  `seedHost=cassandra-1@testcluster`, and its files are named `testcluster-*.jks`. This is how
  k8ssandra-operator registers clusters.
- Package `e2e`'s non-test files (`client.go`, `poll.go`, `logcheck.go`, `metrics.go`) are
  importable (`.../go/e2e`); the scenario helpers (`helpers_test.go`, `env_test.go`) are not.

## Design

### Layout

```
go/e2e/tls/
  README.md         what it covers, how to run, durations
  compose.yaml      project reaper-e2e-tls
  certs/gen.sh      regenerates the committed fixtures (keytool + openssl, password changeit)
  certs/...         committed fixtures (below)
  env_test.go       //go:build e2e — TestMain: compose up, ring, data, Reapers up
  tls_test.go       //go:build e2e — the scenarios
```

`go/Makefile`: `e2e-tls` target (build the image unless `E2E_SKIP_IMAGE=1`, same image tag as
`e2e`, then `go test -tags e2e -count=1 -timeout 30m -v ./e2e/tls/...`). `make e2e` must stop
picking up `./e2e/tls` (its `./e2e/...` pattern would include it): narrow it to `./e2e` or
exclude the subpackage. `make lint`/`vuln` keep covering both under the `e2e` tag.

CI: a second job (`e2e-tls`) in `.github/workflows/go-e2e.yml`, same triggers, same log upload on
failure (artifact `e2e-tls-logs`).

### Certificates (committed, `password = changeit`, long validity, as `tlsstore/testdata/gen.sh`)

- `ca.pem` — the CA the nodes trust for clients and Reaper trusts for servers.
- `other-ca.pem` — a CA nobody trusts.
- `server.pem`, `server-key.pem` — node certificate signed by `ca` (any CN, no SANs needed).
  The key must be readable by the image's `cassandra` user when bind-mounted.
- Reaper stores (JKS, since the per-cluster file names end in `.jks`):
  - `global/keystore.jks` (client key signed by `ca`), `global/truststore.jks` (`ca`)
  - `dir/testcluster-keystore.jks`, `dir/testcluster-truststore.jks` — same contents as global
  - `dir/badclient-keystore.jks` (client key signed by `other-ca`), `dir/badclient-truststore.jks` (`ca`)
  - `dir/badserver-keystore.jks` (client key signed by `ca`), `dir/badserver-truststore.jks` (`other-ca` only)

### Environment (`compose.yaml`, project `reaper-e2e-tls`)

| Service | Notes |
|---|---|
| `cassandra-1`, `cassandra-2` | same image/digest and settings as `go/e2e/compose.yaml` (500 MB heap, seeds `cassandra-1`, `cassandra-2` waits for `cassandra-1` healthy via the `nodetool netstats` healthcheck); plus `MGMT_API_TLS_CA_CERT_FILE`, `MGMT_API_TLS_CERT_FILE`, `MGMT_API_TLS_KEY_FILE` pointing at the read-only mounted `certs/` |
| `reaper-global` | Go image, memory storage, auth on, `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS=10`, `REAPER_HTTP_MANAGEMENT_ENABLE=true`, keystore and truststore paths → `certs/global/*` |
| `reaper-dir` | same, but only `REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR` → `certs/dir` |
| `reaper-badclient` | same as `reaper-dir`; used only for the untrusted-client case |
| `reaper-badserver` | same as `reaper-dir`; used only for the untrusted-server case |

Why one Reaper per refusal case: Reaper caches one Management API connection per node **hostname**,
ignoring the cluster name (`httpproxy/factory.go:227-234`, as Java's `connectImpl`), and builds
it without a handshake, so it is cached even with bad stores. Nothing but the store watcher clears
it. A second registration of `cassandra-1` under another `@name` in the same Reaper would reuse the
first one's connection and stores. Each case therefore gets a Reaper whose cache is empty (builder
check, 2026-12-22; my call over restarting one Reaper between cases, which is slower and order
dependent).

Readiness is waited for with the compose healthcheck and `nodetool status` (two nodes `UN`), not
the Management API readiness URL (the host would need a client certificate; the builder may add an
mTLS probe from the host with the fixtures if useful).

### Data

Two keyspaces, `SimpleStrategy` RF 2, one per Reaper so their runs never share ranges or a repair
unit: `e2e_tls_global`, `e2e_tls_dir`, tables `t1`, `t2` with a couple of thousand rows each
(cqlsh on `cassandra-1`, as `go/e2e/data_test.go`). Then flush both nodes. Creating divergence
(the gossip trick of the main suite) is the builder's call; DONE is the bar, not streamed bytes.

### Scenarios (file order)

1. `Test01_global_repair` — `reaper-global`: `POST /cluster?seedHost=cassandra-1` succeeds;
   `GET /cluster/testcluster` lists two nodes `NORMAL - UP`; a full subrange run on
   `e2e_tls_global`, `segmentCountPerNode=4`, reaches DONE within 10 minutes with every segment
   DONE; no ERROR line in `reaper-global`'s log.
2. `Test02_per_cluster_repair` — `reaper-dir`: `POST /cluster?seedHost=cassandra-1@testcluster`
   succeeds; same run on `e2e_tls_dir` to DONE; no ERROR line.
3. `Test03_untrusted_client_refused` — `reaper-badclient`: `POST /cluster?seedHost=cassandra-1@badclient`
   is refused (not 2xx; the builder records the exact status Reaper answers), and the cluster
   list does not change.
4. `Test04_untrusted_server_refused` — `reaper-badserver`, same with `@badserver`.

For 3 and 4, the log check expects Reaper's "failed to find cluster with seed hosts" ERROR (the
expected-error mechanism of `go/e2e/logcheck.go`); any other ERROR fails the scenario.

### Proving enforcement

The refusal cases must fail because of the certificate:

- `badclient` and `badserver` differ from `testcluster` only in the one store that is wrong, so a
  refusal can only come from that store.
- Each refusal asserts on Reaper's log that the cause is a TLS error, not a connection refused or
  a missing file. The ERROR line only says "no host could be reached through HTTP"; the cause is on
  the INFO line `Unreachable host ... error=<tls error>` (`httpproxy/factory.go:159`), matched with
  `LogLines`: handshake / certificate / unknown authority / bad certificate text. My call: test-only,
  no change to Reaper's logging (which matches Java).
- If the Management API turns out not to require a client certificate when `--tlscacert` is set,
  `Test03` fails. That is a real finding, to be reported, not worked around by dropping the test.

### Docs

- `go/e2e/tls/README.md` in the style of `go/e2e/README.md` (environment table, scenarios table,
  durations from a real run).
- `go/e2e/README.md` "Not covered here": replace the TLS bullet with a pointer to `e2e/tls`, and
  drop the incorrect claim that the operator suite sets up mTLS.

## Left to the builder

- Whether to copy the small compose/poll helpers into `go/e2e/tls` or move shared ones into
  non-test files of package `e2e` (prefer the smaller diff that keeps `make e2e` untouched in
  behaviour).
- Row counts, the exact run parameters beyond those above, timeouts.
- Whether the two good-path scenarios also check `/prometheusMetrics` (not required).
- How `make e2e` excludes the subpackage.
- Env knobs mirroring the main suite (`E2E_KEEP`, `E2E_GO_IMAGE`, `E2E_CASSANDRA_IMAGE`); `E2E_REUSE`
  is optional.

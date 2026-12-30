# Go Reaper under k8ssandra-operator: the drop-in test (RGO-49)

The Go image runs under k8ssandra-operator v1.35.0 with **no operator change**: the Java and Go
deployments differ only in `spec.reaper.containerImage`. In a `kind` cluster the operator deploys
a 1 DC × 3 node `K8ssandraCluster` with Reaper (local storage, HTTP management,
auto-scheduling). With the Go image the Reaper pod becomes Ready, the operator registers the
cluster, auto-scheduling creates schedules, a repair completes, UI login works with the
operator's credentials, and a Java → Go → Java image swap keeps the cluster, the schedules and
the run history.

Drop-in conditions (both are the spec's deployment scope, not operator changes):

- `spec.reaper.storageType: local`. The operator's default is `cassandra`, which Go
  supports but this check does not cover. Local storage makes the operator create a StatefulSet with a
  PVC at `/var/lib/cassandra-reaper/storage` (SQLite `reaper.db`).
- `spec.reaper.deploymentMode: SINGLE`, or a single DC. With `PER_DC` and more than one DC the
  operator sets `REAPER_DATACENTER_AVAILABILITY=EACH`, which needs one Reaper per DC on
  Cassandra storage: Go supports it, and this check does not cover it.

`spec.reaper.httpManagement.enabled: true` is needed as well (Go has no JMX); the operator's
own fixtures set it.

## How to reproduce

```sh
cd go
make operator-dropin          # about 37 minutes; KEEP=1 leaves the kind cluster up
make operator-dropin OPERATOR_SKIP_IMAGE=1   # reuse cassandra-reaper:dropin-go
```

Needs `kind`, `helm`, `kubectl`, `jq`, `curl` and Docker with about 8 GiB of memory. The target
builds the Go image (`make image VERSION=dropin IMAGE=cassandra-reaper:dropin-go`), then runs,
from [`e2e/operator/`](../e2e/operator/):

| Script | What it does |
|---|---|
| `up.sh` | kind cluster `reaper-dropin` ([`kind.yaml`](../e2e/operator/kind.yaml): 1 control plane + 3 workers), loads the Go image as `docker.io/local/cassandra-reaper:dropin-go`, cert-manager, the operator's Helm chart, then [`k8ssandra.yaml`](../e2e/operator/k8ssandra.yaml) with the Java image; waits for the datacenter and the Reaper pod Ready. Reuses an existing cluster |
| `check.sh java\|go` | switches the image if needed (a merge patch of `spec.reaper.containerImage` only), then the checks below; PASS/FAIL per check, exit 1 on any FAIL |
| `upgrade.sh` | on Java: a schedule and a completed run on `dropin_upgrade`; saves clusters, schedules and runs; swaps to Go and compares; swaps back to Java and compares again |
| `down.sh` | deletes the kind cluster |

`make operator-dropin` runs `up.sh`, `check.sh java`, `upgrade.sh`, `check.sh go`, and `down.sh`
on exit (unless `KEEP=1`). Scripts can be run one by one against a cluster left by `KEEP=1`.
`WORK` (default `$TMPDIR/reaper-dropin`) receives the logs, the env dumps, the snapshots and
the browser screenshots; `PORT` (default 18080) is the port-forward's local port.

Not in CI: three Cassandra nodes, the operator, cert-manager and Reaper in kind need about
4.5 GiB and over half an hour, beyond a standard GitHub runner's budget for a routine job.

## Versions

| Component | Version | Why |
|---|---|---|
| k8ssandra-operator | v1.35.0 (Helm chart `k8ssandra/k8ssandra-operator` 1.35.0, with cass-operator chart 0.68.2) | latest release on 2026-12-17; pins `reaper-client-go` v0.4.0 (RGO-46) |
| cert-manager | v1.21.0 | the operator's `Makefile` `CERT_MANAGER_VERSION` at v1.35.0 |
| Cassandra | 4.1.8 (`serverVersion`), management API image from the operator's image config | the operator's single-DC Reaper fixture |
| Java Reaper | `docker.io/thelastpickle/cassandra-reaper:5.1.0` | the operator's default image at v1.35.0 |
| Go Reaper | local build of this branch, `docker.io/local/cassandra-reaper:dropin-go` | `containerImage` overrides only non-empty fields, so registry and repository cannot be cleared: the local image gets a `docker.io/local/` name |
| kind | v0.33.0 (its default node image) | installed version |

The image swap patches only `spec.reaper.containerImage`:
`{registry: docker.io, repository: thelastpickle, name: cassandra-reaper, tag: 5.1.0}` (Java,
equal to the default) or `{registry: docker.io, repository: local, name: cassandra-reaper, tag:
dropin-go}` (Go). The operator leaves `imagePullPolicy: IfNotPresent`, so kind uses the loaded
image.

The `K8ssandraCluster` follows the operator's `test/testdata/fixtures/single-dc-reaper` fixture
without telemetry or extra env vars: `deploymentMode: SINGLE`, `storageType: local` (1Gi PVC,
class `standard`), `httpManagement.enabled: true`, `heapSize: 256Mi`,
`autoScheduling.enabled: true`, UI secret left to the operator (it generates `dropin-reaper-ui`),
one DC `dc1` of 3 nodes with a 384Mi heap and `mgmtAPIHeap: 64Mi`.

## What the operator sets

Dumped from the StatefulSet `dropin-dc1-reaper` (identical for Java and Go: only the image
differs). Secret-backed variables show the secret's name, never the value.

| Variable | Value | Go handling |
|---|---|---|
| `REAPER_STORAGE_TYPE` | `memory` | supported: SQLite in `REAPER_MEMORY_STORAGE_DIRECTORY` (image default `/var/lib/cassandra-reaper/storage`, the PVC) |
| `REAPER_ENABLE_DYNAMIC_SEED_LIST` | `false` | supported |
| `REAPER_DATACENTER_AVAILABILITY` | `ALL` | supported (`EACH`, set for `PER_DC` with several DCs, is refused) |
| `REAPER_CASS_LOCAL_DC` | `dc1` | ignored with a warning (read with Cassandra storage) |
| `REAPER_CASS_KEYSPACE` | `reaper_db` | ignored silently (equals the image default) |
| `REAPER_CASS_CONTACT_POINTS` | `[{"host": "dropin-dc1-service", "port": 9042}]` | ignored with a warning |
| `REAPER_AUTO_SCHEDULING_ENABLED` | `true` | supported |
| `REAPER_AUTO_SCHEDULING_ADAPTIVE` | `false` | supported |
| `REAPER_AUTO_SCHEDULING_INCREMENTAL` | `true` (repairType `AUTO` on Cassandra 4.x) | supported |
| `REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD` | `10` | supported |
| `REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD` | `PT15S` | supported |
| `REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS` | `PT10M` | supported |
| `REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE` | `PT5M` | supported |
| `REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD` | `PT6H` | supported |
| `REAPER_HEAP_SIZE` | `268435456` | ignored with a warning (no JVM) |
| `REAPER_HTTP_MANAGEMENT_ENABLE` | `true` | supported (required: `false` is refused, no JMX) |
| `REAPER_HTTP_MANAGEMENT_PORT` | `8080` | supported |
| `REAPER_SKIP_SCHEMA_MIGRATION` | `true` (main container only) | ignored with a warning (SQLite migrations always run) |
| `REAPER_CASS_AUTH_ENABLED` | `true` | ignored with a warning |
| `REAPER_CASS_AUTH_USERNAME`, `REAPER_CASS_AUTH_PASSWORD` | from secret `dropin-reaper` | ignored with a warning |
| `REAPER_JMX_AUTH_USERNAME`, `REAPER_JMX_AUTH_PASSWORD` | from secret `dropin-reaper` | ignored with a warning |
| `REAPER_AUTH_ENABLED` | `true` | supported |
| `REAPER_AUTH_USER`, `REAPER_AUTH_PASSWORD` | from secret `dropin-reaper-ui` | supported (the UI and REST login) |

No variable is refused. The init container `reaper-schema-init` gets the same list without
`REAPER_SKIP_SCHEMA_MIGRATION`. `JWT_SECRET` is not set: both servers use the image default.

Set by `pkg/reaper` only in other configurations (all `config.IsKnownVar`):
`REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS`/`_KEYSPACES` (supported),
`REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH`/`_TRUSTSTORE_PATH` with `httpManagement.keystores`
(supported, RGO-14), `REAPER_SERVER_TLS_*` with `encryption.serverCertName` (supported),
`REAPER_AUTH_ENABLED=false` when there is no UI secret (supported), and `JAVA_OPTS` plus
`REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED` for Cassandra storage with client
encryption (Go reads its `-Djavax.net.ssl.*` flags). `additionalEnvVars` can add anything.

Not set in the configurations above, reachable through `additionalEnvVars`, and changed by
CFG-15:

| Variable | Go handling |
|---|---|
| `REAPER_LOGGING_LOGGERS` | supported (was ignored with a warning): logger levels as in the Java image |
| `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` | supported (was ignored with a warning); a pattern Go does not print as logback does is warned and replaced by the image's default pattern |
| `JMX_ADDRESS_TRANSLATOR_*` (`_TYPE`, `_MAPPING`) | ignored with a warning (JMX is not supported) |

The warnings Go logs at startup with this config, one per variable:
`REAPER_CASS_AUTH_ENABLED`, `REAPER_CASS_AUTH_PASSWORD`, `REAPER_CASS_AUTH_USERNAME`,
`REAPER_CASS_CONTACT_POINTS`, `REAPER_CASS_LOCAL_DC`, `REAPER_HEAP_SIZE`,
`REAPER_JMX_AUTH_PASSWORD`, `REAPER_JMX_AUTH_USERNAME`, `REAPER_SKIP_SCHEMA_MIGRATION`
(`… is set but ignored by Go Reaper (…)`, level WARN).

### Pod spec as observed

- Main container: no `command`, no `args` (the image's `ENTRYPOINT ["/usr/local/bin/reaper"]`
  plus `CMD ["cassandra-reaper"]` runs the server). Init container `reaper-schema-init`:
  `args: ["schema-migration"]`, which Go supports (migrates `reaper.db` and exits 0). The operator
  adds it for local storage too, not only for Cassandra storage.
- Pod security context `fsGroup: 1000`, `runAsNonRoot`; main container `runAsUser/runAsGroup:
  1000`, `readOnlyRootFilesystem`, no privilege escalation, all capabilities dropped; the init
  container the same without `runAsGroup`.
- Mounts: emptyDirs at `/etc/cassandra-reaper/config`, `/tmp`, `/var/tmp/cassandra-reaper`; the
  PVC `reaper-data` at `/var/lib/cassandra-reaper/storage`. The pod annotation
  `k8ssandra.io/inject-secret` names `dropin-reaper` and `dropin-reaper-ui` for
  `/etc/secrets/…`; neither server reads those files.
- Probes: readiness and liveness `GET /healthcheck` on 8081, 45 s delay, 15 s period.
- Resources: requests 100m CPU and 256Mi, limit 3Gi memory.

## Results (2026-12-18)

### check.sh

| Check | Java 5.1.0 | Go |
|---|---|---|
| pod runs the image and is Ready (probes `/healthcheck` 8081) | PASS | PASS |
| init container `reaper-schema-init` (`schema-migration`) completes | PASS | PASS |
| no container restart | PASS | PASS |
| `Reaper` resource condition Ready | PASS | PASS |
| `POST /login` with the operator's UI credentials | PASS | PASS |
| operator registered the cluster (`GET /cluster` = `["dropin"]`, 3 nodes `NORMAL - UP`) | PASS | PASS |
| auto-scheduling creates an (incremental) schedule for a new keyspace | PASS | PASS |
| repair run through the REST API (RF 3 keyspace, 7 segments, intensity 1.0) reaches DONE | PASS (212–222 s) | PASS (211 s) |
| `/webui/index.html` with the `jwtToken` cookie 200, without it 302 to `/webui/login.html` | PASS | PASS |
| browser check `go/e2e/webui/check.spec.js` | PASS (see below) | PASS (15 checks) |
| management-API TLS | not exercised: the config has no `httpManagement.keystores` (the operator does not enable it by default) | same |
| no error in the Reaper and init logs | PASS (see below) | PASS |
| no refused variable | PASS | PASS |

Re-run on 2026-12-26 for CFG-15 (Docker mode on the YAML pipeline): every `check.sh` and
`upgrade.sh` check passed for both images except the Go browser check's run list ("repair run
list shows the `dropin_check_go` entry" and the three segment checks after it), the failure
already seen in CFG-08's run, where the finished run sits in the collapsed "Done" section; the
REST checks of the same run passed. Go logged Java-format lines and the same nine warnings as
before, nothing else at WARN except Java's own "Reaper is ready to get things done!".

The operator's log shows `failed to connect to reaper` only while a new pod is not Ready yet
(the Service has no endpoint during the 45 s probe delay), for both images; after that its
reconciles succeed.

The browser check now runs for the Go image only: `check.spec.js` knows only the new Go UI's
markup, and Java bundles the old UI, so `check.sh java` reports it as SKIP (the Java column above
predates the new UI).

A Java 5.1.0 artefact the check tolerates (on Java only):

- At the end of every run it logs `ERROR … RepairRunner - RepairRun FAILURE, scheduling retry`
  (`ReaperException: no host could be reached through HTTP`, caused by an
  `InterruptedIOException`: its own Management API call interrupted as the run finishes); the
  runs are DONE. Go logs no error.

Auto-scheduling skips `system*` keyspaces (Java's `ClusterRepairScheduler`, kept in Go), so on a
fresh cluster it creates nothing: `check.sh` creates `dropin_auto_<image>` before switching the
image. After a fresh Java start the first poll (start + 15 s) runs before the operator has
registered the cluster, so the first schedules come at the next poll, up to 10 minutes later; after
an image swap the cluster is already in storage and the first poll creates them.

### Upgrade and rollback (upgrade.sh)

| Step | Result |
|---|---|
| Java: schedule on `dropin_upgrade` created, repair run DONE | PASS |
| saved state on Java | cluster `dropin`, 3 schedules (2 manual, 1 auto-scheduling incremental), 4 runs, all DONE |
| Java → Go (patch, new pod Ready in 57 s) | PASS: same cluster, schedule ids/keyspaces/states, run ids and states |
| Go → Java (rollback, Ready in 52 s) | PASS: same again |

Both directions open the same `reaper.db` on the PVC; the pods run as 1000:1000 with `fsGroup:
1000`, so nothing needs re-owning (RGO-44 note).

### Timings (Docker Desktop, 12 CPUs, 7.75 GiB)

Two runs: the first with cold image caches, script by script; the second the final
`make operator-dropin`, which passed end to end in 36 min 26 s.

| Phase | First run | `make operator-dropin` |
|---|---|---|
| Go image build (cached layers) | 110 s | about 70 s |
| kind cluster (4 nodes) + Go image load | 79 s | 44 s |
| cert-manager + operator chart | 46 s | 41 s |
| `K8ssandraCluster` applied → datacenter Ready (3 nodes) | 568 s (image pulls) | 420 s |
| → Java Reaper pod Ready | 98 s | 99 s |
| `up.sh` total | 802 s | 619 s |
| `check.sh java` | 313 s on a rerun | 809 s, of which 550 s waiting for the auto-scheduling poll |
| `upgrade.sh` | 336 s | 336 s |
| image swap, patch → new pod Ready | 52–57 s | 52–56 s |
| `check.sh go` | 310–313 s | 312 s |
| repair run, 7 segments (one segment start per 30 s scheduling interval) | 211–222 s | 211–215 s |

Memory: the four kind nodes used about 3 GiB once Cassandra was up (control plane 1.4 GiB,
workers 0.45–0.6 GiB each before Reaper); no pod was OOM-killed.

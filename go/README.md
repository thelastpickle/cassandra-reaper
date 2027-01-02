# Reaper in Go

A Go rewrite of Cassandra Reaper, which builds a single static `reaper` binary. Read
[the design spec](docs/specs/2026-12-07-go-rewrite-design.md) for what it does and what it leaves out.

## Prerequisites

- The Go version named in [`go.mod`](go.mod), or newer.
- GNU make.

## Build, test, lint, run

Run all commands from this directory:

```sh
cd go
make build                 # writes ./bin/reaper, version "dev"
make build VERSION=x.y.z   # stamps the version through -ldflags "-X main.version=..."
make test                  # go test -race ./..., with an 80% coverage floor on owned code
make lint                  # go vet, gofmt check, staticcheck, golangci-lint (pinned in the Makefile), e2e included
make complexity            # the 20 most complex functions, as a Markdown table
make vuln                  # govulncheck
make fuzz                  # every fuzz target for 1 minute each (FUZZTIME=2m to change it)
make race-repeat           # every test 5 times, in one random order, with -race (RACE_COUNT=1 to change it)
make mutation PKG=internal/core   # mutation testing of one package (needs jq)
make e2e                   # end-to-end repairs on three Cassandra nodes (needs docker)
make e2e-multi             # several Reapers on Cassandra storage, in two DCs (needs docker)
make image-equivalence     # Docker mode's rendered config against the Java image's scripts (needs docker)
go run ./cmd/reaper        # run without building
```

`make lint` downloads and builds golangci-lint the first time, so its first run is slow. The gates
behind these targets are described under [CI gates](#ci-gates).

### Tests against Cassandra

Tests that need a real Cassandra node (Cassandra storage) use `internal/testutil/cassandratest`
and are skipped unless `REAPER_TEST_CASSANDRA` names one, as `host:port`; the TLS ones need
`REAPER_TEST_CASSANDRA_TLS`, the same node's TLS port. CI always sets both. To run them locally (needs docker):

```sh
make cassandra-up      # one Cassandra 4.1 node on 127.0.0.1:9042, with TLS on 9142; waits for CQL
REAPER_TEST_CASSANDRA=127.0.0.1:9042 REAPER_TEST_CASSANDRA_TLS=127.0.0.1:9142 make test
make cassandra-down    # removes the node
```

A set but unreachable `REAPER_TEST_CASSANDRA` fails those tests rather than skipping them.

`make image` builds the container image; see [Container image](#container-image).

### Running the server locally

The binary reads the Java image's `REAPER_*` variables. The smallest local setup is a Management
API node and a storage directory:

```sh
REAPER_HTTP_MANAGEMENT_ENABLE=true \
REAPER_MEMORY_STORAGE_DIRECTORY=/tmp/reaper-storage \
REAPER_AUTH_USER=admin REAPER_AUTH_PASSWORD=admin \
./bin/reaper
```

Access control is on by default, as in the image: set `REAPER_AUTH_USER` and
`REAPER_AUTH_PASSWORD`, or `REAPER_AUTH_ENABLED=false`. The app listens on
`REAPER_SERVER_APP_PORT` (8080) and the admin side (`/healthcheck`, `/prometheusMetrics`) on
`REAPER_SERVER_ADMIN_PORT` (8081). The server logs `Reaper is ready to get things done!` once it
serves, and stops cleanly on SIGTERM or SIGINT (a second signal exits at once). Logs go to
stdout; the process zone is UTC whatever `TZ` says, as in Java, except for the log lines' date,
which uses the host's zone as Java's logback does.

Commands, as the Java image's `entrypoint.sh` took them:

| Command | What it does |
|---|---|
| none, or `cassandra-reaper` | runs the server |
| `schema-migration` | creates or migrates `reaper.db` in `REAPER_MEMORY_STORAGE_DIRECTORY`, or initialises the keyspace on Cassandra storage, then exits 0 |
| `register-clusters <host:port,...> <reaperHost> [reaperPort]` | waits for Reaper and each seed, logs in with `REAPER_AUTH_USER`/`REAPER_AUTH_PASSWORD` (default `admin`/`admin`) and registers each seed's cluster |
| `--version`, `version` | prints `reaper <version>` |

Any other command prints the usage and exits 2.

### Running with a config file

The server also runs from a Java `cassandra-reaper.yml`, as `ReaperApplication server <file>`
does:

```sh
./bin/reaper server cassandra-reaper.yml            # serves until SIGTERM or SIGINT
./bin/reaper schema-migration cassandra-reaper.yml  # creates or migrates reaper.db, exits 0
```

- **What Go needs in the file**, besides what Java needs: `httpManagement.enabled: true` (Go has
  no JMX) and, with `storageType: memory` (or `sqlite`), `persistenceStoragePath` (the directory of
  `reaper.db`). `EACH` and `SIDECAR` are refused at startup on that storage, naming the key. On
  `storageType: cassandra` several instances may share the keyspace (see `docs/release-notes.md`).
- **The environment counts only through `${…}`**, as in Dropwizard: `password:
  "${REAPER_AUTH_PASSWORD}"` takes the variable, and `REAPER_*` variables the file does not name
  do nothing. Substitution also runs in comments, so every `${X}` in the file must be set (Java's
  packaged samples need `REAPER_READ_USER` and `REAPER_READ_USER_PASSWORD` for a commented-out
  user). An unset variable stops the start with Dropwizard's message; a value from the
  environment never shows in a message (`${NAME}` does).
- **Everything a Java file commonly sets is honored**: several application and admin
  connectors, HTTPS (JKS or PKCS12 stores, `certAlias`, client certificates), `bindHost`, the
  `users` list and its roles, per-logger levels and appenders, log files with rotation,
  `logFormat`, and the request log. A key Go does not support is refused at startup (naming its
  path) or ignored with a warning, never silently dropped. Every key, its treatment and the
  known differences from Java: [docs/configuration.md](docs/configuration.md).
- **Errors** print as Dropwizard prints them (`<file> has an error:` and the key's path), and
  the command exits 1.

In the image, Docker mode renders `/etc/cassandra-reaper/cassandra-reaper.yml` from the
`REAPER_*` variables, as Java's image does: mount your own template there (readable by uid
1001) to change what the variables cannot, keeping `${…}` for the values they should set. To
run the image from a plain file instead, pass the command: `docker run -v
$PWD/reaper.yml:/etc/reaper.yml:ro <image> server /etc/reaper.yml`.

## Cassandra storage

Reaper keeps its data in SQLite by default. On Cassandra storage it keeps it in a keyspace, which
several instances can share. The storage cluster needs Cassandra 4.0 or later. Create the
keyspace first, replicated in each DC that has a Reaper:

```sh
cqlsh -e "CREATE KEYSPACE reaper_db WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}"
docker run -p 8080:8080 -p 8081:8081 \
  -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
  -e REAPER_AUTH_USER=admin -e REAPER_AUTH_PASSWORD=admin \
  -e REAPER_STORAGE_TYPE=cassandra \
  -e REAPER_CASS_CONTACT_POINTS='[{"host": "10.0.0.1", "port": 9042}, {"host": "10.0.0.2", "port": 9042}]' \
  -e REAPER_CASS_LOCAL_DC=dc1 \
  -e REAPER_CASS_KEYSPACE=reaper_db \
  -e REAPER_CASS_AUTH_ENABLED=true -e REAPER_CASS_AUTH_USERNAME=reaper -e REAPER_CASS_AUTH_PASSWORD=... \
  cassandra-reaper:dev-go
```

- `REAPER_STORAGE_TYPE` is `cassandra` in lower case. The contact points and the local DC are required.
- For TLS, set `REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED=true` and name the stores (JKS or
  PKCS12) in `JAVA_OPTS`, as for Java: `-Djavax.net.ssl.trustStore=/stores/truststore.jks
  -Djavax.net.ssl.trustStorePassword=...`, and `keyStore` and `keyStorePassword` for a client certificate.
  The server's chain is checked, not its host name.
- With several instances, `REAPER_DATACENTER_AVAILABILITY` says which nodes each one reaches: `ALL`,
  `LOCAL`, `EACH` or `SIDECAR`.
- Every key: [docs/configuration.md](docs/configuration.md#the-cassandra-block).

### Switching from Java Reaper

Go Reaper uses the keyspace of Java Reaper as it is, at schema version 34 (Java Reaper 4.2.6 to 5.2.1). Java and
Go instances must never run on the same keyspace at the same time.

1. Check the schema version: `SELECT max(version) FROM reaper_db.schema_migration`. Below 34, start
   the latest Java Reaper once: Go does not migrate an older keyspace, and refuses to start on it.
2. Check that Java Reaper reaches the nodes through the Management API (`REAPER_HTTP_MANAGEMENT_ENABLE=true`):
   Go has no JMX.
3. Stop **every** Java instance on the keyspace. Runs may stay `RUNNING`.
   With k8ssandra-operator, do not change only the image, which runs both for a while:
   [stop Java first](docs/operator-dropin.md#switching-on-cassandra-storage).
4. Start the Go instances with the same settings. They take over the runs, the schedules and the
   clusters. The segments that Java was repairing are repaired again.

To go back, do the same in reverse: stop every Go instance, then start Java. Go changes nothing in the
schema.

## Container image

[`Dockerfile`](Dockerfile) builds a drop-in for the Java image (same variables, ports, user and
volumes, so existing deployments switch images without other changes). The build
context is the repository root (the web UI is committed source, so there is no UI build step):

```sh
cd go
make image                                    # docker build -t cassandra-reaper:dev-go
make image VERSION=x.y.z IMAGE=my/reaper:tag  # version stamp and tag of your choice
docker run -p 8080:8080 -p 8081:8081 \
  -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
  -e REAPER_AUTH_USER=admin -e REAPER_AUTH_PASSWORD=admin \
  cassandra-reaper:dev-go
internal/tools/imagecheck/smoke.sh cassandra-reaper:dev-go             # the CI smoke test
internal/tools/imagecheck/smoke-cassandra.sh cassandra-reaper:dev-go   # on Cassandra storage, also in CI
```

What it keeps from the Java image:

- **User and group 1001**, so volumes written by the Java image keep working. The binary runs as
  any uid.
- **`VOLUME /var/lib/cassandra-reaper`**, with `storage/` in it (where `reaper.db` lives),
  `/etc/cassandra-reaper/{config,shiro}` and `/var/tmp/cassandra-reaper`, all owned by 1001:1001.
  `storage`, `config` and `shiro` are mode 0775 (group-writable, for an `fsGroup`); the others 0755,
  as in Java. System directories (`/etc`, `/var`, ...) stay root's: the smoke test checks it.
- **Ports** 8080 (app) and 8081 (admin: `/healthcheck`, `/prometheusMetrics`).
- **`CMD ["cassandra-reaper"]`**, with `ENTRYPOINT ["/usr/local/bin/reaper"]`. The commands of the
  table above can be passed as arguments (`docker run <image> schema-migration`).
- **The `ENV` block**, variable for variable and value for value, minus `JAVA_OPTS`. Every value
  is also the Go default, and the variables Go ignores (`REAPER_JMX_*`, and `REAPER_CASS_*` on SQLite) sit
  at their image defaults, which Go accepts without a warning.
  [`internal/config/dockerfile_test.go`](internal/config/dockerfile_test.go) fails if the block
  drifts from the Go defaults.

What differs: the base is `registry.access.redhat.com/ubi10/ubi-micro:latest` instead of
`amazoncorretto:17-alpine`: no JVM, no package manager and no `curl`, but `bash` and coreutils for
debugging. ubi-micro has no CA certificates, so the build copies the builder's bundle to
`/etc/pki/tls/certs/ca-bundle.crt`. The `latest` tag is not pinned: each build takes Red Hat's
current image. There is no `entrypoint.sh` (the binary renders Java's template,
`/etc/cassandra-reaper/cassandra-reaper.yml`, from the variables itself), no
`/var/log/cassandra-reaper` (logs go to stdout), and only
`/var/lib/cassandra-reaper` is a declared `VOLUME` (Java also declares `/etc/cassandra-reaper/shiro`
and `/etc/cassandra-reaper/config`; they stay as empty directories).

### k8ssandra-operator compatibility

From `pkg/reaper/deployment.go` of `k8ssandra/k8ssandra-operator` (`main`, 2026-12-16):

- no container sets `command:`; the main container has no `args` (it uses the image's `CMD`) and
  the `reaper-schema-init` init container (Cassandra storage only) passes `schema-migration`. So the
  image needs no `entrypoint.sh` alias;
- the pod runs as `runAsUser: 1000`, `runAsGroup: 1000`, `fsGroup: 1000`, with
  `readOnlyRootFilesystem: true` and all capabilities dropped. The binary writes only under the
  mounted paths (the storage directory, and `/tmp` for SQLite temporary files), so this works;
- it mounts emptyDirs at `/etc/cassandra-reaper/config`, `/tmp` and `/var/tmp/cassandra-reaper`, the
  storage PVC at `/var/lib/cassandra-reaper/storage`, and TLS stores under `/etc/encryption/`;
- every `REAPER_*` variable it sets is known to Go (supported, or ignored at its default);
- its probes are `GET /healthcheck` on 8081.

### CI

The `image` job in [`go.yml`](../.github/workflows/go.yml) builds the image for linux/amd64, runs
the smoke tests (`smoke.sh`, then `smoke-cassandra.sh` with a Cassandra node: a password, TLS with
JKS and PKCS12 stores, and what must be refused), and scans it with Trivy: a HIGH or CRITICAL finding with a fixed version fails the
build (`ignore-unfixed`, since an unfixed one can't be acted on). On a push to `master`, the `go`
branch or a release tag in `thelastpickle/cassandra-reaper`, and only when the `DOCKERHUB_USER` secret
is set, it pushes linux/amd64 and linux/arm64 to `thelastpickle/cassandra-reaper`: `<version>-go` for
a tag, `master-go` and `<sha>-go` for master, `go-branch-go` and `<sha>-go` for the `go` branch.
Elsewhere (pull requests, forks) the push is skipped.

### Image checks

Run by hand on 2026-12-21 (`make image` at `VERSION=dev`, Trivy 0.69.1, `--ignore-unfixed`):

- smoke test (`internal/tools/imagecheck/smoke.sh`, also run by CI): `/ping` 204,
  `/webui/js/app.js` 200 (the embedded UI), `:8081/healthcheck` 200, the CA bundle present, system
  directories root-owned and Reaper's 1001-owned, image user `1001:1001`. Since CFG-18 it also
  runs three more containers: `REAPER_LOGGING_LOGGERS='{io.cassandrareaper.ReaperApplication: DEBUG}'`
  shows that logger's DEBUG line and no other's (the first container's lines are checked against
  the image's pattern); `JMX_ADDRESS_TRANSLATOR_TYPE=ec2MultiRegion` starts and warns that it is
  ignored; and the image's template mounted read-only at `/etc/cassandra-reaper/cassandra-reaper.yml`
  with its own console `logFormat` serves `/ping` and prints every line in that format (last run
  by hand on 2026-12-26, Docker 29.9.3: `PASS`);
- operator-like run (`--read-only --user 1000:1000`, tmpfs on `/tmp`, `/var/tmp/cassandra-reaper`
  and `/etc/cassandra-reaper/config`, a volume group-owned by 1000 as `fsGroup` leaves it, at
  `/var/lib/cassandra-reaper/storage`): passes the smoke test, `reaper.db` written as 1000:1000;
- Java volume: `thelastpickle/cassandra-reaper:latest` run once on a fresh volume at
  `/var/lib/cassandra-reaper` (memory storage) writes `storage/reaper.db` as 1001:1001; the Go
  image then starts on that volume, opens that `reaper.db` and passes the smoke test.

| Image | Size | CRITICAL | HIGH | MEDIUM | LOW |
|---|---|---|---|---|---|
| Go (`cassandra-reaper:dev-go`) | 57.5 MB | 0 | 0 | 0 | 0 |
| Java (`thelastpickle/cassandra-reaper:latest`) | 913.7 MB | 0 | 13 | 17 | 13 |

Sizes are `docker image inspect -f '{{.Size}}'` (linux/amd64). Every finding counted has a fixed
version.

## CI

The `image` job in [`go.yml`](../.github/workflows/go.yml) builds the image for linux/amd64, runs
the smoke test, and scans it with Trivy: a HIGH or CRITICAL finding with a fixed version fails the
build (`ignore-unfixed`, since an unfixed one can't be acted on). On a push to `master`, the `go`
branch or a release tag in `thelastpickle/cassandra-reaper`, and only when the `DOCKERHUB_USER` secret
is set, it pushes linux/amd64 and linux/arm64 to `thelastpickle/cassandra-reaper`: `<version>-go` for
a tag, `master-go` and `<sha>-go` for master, `go-branch-go` and `<sha>-go` for the `go` branch.
Elsewhere (pull requests, forks) the push is skipped.

### RGO-44 PR notes

Local acceptance, 2026-12-16 (`make image` at `VERSION=dev`, Trivy 0.77.0):

- smoke test: `/ping` 204, `/webui/index.js` 200 (real UI), `:8081/healthcheck` 200, `docker exec
  <c> sh` fails (distroless base at the time), system directories root-owned and Reaper's 1001-owned, image user `1001:1001`;
- operator-like run (`--read-only --user 1000:1000`, tmpfs on `/tmp`, `/var/tmp/cassandra-reaper`
  and `/etc/cassandra-reaper/config`, a volume group-owned by 1000 as `fsGroup` leaves it, at
  `/var/lib/cassandra-reaper/storage`): passes the same checks, `reaper.db` written as 1000:1000;
- Java volume: `thelastpickle/cassandra-reaper:latest` run once on a fresh volume at
  `/var/lib/cassandra-reaper` (memory storage) writes `storage/reaper.db` as 1001:1001, mode 0644
  in a 0755 directory; the Go image then starts on that volume, opens that `reaper.db` and passes
  the smoke test;
- the scan found twelve HIGH CVEs in `golang.org/x/crypto` v0.11.0 (indirect, through
  `go-pkcs12`); bumping it to v0.62.0 cleared them.

| Image | Size | CRITICAL | HIGH | MEDIUM | LOW | UNKNOWN |
|---|---|---|---|---|---|---|
| Go (`cassandra-reaper:dev-go`) | 9.8 MB | 0 | 0 | 0 | 0 | 4 |
| Java (`thelastpickle/cassandra-reaper:latest`) | 371.8 MB | 0 | 7 | 11 | 10 | 0 |

Sizes are `docker image inspect -f '{{.Size}}'`. Every finding listed has a fixed version. The Go
image's four are Debian advisories (DLA) for `ca-certificates` and `tzdata` in the pinned distroless
base, waiting on a distroless rebuild.

## CI gates

[`.github/workflows/go.yml`](../.github/workflows/go.yml) runs `make lint test build` and
`make vuln` (govulncheck) on changes under `go/**`, to `.dockerignore`, or to the workflow file
itself, then builds, tests and scans the image (see [Container image](#container-image)).
Its `image-equivalence` job runs `make image-equivalence`: for every case of
`internal/config/testdata/image/` it runs the Java image's own config-writing scripts (master
copies in `internal/config/testdata/java-image/`) in a `bash:5` container pinned by digest, and
fails unless `config.RenderImageConfig` writes the same bytes, both files load to the same tree
(after variable substitution with the container's environment), and the committed capture is
current. The cases set every variable the scripts and the template read to a non-default value at
least once (`TestImageCases_coverEveryVariable`, which needs no Docker), and include the
k8ssandra-operator's environment ([docs/operator-dropin.md](docs/operator-dropin.md)). After a
master change to those scripts, copy them and recapture with
`go run ./internal/config/testdata/java-image/capture`.

[`.github/workflows/go-e2e.yml`](../.github/workflows/go-e2e.yml) runs `make e2e` (see
[e2e/README.md](e2e/README.md)) nightly, by hand, and on pushes to `go` touching `go/e2e/**`. It
runs `make e2e-multi` too, one job per `datacenterAvailability` (see
[e2e/multi/README.md](e2e/multi/README.md)).

[`.github/workflows/go-quality.yml`](../.github/workflows/go-quality.yml) runs the slower gates
nightly, by hand, and on pushes to `go` and pull requests touching `go/**`. The nightly run starts
only once the workflow is on the default branch (`master`), because GitHub schedules nothing from
other branches.

| Gate | Workflow | Fails when |
|---|---|---|
| `make lint` | `go.yml` | a linter of [`.golangci.yml`](.golangci.yml) finds something, a production function is above cognitive complexity 30, or production code is duplicated |
| `make test` | `go.yml` | a test fails under `-race`, or coverage of hand-written code is below 80% |
| `make image-equivalence` | `go.yml` | Docker mode's rendered config differs from the Java image's for a case, or Docker is missing |
| `make fuzz FUZZTIME=2m` | `go-quality.yml` | an input crashes a fuzz target |
| `make race-repeat` | `go-quality.yml` | a test fails or races in one of 5 rounds, which all use the same random order (a new one per run) |
| `make mutation PKG=...` | `go-quality.yml`, one job per package | test efficacy or mutant coverage is below 90%, or the run is incomplete |

Complexity, duplication and the two mutation floors (90/90) take no exemptions: change the code or
add tests. The scores per package are in [docs/quality-baseline.md](docs/quality-baseline.md).

Mutation testing (gremlins) changes one operator at a time and expects a test to fail. *Test
efficacy* is the share of the changes that ran which a test caught, *mutant coverage* the share
which some test reaches. A run is incomplete when a mutant got no verdict (a full disk does that) or
when more than 5% of them timed out (3 are always allowed); the scores then mean nothing, and the
run fails with the reason in the log.

A pull request only tests the production lines it changes. One that only weakens or deletes tests
therefore has nothing to mutate and passes; the full run after the push to `go` is what catches it.
A pull request whose only mutants are up to 3 that time out passes too, since no test can stop an
endless loop from being one.

On a pull request the 90/90 floors apply to the mutants on the changed lines only, and those include
survivors that were there before the PR: gremlins `--diff` selects mutants by line, not by whether
they are new. Touching a line that carries an old LIVED or NOT COVERED mutant therefore fails the
PR until a test kills it or the code is restructured so the mutant goes away. The PR's own
survivors are listed by the `jq` command under [Reproducing a failure](#reproducing-a-failure),
run on the report of `make mutation PKG=<package> DIFF=origin/go`: in that report every mutant off
the changed lines is SKIPPED, so the ones listed are the PR's.

### Reproducing a failure

- **Fuzzing.** Go saves the failing input, which the job uploads as the `fuzz-reproducers` artifact.
  Unpack it here, in `go/`, then run that input alone, with the target and file name from the log:

  ```sh
  gh run download <run id> -n fuzz-reproducers
  go test -run 'FuzzParseUUID/<file name>' ./internal/core
  ```

  Commit the file with the fix: `make test` replays it from then on.
- **Race repetition.** The log shows the shuffle seed (`-test.shuffle <seed>`):

  ```sh
  go test -race -count=5 -shuffle=<seed> ./internal/service
  ```
- **Mutation.** Run the job's package; on a pull request, add the base branch as `DIFF`. Then list
  the mutants no test caught from the report (also in the job's `mutation-<package>` artifact):

  ```sh
  make mutation PKG=internal/core DIFF=origin/go
  jq -r '.files[] | .file_name as $f | .mutations[] | select(.status == "LIVED" or .status == "NOT COVERED")
    | "\($f):\(.line):\(.column) \(.type) \(.status)"' mutation-internal-core.json
  ```

## Contributing

`go` is the integration branch. Branch off it and open the PR against `go`, not `master`. CI runs
the same `make lint test build` as above.


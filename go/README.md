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
make ui build              # the same, with the real web UI embedded (make ui needs docker)
make test                  # go test -race ./...
make lint                  # go vet, gofmt check, staticcheck (pinned in the Makefile)
make contract              # Java vs Go contract suite and data round trip (needs docker)
go run ./cmd/reaper        # run without building
```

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
stdout; the process zone is UTC whatever `TZ` says, as in Java.

Commands, as the image's `entrypoint.sh` takes them:

| Command | What it does |
|---|---|
| none, or `cassandra-reaper` | runs the server |
| `schema-migration` | creates or migrates `reaper.db` in `REAPER_MEMORY_STORAGE_DIRECTORY`, then exits 0 |
| `register-clusters <host:port,...> <reaperHost> [reaperPort]` | waits for Reaper and each seed, logs in with `REAPER_AUTH_USER`/`REAPER_AUTH_PASSWORD` (default `admin`/`admin`) and registers each seed's cluster |
| `--version`, `version` | prints `reaper <version>` |

Any other command prints the usage and exits 2.

## Container image

[`Dockerfile`](Dockerfile) builds a drop-in for the Java image
([`src/server/src/main/docker/Dockerfile`](../src/server/src/main/docker/Dockerfile)). The build
context is the repository root, and the UI must be built first (`make ui` runs node in its own
container, so it can't run in a Dockerfile stage; without it the image embeds only the placeholder
UI):

```sh
cd go
make image                                    # make ui, then docker build -t cassandra-reaper:dev-go
make image VERSION=x.y.z IMAGE=my/reaper:tag  # version stamp and tag of your choice
docker run -p 8080:8080 -p 8081:8081 \
  -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
  -e REAPER_AUTH_USER=admin -e REAPER_AUTH_PASSWORD=admin \
  cassandra-reaper:dev-go
internal/tools/imagecheck/smoke.sh cassandra-reaper:dev-go   # the CI smoke test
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
  is also the Go default, and the variables Go ignores (`REAPER_CASS_*`, `REAPER_JMX_*`, ...) sit
  at their image defaults, which Go accepts without a warning.
  [`internal/config/dockerfile_test.go`](internal/config/dockerfile_test.go) fails if the block
  drifts from the Java image's or from the Go defaults.

What differs: the base is `gcr.io/distroless/static-debian12:nonroot` (no shell, no package
manager, no `bash` or `curl`), there is no `entrypoint.sh` or `cassandra-reaper.yml` (the binary
reads the variables itself), no `/var/log/cassandra-reaper` (logs go to stdout), and only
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
the smoke test, and scans it with Trivy: a HIGH or CRITICAL finding with a fixed version fails the
build (`ignore-unfixed`, since an unfixed one can't be acted on). On a push to `master` or a release
tag in `thelastpickle/cassandra-reaper`, and only when the `DOCKERHUB_USER` secret is set, it pushes
linux/amd64 and linux/arm64 to `thelastpickle/cassandra-reaper`, next to the Java image: `<version>-go`
for a tag, `master-go` and `<sha>-go` for master. Elsewhere (pull requests, `go-rewrite`, forks) the
push is skipped.

### RGO-44 PR notes

Local acceptance, 2026-12-16 (`make image` at `VERSION=dev`, Trivy 0.77.0):

- smoke test: `/ping` 204, `/webui/index.js` 200 (real UI), `:8081/healthcheck` 200, `docker exec
  <c> sh` fails, system directories root-owned and Reaper's 1001-owned, image user `1001:1001`;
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

## CI

[`.github/workflows/go.yml`](../.github/workflows/go.yml) runs `make lint test build` on changes
under `go/**`, under `src/server/src/main/resources/db/sqlite/**` (the SQLite migrations shared with
the Java server), to `.dockerignore`, or to the workflow file itself, then builds, tests and scans
the image (see [Container image](#container-image)).

[`.github/workflows/go-contract.yml`](../.github/workflows/go-contract.yml) runs `make contract`
(the Java vs Go contract suite, see [contract/README.md](contract/README.md)) nightly, on PRs
touching `go/internal/api/**` or `go/contract/**`, and on pushes to `go-rewrite` touching the suite.

## Contributing

The work is split into tickets. Read [docs/tickets/README.md](docs/tickets/README.md) first. It sets
out the package layout, the porting rules, the allowed dependencies and the definition of done, and
it indexes every ticket.

`go-rewrite` is the integration branch. Branch each ticket off it as `rgo-NN-<short-name>` and open
the PR against `go-rewrite`, not `master`. The details are in the tickets README under "Branching
and integration".

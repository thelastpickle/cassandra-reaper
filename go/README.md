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
go run ./cmd/reaper        # run without building
```

`make image` is a placeholder; RGO-44 fills it in.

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

## CI

[`.github/workflows/go.yml`](../.github/workflows/go.yml) runs `make lint test build` on changes
under `go/**`, under `src/server/src/main/resources/db/sqlite/**` (the SQLite migrations shared with
the Java server), or to the workflow file itself.

## Contributing

The work is split into tickets. Read [docs/tickets/README.md](docs/tickets/README.md) first. It sets
out the package layout, the porting rules, the allowed dependencies and the definition of done, and
it indexes every ticket.

`go-rewrite` is the integration branch. Branch each ticket off it as `rgo-NN-<short-name>` and open
the PR against `go-rewrite`, not `master`. The details are in the tickets README under "Branching
and integration".

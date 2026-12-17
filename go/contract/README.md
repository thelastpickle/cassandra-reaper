# Contract suite (Java vs Go)

Black-box tests that send the same HTTP requests to Java Reaper (the release image) and to Go
Reaper (the image built from this tree), both talking to one Cassandra node with the Management
API, and compare the answers. It also checks that Java Reaper reads a `reaper.db` that Go wrote.

## Running it

```sh
cd go
make contract                        # build the Go image, run the cases, then datacompat.sh
make contract CONTRACT_SKIP_IMAGE=1  # reuse the image already tagged cassandra-reaper:contract-go
```

Needs Docker with Compose v2. `make contract` does three things:

1. `make image VERSION=contract IMAGE=cassandra-reaper:contract-go` (skipped with
   `CONTRACT_SKIP_IMAGE=1`; another tag with `CONTRACT_GO_IMAGE=...`);
2. `go test -tags contract -count=1 -timeout 20m -v ./contract/...`: `TestMain` runs
   `docker compose down -v`, `up -d` on [compose.yaml](compose.yaml) (project `reaper-contract`),
   waits up to 5 minutes for the node's readiness probe and 2 minutes for each Reaper's `/ping`
   204, logs in to both, runs the cases, writes the report and takes the stack down again;
3. [datacompat.sh](datacompat.sh), the data round trip below.

The untagged files (normaliser, diff, runner, report) are ordinary unit tests in `make test`; only
`env_test.go` and the case files carry the `contract` tag.

Environment variables of the tagged tests:

| Variable | Effect |
|---|---|
| `CONTRACT_JAVA_IMAGE`, `CONTRACT_GO_IMAGE` | images of the two Reapers (defaults in `compose.yaml`) |
| `CONTRACT_JAVA_URL`, `CONTRACT_GO_URL` | both set: no compose, use these servers (user and password `admin`) |
| `CONTRACT_KEEP=1` | leave the stack up after the run (`docker compose -p reaper-contract port reaper-go 8080` gives the address) |
| `CONTRACT_REPORT` | report path (default `contract-report.json` here, git-ignored) |
| `CONTRACT_PLAYWRIGHT=1` | also run `TestWebUIPlaywright`: the browser check `go/e2e/webui/check.spec.js` in the pinned Playwright image on the compose network, against `reaper-go` (Playwright's npm package is cached in the Docker volume `reaper-contract-playwright`) |

On a start-up failure the last 50 log lines of each service are printed; a container that exits
ends the wait at once. When servers are reused, their state is whatever earlier runs left: the
cases assume fresh servers, so restart them first.

CI: [`.github/workflows/go-contract.yml`](../../.github/workflows/go-contract.yml) runs
`make contract` nightly, by hand, on PRs touching `go/internal/api/**` or this directory, and on
pushes to `go-rewrite` touching this directory. The report is uploaded as the `contract-report`
artifact.

## The environment

| Service | Image | Notes |
|---|---|---|
| `cassandra` | `k8ssandra/cass-management-api:4.1.12` (digest pinned) | one node, Management API on 8080; reachable from the Reapers as `cassandra`; cluster `Test Cluster` (`testcluster` in Reaper); listens and gossips on its container address (no `USE_MGMT_API`, which would keep it on 127.0.0.1, where the Reapers would reach themselves) |
| `reaper-java` | `thelastpickle/cassandra-reaper:5.2.1` (digest pinned) | app 8080, admin 8081 |
| `reaper-go` | `cassandra-reaper:contract-go` | same ports |

Both Reapers get identical env: `REAPER_STORAGE_TYPE=memory`, `REAPER_HTTP_MANAGEMENT_ENABLE=true`,
auth on with `admin`/`admin`, a fixed `JWT_SECRET`, `TZ=UTC`. Storage is fresh on each run
(`down -v`). All ports are published on `127.0.0.1` with random host ports. There are no compose
healthchecks: the Go image has no shell, so the harness polls from the host.

## What is compared

For each case the runner sends the request to Java, then to Go, and compares:

- **status**: exact;
- **headers**: `Content-Type` (lower-cased, spaces removed), `Location` (path and query, UUIDs masked),
  `Allow` and every `Access-Control-*` header present on either side. `Allow`,
  `Access-Control-Allow-Methods`, `-Allow-Headers` and `-Expose-Headers` are compared as sets.
  `Vary`, `Date`, `Content-Length`, `ETag`, `Last-Modified` and `Cache-Control` are not, unless the
  case lists them in `CompareOpts.Headers`. Every request carries `Origin: http://contract.test`,
  so CORS headers are always exercised;
- **JSON bodies** (Content-Type `application/json` or `+json`), after normalisation:
  key order and `\/` escapes vanish; any UUID, also inside a longer string, becomes `<uuid>`; any
  string that is a whole ISO-8601 date-time becomes `<time>` (a date inside a message is kept);
  numbers compare by value (`3` = `3.0`, `1e2` = `100`); values under `DefaultMaskedKeys` become
  `<masked>` whatever their type (the JWT `token`, run/schedule times, `duration`,
  `estimated_time_of_arrival`, `last_event`, segment `startTime`/`endTime`, `baseRange`,
  `tokenRanges`); arrays under `DefaultUnorderedKeys` (`column_families`, `nodes`, `datacenters`,
  `blacklisted_tables`, `seed_hosts`, `endpointNames`, `errors`) are compared as sets.
  A body that says JSON but does not parse is a mismatch, reported with the raw body;
- **other bodies**: byte for byte, or with UUIDs masked (`CompareOpts.Text = TextMaskUUIDs`).

On a mismatch the test log shows the problems and a unified diff (`--- java`, `+++ go`) of the
normalised bodies. `contract-report.json` has one entry per case: `name`, `result`
(`pass`, `fail`, `expected-different`), `reason`, `problems`, per side `status`, the compared
headers and the raw body (up to 64 KiB), and `diff`.

## Writing a case

Cases live in `*_test.go` files with `//go:build contract` and run through `runCases`:

```go
func TestRepairRuns(t *testing.T) {
	runCases(t, []Case{{
		Name: "run-get",
		Setup: []Request{{Method: "POST", Path: "/repair_run",
			Query:   url.Values{"clusterName": {"test"}, "keyspace": {"ks"}, "owner": {"me"}},
			Capture: map[string]string{"run": "id"}}},
		Request: Request{Path: "/repair_run/{{run}}"},
		Compare: CompareOpts{UnorderedKeys: []string{"replicas"}},
	}})
}
```

- `Request`: `Method` (default GET), `Path`, `Query`, `Form` (sent form-encoded), `JSON` (sent
  as JSON), `Header`, `NoAuth` (no `Authorization`), `Capture`. The runner logs in once per
  server with `POST /login` and sends `Authorization: Bearer <token>` (Basic is rejected by both
  servers, RGO-36).
- **Variables.** `Capture` maps a variable name to a dotted path in the JSON answer (`id`,
  `0.id`, `segments.2.id`); the answer must be 2xx. `{{name}}` in `Path`, `Query`, `Form` and
  `Header` values and JSON string values is replaced with **that server's** value, so Java's run id goes
  to Java and Go's to Go. An unknown variable, a missing path or a capture from a 4xx/5xx answer
  fails the case, naming the server.
- `Setup` requests run before the request on each server; they must answer below 400. Only the
  request itself is compared.
- `Until: &Until{Path: "state", Values: []string{"PAUSED"}, Timeout: time.Minute}` repeats a
  request (setup or compared) every 500 ms on each server until the JSON value at `Path` is one
  of `Values`, or fails the case. `Path` is dotted as in `Capture`; a `*` part matches any
  element (`*.state`: any segment's state). Use it for state that moves on its own (a run
  reaching PAUSED, a segment starting).
- `CompareOpts`: `StatusOnly`; `IgnoreBody` (status and headers only: static UI pages of two
  different UI builds); `Headers` (more headers to compare); `UnorderedKeys`,
  `UnorderedRoot` (compare arrays, or the root array, as sets); `IgnoreKeys` (deleted
  everywhere); `MaskKeys` (masked everywhere); `UnmaskKeys` (taken out of the default masks,
  e.g. `baseRange`/`tokenRanges` when both servers must cut the same segments); `Text`;
  `TextBody` (compare the body as text although the Content-Type says JSON: both servers send
  most error messages as plain text labelled `application/json`). An empty body is compared as
  empty whatever its Content-Type.
- **Expected differences.** `ExpectDifferent: &Different{Reason: "...", Go: Expect{Status: 404,
  Body: "..."}}`: Go's answer must match `Expect` (status if non-zero, body if non-empty, after
  the same normalisation); Java's is recorded in the report but not compared, and the case is
  reported `expected-different`. Use it only for a difference recorded as decided (the tickets
  README "Open decisions", a "Note from" in RGO-45, or `go/README.md`). `Dropped("snapshots")`
  builds the expectation for an endpoint of a dropped feature; `DroppedEndpoints` lists their
  path prefixes.
- **State.** Cases run in a fixed order, each against Java then Go, and there is no reset between
  cases: both servers see the same sequence of requests, so their state evolves the same way. A
  case that needs a clean slate (no clusters, no runs) runs before the cases that create state,
  or deletes what it needs gone in its `Setup`. Register the cluster with `seedHost=cassandra`;
  there is one node so far. Go runs top-level tests in file-name order: `smoke_test.go` first
  (no cluster), then the `suite_*` files (`suite_client_go_*`, RGO-46; `suite_webui_*`, RGO-47), then
  `webui_playwright_test.go` (off unless `CONTRACT_PLAYWRIGHT=1`).
  Each suite file leaves no cluster, run or schedule behind (and cleans up in `t.Cleanup` on
  failure). A run whose tables overlap a schedule's with other options is refused by both
  (409 "An existing repair unit conflicts with your repair run"): schedules go on
  `contract_sched`, runs on `contract_ks`.
- **Schema.** `ensureSchema(t)` ([schema_test.go](schema_test.go)) creates, once per process,
  keyspace `contract_ks` (tables `t1`, `t2`) for runs and `contract_sched` (`t1`) for schedules,
  with `cqlsh` in the node's container; constants `clusterName`, `seedHost`, `testKeyspace`,
  `scheduleKeyspace`. Against reused servers it only logs that they must exist.
- **reaper-client-go.** [client_go_calls.md](client_go_calls.md) lists the calls of the operator's
  client; `TestClientGoCalls` has a case for each, and `TestClientGo` runs the real client
  (`github.com/k8ssandra/reaper-client-go`, imported only here) against both servers.
- **Web UI.** [webui_calls.md](webui_calls.md) lists every REST call of the UI (`src/ui/app`)
  with its call site, parameters and status (kept, N/A on Go, Go-only). `TestWebUICalls` sends
  each kept call as the UI does (jQuery's `X-Requested-With` and `Accept`, form bodies with
  `charset=UTF-8`, `$.param` queries, the static pages with the `jwtToken` cookie, compared with
  `IgnoreBody`); `TestWebUIFlow` runs the UI's main flow with the token its own login returned
  (`Header` values take `{{vars}}`).

Any difference a case shows is a finding: fix Go, or record a decision, never bend the case. When
a mismatch needs a unit-level reproduction, add a fixture to
`internal/api/view/testdata/javaviews/` (Java view JSON from `ViewGoldenFixture.java`, RGO-37) or
a capture to `internal/api/testdata/java/`.

## Data round trip: Go writes, Java reads

[datacompat.sh](datacompat.sh) runs `TestJavaDB_roundTrip` with `REAPER_JAVA_DB_KEEP`, so Go
modifies a copy of the Java-written fixture (`internal/storage/testdata/java-db/reaper.db`: cluster
states, a paused run, a finished segment, a new run with three segments, a schedule's history),
then starts the Java image on that `reaper.db` with the same env as above. It checks
`GET /cluster` lists `seeds` and `jmx`, `GET /repair_schedule` returns the fixture's three
schedules, and that no `ERROR` log line names the storage (`MemoryStorageFacade`, SQLite,
`SQLException`); errors about the fixture's unreachable clusters are expected. JSON is checked
with `jq` when installed, else with a small Go program. `KEEP=1` leaves the container and the
directory for inspection.

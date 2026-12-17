# RGO-45 Contract suite harness (Java vs Go) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `go/contract/` runs the same HTTP requests against Java Reaper (release image) and Go
Reaper (the RGO-44 image), both talking to one Management API node, and compares status,
selected headers and normalised bodies. `make contract` runs it locally with Docker and a new
CI workflow runs it nightly, on PRs touching `go/internal/api/**`, and on pushes to
`go-rewrite` that touch the suite. It also runs the data-compat round trip (Go writes the
Java-written fixture DB, Java Reaper starts on it and serves `GET /cluster` and
`GET /repair_schedule`). Four smoke cases prove the harness.

**Architecture:** the comparison engine (requests, variable capture, normalisation, diff,
report) is plain Go in **untagged** files of package `contract`, unit-tested in `make test`
against two `httptest` servers. Only the parts that need Docker are behind `//go:build
contract`: `TestMain` that brings up `docker compose`, and the smoke cases. `make contract`
builds the Go image, runs `go test -tags contract ./contract/...`, then `datacompat.sh`.

**Tech Stack:** stdlib only (`net/http`, `encoding/json`, `math/big`, `os/exec` for `docker
compose`). No testcontainers (not on the allowed list; compose is enough). Docker Compose v2,
GitHub Actions (`actions/upload-artifact@v4`).

**Spec:** `go/docs/tickets/RGO-45-contract-harness.md` with all its "Note from" sections (read
them: they list the tolerated deviations); design spec `go/docs/specs/2026-12-07-go-rewrite-design.md`
"Verification → Contract suite"; batch 9 paragraph of `go/docs/specs/2026-12-14-ticket-automation-design.md`.

## Global Constraints

- Allowed dependencies only (tickets README rule 5): no new module in `go.mod`.
- A Go-vs-Java difference found by a case is a **finding**, not a test to bend. If it is not
  recorded as decided in the tickets README "Open decisions", a "Note from" in RGO-45, or
  `go/README.md`, stop and report `blocked` with the two responses.
- `make lint test build` stays green without Docker; the `contract` tag never runs in `make test`.
- Coverage gate (80 % of hand-written code) applies to the untagged `contract` files.

## Decisions (builder's calls)

1. **Java side: `thelastpickle/cassandra-reaper:5.2.1@sha256:42fca44d3fe2f0dca8ebea913d50a04703170d088d8c7c96ae9ec31a56b5ea93`**
   (the current release; `:latest` has the same digest on 2026-12-17). Its server code equals
   the Java on `go-rewrite` except `CassandraStorageFacade` (not used) and dependency bumps,
   so captures made from the repository jar stay valid.
2. **Management API node:** `k8ssandra/cass-management-api:4.1.12@sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf`
   (the one `internal/api/testdata/java/live.sh` uses), env `USE_MGMT_API=true`,
   `MAX_HEAP_SIZE=500M`, `HEAP_NEWSIZE=100M`. One node; RGO-46 to 48 may add a second.
3. **`go/contract/compose.yaml`**, project name `reaper-contract`, services `cassandra`,
   `reaper-java`, `reaper-go` on the default compose network. Images from env with defaults:
   `CONTRACT_JAVA_IMAGE` (decision 1), `CONTRACT_GO_IMAGE` (default
   `cassandra-reaper:contract-go`). Both Reapers get **identical** env:
   `REAPER_STORAGE_TYPE=memory`, `REAPER_HTTP_MANAGEMENT_ENABLE=true`,
   `REAPER_AUTH_ENABLED=true`, `REAPER_AUTH_USER=admin`, `REAPER_AUTH_PASSWORD=admin`,
   `JWT_SECRET=contract-suite-secret-0123456789-0123456789-abcdef`, `TZ=UTC`. No volumes:
   storage is fresh because the harness runs `down -v` before `up` and after the run (the
   containers' own `/var/lib/cassandra-reaper` volume is anonymous and removed with `-v`).
   Ports published on `127.0.0.1` with a random host port (`"127.0.0.1::8080"`, and `::8081`
   for the Reapers); the harness reads them with `docker compose port`. No `healthcheck:`
   (the Go image has no shell; RGO-44 note): the harness polls from the host.
   Clusters are registered by later tickets with `seedHost=cassandra`.
4. **Starting state.** Cases run in a fixed order, each against Java then Go, and the two
   servers see the same sequence of requests, so their state evolves identically. There is no
   reset between cases. A case that needs a clean slate (e.g. "no clusters") runs before the
   cases that create state, or deletes in its `Setup`. Say this in the README.
5. **Auth.** The runner logs in once per server with `POST /login` form
   (`username=admin&password=admin&rememberMe=false`) and sends `Authorization: Bearer <token>`
   on every request unless `Request.NoAuth` (RGO-36 note: Basic is rejected by both). Every
   request also carries `Origin: http://contract.test` so CORS headers are exercised.
6. **Compared headers.** `Content-Type` (media type and parameters, lower-cased, spaces
   removed), `Location` (path and query only), every `Access-Control-*` header present on
   either side, and `Allow`; comma-separated values of `Allow`,
   `Access-Control-Allow-Methods`, `Access-Control-Allow-Headers` and
   `Access-Control-Expose-Headers` compared as sets. Never compared: `Vary` (RGO-35, RGO-38),
   `Date`, `Content-Length`, `ETag`, `Last-Modified`, `Cache-Control` unless a case lists it in
   `CompareOpts.Headers`.
7. **Normalisation of JSON bodies** (parse both with `json.Decoder.UseNumber`, compare the
   normalised trees, so key order and `\/` escapes vanish):
   - any string matching a UUID → `"<uuid>"` (also inside longer strings, e.g. messages);
   - any string that parses as an ISO-8601 date-time (Java and Go formats, with or without
     millis, `Z` or offset) → `"<time>"`;
   - values under masked keys → `"<masked>"`, whatever their type. `DefaultMaskedKeys` lists
     `token`, `last_event`, `duration`, `estimated_time_of_arrival`, the token-range keys and
     every time-valued key of the views: derive the list from the `json:` tags in
     `internal/api/view` (times, durations, ETAs, `start_token`/`end_token`/token ranges) and
     write it out in `normalize.go`; a unit test parses `internal/api/view/*.go` tags and fails
     if a listed key no longer exists there;
   - numbers: compare by value (`big.Float` parsed from the `json.Number`, rendered with
     `Text('g', -1)`), so `3` equals `3.0`;
   - arrays under `DefaultUnorderedKeys` (`column_families`, `nodes`, `datacenters`,
     `blacklisted_tables`, `seed_hosts`, `endpointNames`, `errors`) plus
     `CompareOpts.UnorderedKeys`, and the root array when `CompareOpts.UnorderedRoot`, are
     sorted by their canonical JSON encoding after normalising the elements;
   - `CompareOpts.IgnoreKeys` are deleted before comparing.
   Non-JSON bodies (Content-Type not `application/json`): exact, or UUIDs masked with
   `CompareOpts.Text = TextMaskUUIDs`; `CompareOpts.StatusOnly` skips body and headers.
8. **Expected differences.** `CompareOpts.ExpectDifferent *Different{Reason string; Go Expect}`
   with `Expect{Status int; Body string}` (Body optional, compared after normalisation): the
   Go response must match `Expect`; the Java response is recorded in the report but not
   compared, and the case is reported `expected-different` with the reason. The smoke case is
   `GET /snapshot/x` (dropped feature, Go 404). Keep a package-level
   `DroppedEndpoints = []string{"/snapshot", "/diag_event", "/node/tpstats", "/node/dropped",
   "/node/clientRequestLatencies", "/node/compactions"}` (RGO-42 note) that later cases use to
   build such expectations.
9. **Variables.** `Request.Capture map[string]string` (var name → dotted JSON path, e.g.
   `"run_id": "id"`, `"first": "0.id"`) stores values from that server's response; `{{name}}`
   in `Path`, `Query` values, `Form` values and `JSON` string values is replaced per server.
   An unknown variable or a missing path fails the case with a clear message.
10. **Report.** On mismatch, the test log gets a unified diff (`--- java`, `+++ go`, 3 lines of
    context) of the normalised pretty-printed bodies plus status and header differences.
    `contract-report.json` (path from `CONTRACT_REPORT`, default `contract-report.json` in the
    package directory, git-ignored) holds, per case: `name`, `result`
    (`pass`/`fail`/`expected-different`), `reason`, and per side `status`, compared headers,
    raw body (truncated to 64 KiB), plus `diff`. The diff is a small LCS line diff written in
    `diff.go` (no dependency).
11. **Local reuse.** `CONTRACT_JAVA_URL` and `CONTRACT_GO_URL` set → skip compose and use those
    servers (with the same credentials). `CONTRACT_KEEP=1` → leave the stack up after the run.
    On a start-up failure, print the last 50 lines of each service's `docker compose logs`.
12. **Waiting.** Up to 5 min for Cassandra (`GET /api/v0/probes/readiness` 200 on the node's
    published 8080) and up to 2 min for each Reaper (`GET /ping` 204, plain, no auth).
13. **Data-compat round trip: `go/contract/datacompat.sh`.** No Java/Maven needed: (a) run
    `go test ./internal/storage -run '^TestJavaDB_roundTrip$' -count=1` with
    `REAPER_JAVA_DB_KEEP=<tmpdir>`; (b) make the dir world-writable (`chmod 0777` dir, `0666`
    file) so the image's uid 1001 can open it; (c) `docker run -d` the Java image of decision 1
    with the same env as compose, `REAPER_MEMORY_STORAGE_DIRECTORY` left default and the dir
    mounted at `/var/lib/cassandra-reaper/storage`; (d) wait for `/ping` 204, log in, check
    `GET /cluster` is 200 and lists `seeds` and `jmx`, `GET /repair_schedule` is 200 and is a
    JSON array with the fixture's schedules (`active`, `paused`, `adaptive` in
    `golden.json`, adjusted for whatever `TestJavaDB_roundTrip` adds or deletes: read it); (e) fail on any Java log line at `ERROR` that names
    storage (`MemoryStorageFacade`, `SQLite`, `SQLException`, `sqlite`) — errors about the
    fixture's unreachable clusters are expected and ignored; print the logs on failure; (f)
    remove the container and dir. Parse JSON with `jq` if present on the CI runner (it is on
    `ubuntu-latest`), else with a tiny `go run` helper — say which in the script. If Java
    cannot read what Go wrote, that is an RGO-12 regression: report `blocked`.
14. **`make contract`** in `go/Makefile`: unless `CONTRACT_SKIP_IMAGE=1`, `$(MAKE) image
    VERSION=contract IMAGE=$(CONTRACT_GO_IMAGE)` (default `cassandra-reaper:contract-go`);
    then `CONTRACT_GO_IMAGE=... go test -tags contract -count=1 -timeout 20m -v ./contract/...`;
    then `contract/datacompat.sh`. **Lint** also covers tagged files: add
    `go vet -tags contract ./contract/...` and run staticcheck a second time with
    `-tags contract ./contract/...`.
15. **CI: `.github/workflows/go-contract.yml`**, name `Go contract`, on `schedule` (nightly
    `0 3 * * *`), `workflow_dispatch`, `pull_request` with paths `go/internal/api/**`,
    `go/contract/**` and the workflow file, and `push` to `go-rewrite` with paths
    `go/contract/**` and the workflow file (so this ticket's push shows it working; scheduled
    runs only fire once the file is on the default branch, say so in a comment). One job,
    `timeout-minutes: 40`, `ubuntu-latest`: checkout, setup-go (as `go.yml`), `make -C go
    contract`, then `actions/upload-artifact@v4` of `go/contract/contract-report.json` with
    `if: always()`. Add a license header like `go.yml`'s. Check with
    `docker run --rm -v "$PWD:/repo" -w /repo rhysd/actionlint:latest`.
16. **Smoke cases** (`smoke_test.go`, tagged), in this order:
    - `ping`: `HEAD /ping`, `NoAuth` → 204 on both;
    - `login`: `POST /login` form, `NoAuth`, body `{token, username, roles}` with `token`
      masked; `username` and `roles` compared;
    - `cluster-list-empty`: `GET /cluster` → 200 `[]`;
    - `cluster-list-no-auth`: `GET /cluster`, `NoAuth` → status and `Content-Type` compared
      (401 on both expected; if bodies differ in a way no note records, that's a finding);
    - `snapshot-dropped`: `GET /snapshot/x`, `ExpectDifferent{Reason: "dropped: snapshots",
      Go: Expect{Status: 404}}`.

## File Structure

- `go/contract/case.go` — `Request`, `Case`, `CompareOpts`, `Different`, `Expect`, `TextMode`,
  `DroppedEndpoints`.
- `go/contract/normalize.go` — `DefaultMaskedKeys`, `DefaultUnorderedKeys`,
  `NormalizeJSON(body []byte, opts CompareOpts) (any, error)`, `Canonical(v any) string`
  (pretty, sorted keys), header normalisation.
- `go/contract/diff.go` — `UnifiedDiff(a, b, nameA, nameB string) string`.
- `go/contract/runner.go` — `Server{Name, BaseURL, User, Password string}`,
  `Runner{Java, Go Server; Client *http.Client}`, `(*Runner) Login(ctx) error`,
  `(*Runner) Run(ctx, c Case) CaseResult`, `vars` expansion and capture.
- `go/contract/report.go` — `CaseResult`, `Report`, `(Report) WriteFile(path string) error`.
- `go/contract/*_test.go` (untagged) — unit tests with two `httptest.Server`s.
- `go/contract/env_test.go` (`contract`) — `TestMain`: compose up/wait/down, global `runner`.
- `go/contract/smoke_test.go` (`contract`) — decision 16.
- `go/contract/compose.yaml`, `go/contract/datacompat.sh`, `go/contract/README.md`,
  `go/contract/.gitignore` (`contract-report.json`).
- `go/Makefile`, `.github/workflows/go-contract.yml`.

## Review Focus

1. A Java/Go body difference hidden by over-masking: a masked key or the UUID/time regex must
   not swallow fields RGO-46/47 need to compare (e.g. `state`, `owner`, `cluster_name`). Test:
   two bodies differing only in `state` are a mismatch.
2. Number formatting `3` vs `3.0` and `1e2` vs `100` compare equal; `1` vs `2` do not.
3. A response that is not valid JSON while Content-Type says JSON is reported as a mismatch
   with the raw body, not a panic.
4. Capture of a variable from a failed (4xx/5xx) setup response fails the case with the
   server's name and status.
5. A compose start-up failure (e.g. an image that exits) ends the run within the time limit
   with the service logs printed, not a hang.

## Tasks

### Task 1: normalisation and diff
- [ ] Tests first (`normalize_test.go`, `diff_test.go`): key order and `\/` escapes equal;
  UUID inside a message masked; Java `2026-12-17T10:00:00Z` vs Go `2026-12-17T10:00:00.123Z`
  both `<time>`; numbers (Review Focus 2); default unordered keys sorted, other arrays kept in
  order (`segments` order matters); `UnorderedRoot`; `IgnoreKeys`; Review Focus 1; the
  `DefaultMaskedKeys`-exist-in-`internal/api/view` test (decision 7); `UnifiedDiff` of two
  3-line texts gives the expected hunk; equal inputs give `""`.
- [ ] Implement `case.go` types, `normalize.go`, `diff.go`. `go test ./contract/` passes.
  Commit `go/contract: normalisation and diff (RGO-45)`.

### Task 2: runner and report
- [ ] Tests first (`runner_test.go`, `report_test.go`) with two `httptest` servers playing Java
  and Go: login sends the form and stores each server's token; Bearer and `Origin` sent;
  equal responses pass; status, header (decision 6, including `Allow` as a set and `Location`
  path only) and body mismatches fail with a diff; `StatusOnly`; `TextMaskUUIDs`;
  `ExpectDifferent` passes when Go matches `Expect` and fails when not, whatever Java says;
  capture + `{{var}}` expansion uses each server's own value; Review Focus 3 and 4; the report
  file round-trips through `encoding/json` with the fields of decision 10.
- [ ] Implement `runner.go` and `report.go`. Commit `go/contract: runner, variables and report (RGO-45)`.

### Task 3: Docker environment, smoke cases, make contract
- [ ] `compose.yaml` (decisions 2, 3), `env_test.go` (decisions 11, 12, Review Focus 5; write
  the report in `TestMain` after `m.Run()`), `smoke_test.go` (decision 16), `.gitignore`,
  `make contract` and lint changes (decision 14).
- [ ] Run `make contract` locally (Docker is running; Java image already pulled). All smoke
  cases pass, or a difference is either recorded (expected) or a finding (stop). Run it a
  second time to show a clean restart. Commit `go/contract: compose environment and smoke
  cases (RGO-45)`.

### Task 4: data-compat round trip
- [ ] `datacompat.sh` (decision 13), called by `make contract`. Run it alone and through
  `make contract`. Commit `go/contract: Go-writes, Java-reads round trip (RGO-45)`.

### Task 5: CI workflow and docs
- [ ] Decision 15; actionlint clean. `go/contract/README.md`: what it compares, how to run
  (`make contract`, reuse running servers, keep the stack), how to write a case (fields,
  variables, masks, expected differences, the state rule of decision 4), and where to put a
  unit-level reproduction (RGO-37 note: `internal/api/view/testdata/javaviews/`). Update the
  storage fixture README sentence "CI has no Java; this check is wired into the contract job
  by RGO-45" to say how it is wired. Add "Note from RGO-45" sections to RGO-46, RGO-47 and
  RGO-48 (how to add cases, compose base and service names, `seedHost=cassandra`, the state
  rule, one node only so far). Commit `go/docs: contract suite README, CI, notes (RGO-45)`.
- [ ] `make lint test build` in `go/`, then `make contract` once more; self-review against the
  acceptance criteria. Report, including every difference the smoke cases showed and how it
  was classified.

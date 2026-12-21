# Code Quality Checks in CI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make four automated quality checks of the Go Reaper blocking in CI from the start: broad static analysis with complexity and duplication limits, fuzzing of the input parsers, repeated race-detector runs, and mutation testing with score floors. Bring the existing code up to every gate instead of exempting it.

**Architecture:**
- **Every push and PR** (existing `go.yml`): golangci-lint runs inside `make lint` with gocognit ≤ 30 and dupl, with no exemptions. A complexity hotspot table goes into the job summary.
- **Long checks** (new `go-quality.yml`, all blocking): fuzzing, repeated race runs, and mutation testing. Mutation runs on the full packages nightly, by hand and on pushes to `go`, and on the changed files only (`--diff`) for PRs.
- **Code first, then gates:** the existing code is brought up to each gate before the gate is turned on. Tests are strengthened (mutation floors) before the complex functions are refactored, so the refactors happen under the strongest tests.

**Tech Stack:** Go 1.26 (`go/go.mod`), GNU make, GitHub Actions, golangci-lint v2.16.0, gocognit v1.3.0, gremlins v0.10.0, Go native fuzzing.

**Spec:** There is no separate spec document. The requirements are "layer 1" as agreed with the maintainer on 2026-12-21, plus two rulings from them: no complexity exemption (rewrite instead), and mutation testing fails CI from the start. Both are restated under Global Constraints. The baseline numbers were measured on `go` at `d341c04b`.

## Global Constraints

- **Working directory:** the repository is `/Users/alexanderdejanovski/projects/thelastpickle/cassandra-reaper`, branch `go`, and all Go code is under `go/`. Do not push: the maintainer pushes.
- **Tool versions, used verbatim:**
  - `golangci-lint` `github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0`
  - `gocognit` `github.com/uudashr/gocognit/cmd/gocognit@v1.3.0`
  - `gremlins` `github.com/go-gremlins/gremlins/cmd/gremlins@v0.10.0`
- **Pinning:** each version is a `?=` Makefile variable next to `STATICCHECK_VERSION`, with a one-line comment. No tool enters `go.mod`.
- **Generated code:** `internal/management/mgmtapi/gen` is excluded from every check: lint, complexity and mutation. Nothing else is excluded.
- **No exemptions for complexity or duplication.** No `//nolint:gocognit`, no `//nolint:dupl`, no raised threshold, no excluded file. Every production function is at gocognit ≤ 30 and no production code trips dupl at threshold 100. (Test files are outside both linters, as is usual.)
- **Mutation floors, per package:** test efficacy ≥ 90% and mutant coverage ≥ 90%, for each of `internal/core`, `internal/config`, `internal/api`, `internal/service`, `internal/storage` and `internal/management/httpproxy`. They are set as `MUTATION_EFFICACY ?= 90` and `MUTATION_COVERAGE ?= 90` and passed as `--threshold-efficacy` and `--threshold-mutant-coverage`. Nothing is excluded from mutation (no `--exclude-files`) except generated code. A mutant that survives because it is equivalent (no test could tell it apart) is removed by simplifying the code so the mutation no longer exists, not by exclusion.
- **Lint suppressions** are allowed only for the false positives listed in the Baseline, as `//nolint:<linter> // <reason>`. nolintlint requires both the linter and the reason.
- **`make lint` keeps its current steps:** `go vet`, the gofmt check, and standalone staticcheck for both `./...` and `-tags e2e ./e2e/...`. golangci-lint is added; its own staticcheck stays disabled, because golangci-lint ignores the 28 existing `//lint:ignore ST1005` directives and standalone staticcheck honours them.
- **Refactors preserve behaviour.**
  - Existing tests are not edited or deleted; only new tests are added.
  - A refactor is extract-function or extract-type, plus early returns. It never reorders side effects such as storage writes, logs, metrics or Management API calls.
  - Log messages and Java-parity comments move with their code, unchanged.
- **Defect fixes:** each real defect the lint finds gets a test that fails before the fix. Java-parity behaviour (code commented `// Java…`) is not a defect.
- **Workflow conventions:** match `go.yml` (licence header, `actions/checkout@v4`, `actions/setup-go@v5` with `go-version-file: go/go.mod` and `cache-dependency-path: go/go.mod`, `working-directory: go`, `permissions: contents: read`).
- **Commits:** one commit per task. Messages start `go/quality:` and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Validation:** `make lint test build` passes after every task, and owned coverage stays ≥ 80%.

## Baseline (measured 2026-12-21)

**gocognit above 30, production code.** Each one is rewritten (Tasks 7-9):

| Function | Cognitive complexity |
|---|---|
| `(*RepairRunner).startNextSegment`, `internal/service/repair_runner.go` | 59 |
| `(*SchedulingManager).ManageSchedule`, `internal/service/scheduling_manager.go` | 46 |
| `checkRequestForAddRepair`, `internal/api/repair_run.go` | 44 |
| `(*SegmentGenerator).GenerateSegments`, `internal/service/segment_generator.go` | 42 |
| `(*SegmentRunner).handleJmxNotificationForCassandra22`, `internal/service/segment_runner.go` | 32 |

The next band (25-28) passes the gate but is close to it:
- `parseScheduleTriggerTime` (28);
- `GetOrCreateRepairUnit`, `loadJKS`, `javahash (*hashMap).resize` and `processEndpointStates` (26 each);
- `covergate.Analyze` and `(*RepairRunner).repairSegment` (25 each).

**dupl, production code.** Both groups are rewritten (Task 9):
- `internal/service/repair_schedule_service.go` 84-111 and 117-145;
- `internal/storage/repair_run_dao.go:361-379`, `repair_schedule_dao.go:276-294` and `repair_segment_dao.go:381-399`.

**Other production findings, already triaged (Task 10):**

| Finding | Ruling |
|---|---|
| nilerr `internal/api/repair_run.go:133` | Intentional Java parity (comment above it): suppress. |
| errorlint `internal/api/middleware.go:72` (`v == http.ErrAbortHandler`) | `v` is a recover() value, not an error chain: suppress. |
| errorlint `internal/api/view/nodes_status.go:205` (`numErr.Err == strconv.ErrRange`) | Comparing a sentinel inside `*NumError`: suppress. |
| bodyclose, 12 in `internal/management/httpproxy/{proxy,repair}.go` | Each is a generated client's `Execute()` second return. The generated client reads and closes the body itself, which you can confirm in `mgmtapi/gen`. Suppress, or add the client package to bodyclose's exclusions if v2.16.0 supports it. Fix any that is a real unclosed body. |
| contextcheck, 12 | Triage each: pass the caller's ctx where one is in scope and the callee takes one; suppress where a detached lifetime is intended (shutdown, background gauges). |
| gosec G115 (18), G304 (4), G404 (3), G705 (1), G101 (1) | Triage each. G115 conversions with a bounded range, G304 paths from operator config, and G404 math/rand for non-secret IDs: suppress with the bound or reason. Fix a real overflow or a secret-bearing use of math/rand. |
| noctx (3: `net.Listen` ×2, `sql.DB.Ping`) | Use the ctx variant where a ctx is in scope; otherwise suppress. |
| errcheck on `rows.Close` (9), `resp.Body.Close` (2), `f.Close` (2) | `rows.Close` is covered by rowserrcheck/`rows.Err()`: add `(*database/sql.Rows).Close` to errcheck's exclusions. `f.Close` on a written file is a real defect: return its error. A read-only close is suppressed. |

The broad run also produced findings that this plan does not enable. They are deliberately excluded as noise for this codebase, not forgotten:
- gosec G706 (log injection via structured slog attributes);
- revive;
- nilnil, prealloc, forcetypeassert and unparam;
- errcheck on `fmt.Fprint*`.

**Mutation, `internal/core`:** 1 min 52 s with 4 workers. Efficacy 93.92% (170 killed, 11 lived, 8 not covered); mutant coverage 95.77%. The other five packages are not measured yet; Task 1 measures them.

## Review Focus

1. **A refactored scheduling or repair function must run segments and schedules exactly as before,** including the order of storage writes and Management API calls, and the "postpone if a run of the unit is RUNNING or PAUSED" rule. The guard is the characterization tests written before each refactor (Tasks 7-8). The e2e scenarios `Test06_schedule`, `Test07_no_overlap` and `Test08_rf1_clean_logs` (`make e2e`) run once after Task 8.
2. **A new function over gocognit 30, or a `//nolint:gocognit`, must fail `make lint`.** The second is caught by nolintlint and by a `grep` in `make lint`. Prove both once (Task 10).
3. **A fuzz failure in CI must leave a reproducer the maintainer can download and replay.** Go writes it to `<pkg>/testdata/fuzz/<Target>/`, so the workflow uploads those directories on failure (Task 12).
4. **`go test -fuzz` refuses a pattern that matches more than one target in a package.** The fuzz script anchors each target (`^Name$`); `internal/core`, which has two, proves it (Task 11).
5. **A PR that touches no file of a matrix package must not fail mutation:** gremlins `--diff` exits 20 then, and the PR job treats 20 as a pass. A PR that lowers a touched package below a floor must fail (Task 12).

---

### Task 1: Mutation script, make targets, and the baseline for all six packages

**Files:**
- Create: `go/internal/tools/quality/mutation.sh` (executable, licence header as in `internal/tools/imagecheck/smoke.sh`)
- Modify: `go/Makefile` (`GREMLINS_VERSION ?= v0.10.0`, `MUTATION_EFFICACY ?= 90`, `MUTATION_COVERAGE ?= 90`, targets `mutation`, `mutation-header`, `.PHONY`), `go/.gitignore` (`mutation-*.json`)
- Create: `go/docs/quality-baseline.md` (the measured table, updated by Tasks 2-6 and 7-9)

**Interfaces:**
- Produces: `make mutation PKG=<dir> [DIFF=<git ref>]`, which runs `mutation.sh <dir> [<ref>]`. The script:
  - installs gremlins with `go install …@$GREMLINS_VERSION` when `$(go env GOPATH)/bin/gremlins` is missing or reports a different version;
  - runs, inside `go/<dir>`, `gremlins unleash --workers <ncpu> --timeout-coefficient 3 --threshold-efficacy $MUTATION_EFFICACY --threshold-mutant-coverage $MUTATION_COVERAGE --output <go>/mutation-<dir with / as ->.json .`, adding `--diff <ref>` when a ref is given;
  - prints one Markdown row to stdout: `| <dir> | <efficacy %> | <mutant coverage %> | <killed> | <lived> | <not covered> | <timed out> |`, read from the JSON with `jq`;
  - exits with gremlins' code, except 20 (diff touched no file of this package), which becomes 0 after printing `| <dir> | no changed files | | | | | |`.
- Produces: `make mutation-header`, which prints the header and separator rows of that table.

- [ ] **Step 1: Write the script and the targets**
- [ ] **Step 2: Check the core baseline and the exit codes**

Run: `cd go && make mutation PKG=internal/core`
Expected: exit 0, and a row with efficacy about 93.9 and coverage about 95.8, within a point of the Baseline.

Run: `cd go && make mutation PKG=internal/core MUTATION_EFFICACY=99`
Expected: exit 10.

Run: `cd go && make mutation PKG=internal/core DIFF=HEAD`
Expected: exit 0 with the "no changed files" row.

- [ ] **Step 3: Measure the other five packages and write the baseline**

Measure them one at a time with `MUTATION_EFFICACY=0 MUTATION_COVERAGE=0` so the run completes. Record each row and its wall time in `go/docs/quality-baseline.md`, using the header from `make mutation-header` plus a `Wall time` column. Also note the 4-worker wall time: any package over 200 minutes needs the sharding fallback in Task 12.

- [ ] **Step 4: Commit**

The message is `go/quality: mutation testing script with score floors, baseline`.

---

### Tasks 2-6: Raise each package to the mutation floors

One task per package, in this order:
- Task 2: `internal/core` and `internal/config`
- Task 3: `internal/api`
- Task 4: `internal/management/httpproxy`
- Task 5: `internal/storage`
- Task 6: `internal/service`

Each task has the same shape. A package already at both floors in the baseline only needs Step 4 (check and commit).

**Files:**
- Test: new tests in the package's existing `_test.go` files, or a new `<topic>_test.go` next to them
- Modify: production code only to remove an equivalent mutant (Global Constraints) or to fix a defect a new test exposes. Each such fix is listed in the commit message.

**Interfaces:**
- Consumes: `make mutation PKG=…` (Task 1). The JSON's mutants with status `LIVED` or `NOT COVERED`, with their file, line and mutator, form the worklist.

- [ ] **Step 1: List the surviving mutants**

Run `make mutation PKG=<pkg> MUTATION_EFFICACY=0 MUTATION_COVERAGE=0` and list the `LIVED` and `NOT COVERED` mutants from `go/mutation-<pkg>.json`.

- [ ] **Step 2: Kill each one with a test of observable behaviour**

For each mutant, write a test whose assertion fails under the mutation. Assert on the exact value at the boundary the mutation moves: a return value, a stored row, an HTTP status and body, or a Management API call recorded by the package's existing fakes. Never assert on internals added just for the test. If no observable behaviour can tell the mutant apart, it is equivalent: simplify the code so the mutation site goes away, and note it in the commit.

- [ ] **Step 3: Run the tests**

Run `go test -race ./<pkg>/`. Expected: PASS.

- [ ] **Step 4: Check the floors and update the baseline**

Run: `make mutation PKG=<pkg>`, at the default floors.
Expected: exit 0. Update the package's row in `go/docs/quality-baseline.md`.

- [ ] **Step 5: Run `make lint test`, then commit**

The message is `go/quality: <pkg> to the mutation floors`, followed by a count of the tests added and any code simplified or fixed.

---

### Task 7: Rewrite `startNextSegment` and `handleJmxNotificationForCassandra22` below gocognit 30

**Files:**
- Modify: `go/internal/service/repair_runner.go`, `go/internal/service/segment_runner.go`
- Test: new characterization tests in `go/internal/service/repair_runner_test.go` and `segment_runner_test.go`

**Interfaces:**
- Consumes: the package's existing fakes and helpers. The names of the extracted helpers are the implementer's choice: unexported methods on the same receiver, each named after the decision it makes (for example `segmentsReadyFor…`, `postponeIf…`).
- Produces: unchanged exported API.

- [ ] **Step 1: Map the branches of both functions to their tests**

Run: `go test -coverprofile=/tmp/svc.out ./internal/service/ && go tool cover -func=/tmp/svc.out | grep -E 'startNextSegment|handleJmxNotificationForCassandra22'`, then read the HTML view (`go tool cover -html`) for both functions.
Expected: 100% of their statements. Any uncovered branch gets a characterization test first, asserting what the code does now, and it must pass before refactoring.

- [ ] **Step 2: Extract the branches into helpers until both functions are under 30**

Run: `go run github.com/uudashr/gocognit/cmd/gocognit@v1.3.0 -over 30 ./internal/service/`
Expected: neither function listed, and no new function over 30.

- [ ] **Step 3: Run the tests and check the mutation floor**

Run: `go test -race ./internal/service/ && make mutation PKG=internal/service`
Expected: PASS and exit 0. Existing tests are untouched (`git diff --stat` shows no deleted test lines).

- [ ] **Step 4: Run `make lint test`, then commit**

The message is `go/quality: split startNextSegment and handleJmxNotificationForCassandra22`.

### Task 8: Rewrite `ManageSchedule` and `GenerateSegments` below gocognit 30

Same files pattern (`scheduling_manager.go`, `segment_generator.go` and their `_test.go` files) and the same four steps as Task 7, for these two functions.

`GenerateSegments` has golden fixtures (`testdata/segmentgen/fixture.json`) that must still pass unchanged.

After Step 3, run the three schedule e2e scenarios (Review Focus 1):

Run: `cd go && make image VERSION=e2e IMAGE=cassandra-reaper:e2e-go && go test -tags e2e -count=1 -timeout 60m -v -run 'Test06_schedule|Test07_no_overlap|Test08_rf1_clean_logs' ./e2e/`
Expected: PASS.

The commit message is `go/quality: split ManageSchedule and GenerateSegments`.

### Task 9: Rewrite `checkRequestForAddRepair` and remove both dupl groups

**Files:**
- Modify: `go/internal/api/repair_run.go`, `go/internal/service/repair_schedule_service.go`, `go/internal/storage/{repair_run_dao,repair_schedule_dao,repair_segment_dao}.go`
- Test: characterization tests where Step 1 finds an uncovered branch

`checkRequestForAddRepair`: split it into one validator per request concern, each returning the same `(status, message)` the original returns at that point, in the original order. The first failing check must still win: the existing API tests pin the messages.

The dupl groups:
- **`repair_schedule_service.go` 84-111 / 117-145:** extract the shared body into one function, parameterized on what differs.
- **The three DAO blocks:** extract one shared helper in `internal/storage`, parameterized on the table or row type, the way the package already shares helpers (look for an existing generic or `scan…` helper first and reuse it).

- [ ] **Step 1: Coverage map of the touched functions; characterization tests for any gap**
- [ ] **Step 2: Refactor; gocognit and dupl both clean**

Run: `go run github.com/uudashr/gocognit/cmd/gocognit@v1.3.0 -over 30 ./internal/api/` and `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run --default=none --enable=dupl --tests=false ./...`.
Expected: no function listed, and no dupl finding.

- [ ] **Step 3: Check the floors of the three packages**

Run `go test -race ./internal/api/ ./internal/service/ ./internal/storage/`, then `make mutation` for each of the three packages.
Expected: PASS and exit 0 for each.

- [ ] **Step 4: Run `make lint test`, then commit**

The message is `go/quality: split checkRequestForAddRepair, remove duplicated blocks`.

---

### Task 10: golangci-lint gate, lint triage, complexity summary

**Files:**
- Create: `go/.golangci.yml`
- Modify: `go/Makefile` (variables, `lint`, `complexity` target, `.PHONY`)
- Modify: production files named in the Baseline's triage table
- Modify: `.github/workflows/go.yml` (one summary step in the `go` job)
- Test: alongside any defect fix

**Interfaces:**
- Produces:
  - `make lint`, now including golangci-lint and the no-exemption grep;
  - `make complexity`, which prints the top 20 gocognit functions of production code as a Markdown table;
  - the `GOLANGCI_LINT_VERSION` and `GOCOGNIT_VERSION` Makefile variables.

- [ ] **Step 1: Write `go/.golangci.yml`**

```yaml
version: "2"
run:
  build-tags: [e2e]
linters:
  default: standard
  disable: [staticcheck]   # make lint runs staticcheck itself, which honours //lint:ignore
  enable: [bodyclose, contextcheck, dupl, durationcheck, errorlint, gocognit, gosec, nilerr,
           noctx, nolintlint, rowserrcheck, sqlclosecheck, unconvert, wastedassign]
  settings:
    gocognit: {min-complexity: 30}
    dupl: {threshold: 100}
    errcheck:
      exclude-functions: [fmt.Fprint, fmt.Fprintf, fmt.Fprintln, (*database/sql.Rows).Close]
    gosec:
      excludes: [G706]   # slog structured attributes, not format strings
    nolintlint: {require-explanation: true, require-specific: true}
  exclusions:
    paths: [internal/management/mgmtapi/gen]
    rules:
      - path: _test\.go
        linters: [bodyclose, contextcheck, dupl, gocognit, gosec, noctx]
issues:
  max-issues-per-linter: 0
  max-same-issues: 0
```

- [ ] **Step 2: Extend `make lint`**

Add `GOLANGCI_LINT_VERSION ?= v2.16.0` and `GOCOGNIT_VERSION ?= v1.3.0`. Append two lines to `lint`:
1. `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...`;
2. a grep that fails on any `nolint` naming gocognit or dupl: `! grep -rnE 'nolint:[a-z,]*(gocognit|dupl)' --include='*.go' . || (echo 'complexity and duplication take no exemptions'; exit 1)`.

- [ ] **Step 3: Run lint**

Run: `cd go && make lint`
Expected: FAIL with only the Baseline triage findings. There should be no gocognit or dupl finding after Tasks 7-9; if there is one, go back to the owning task.

- [ ] **Step 4: Triage per the Baseline rulings**

Each defect fix gets a failing test first.

- [ ] **Step 5: Run `make lint test build`**

Expected: PASS.

- [ ] **Step 6: Prove the gates (Review Focus 2), then revert with `git checkout`**

1. Add a function over gocognit 30 to `internal/core/uuid.go`. Run `make lint` and expect a gocognit failure.
2. Add `//nolint:gocognit // test` above a function. Run `make lint` and expect the grep to fail.
3. Add a bare `//nolint` above a function. Run `make lint` and expect a nolintlint failure.

- [ ] **Step 7: Add `make complexity` and the CI summary step**

`complexity` runs `go run github.com/uudashr/gocognit/cmd/gocognit@$(GOCOGNIT_VERSION) -top 20 -ignore '_test|mgmtapi/gen' .`. A small awk turns its output into a Markdown table with the header `| Cognitive complexity | Function | Location |`.

In `.github/workflows/go.yml`, add a step after "Lint, test and build" named "Complexity hotspots", with `if: always()`. It runs `{ echo '### Cognitive complexity, top 20 (gate: 30)'; make complexity; } >> "$GITHUB_STEP_SUMMARY"`.

- [ ] **Step 8: Commit**

The message is `go/quality: golangci-lint gate, no complexity or duplication exemptions`, listing the defects fixed.

---

### Task 11: Fuzz targets for the input parsers and `make fuzz`

**Files:**
- Create: `go/internal/config/fuzz_test.go`, `go/internal/api/fuzz_test.go`, `go/internal/management/fuzz_test.go`, `go/internal/management/httpproxy/fuzz_test.go`
- Create: `go/internal/tools/quality/fuzz.sh` (executable, licence header)
- Modify: `go/Makefile` (`fuzz` target, `FUZZTIME ?= 1m`, `.PHONY`)

**Interfaces:**
- Consumes the existing functions, unchanged: `config.ParseISODuration(string) (time.Duration, error)`, `config.ParseFlowList(string) ([]string, error)`, `config.ParseFlowMap(string) ([]FlowEntry, error)`, `api.parseScheduleTriggerTime(string, *time.Location) (time.Time, error)`, `management.parseVersion(string) (version, error)` and `(*httpproxy.MetricsProxy).parsePrometheusMetrics(metricPrefix, metrics string, keyspaceName *string) ([]management.GenericMetric, error)`. The fuzz files use the internal test package so the unexported ones are reachable.
- Produces: `make fuzz [FUZZTIME=…]`, which runs every `func Fuzz*` in the module for `FUZZTIME` each and exits non-zero on the first failure. `fuzz.sh` takes no arguments, runs from `go/`, and prints `fuzz <pkg> <Target>` before each run.

Each target seeds its corpus from the inputs the package's existing tests already use. Its property is: no panic, and the same input gives the same result twice (compare value and error text). Model the files on `internal/core/fuzz_test.go`. The targets are `FuzzParseISODuration`, `FuzzParseFlowList`, `FuzzParseFlowMap`, `FuzzParseScheduleTriggerTime` (with `time.UTC`), `FuzzParseVersion` and `FuzzParsePrometheusMetrics`.

For `FuzzParsePrometheusMetrics`: fuzz the body with the prefix fixed to `threadPoolMetricsPrefix`, and build the proxy with `NewMetricsProxy` as `metrics_test.go` does. Seed it with the small `testdata/metrics_*.txt` files, never the 6.8 MB `prom-metrics.txt`.

- [ ] **Step 1: Write the six targets**
- [ ] **Step 2: Run the seed corpora**

Run: `cd go && go test -run '^Fuzz' ./internal/config/ ./internal/api/ ./internal/management/ ./internal/management/httpproxy/`
Expected: PASS.

- [ ] **Step 3: Write `fuzz.sh`**

It finds `^func (Fuzz\w+)` in `*_test.go` files, excluding `mgmtapi/gen`, and runs for each target `go test -run '^$' -fuzz "^${target}\$" -fuzztime "${FUZZTIME:-1m}" "./${dir}"`, with `set -euo pipefail`. Add the make target `fuzz: ; FUZZTIME=$(FUZZTIME) internal/tools/quality/fuzz.sh`.

- [ ] **Step 4: Run it briefly (Review Focus 4)**

Run: `cd go && make fuzz FUZZTIME=5s`
Expected: 8 `fuzz …` lines and exit 0. A crash is a real parser defect: fix the parser, keep the reproducer under `testdata/fuzz/` as a regression seed, and rerun.

- [ ] **Step 5: Run `make lint test`, then commit**

The message is `go/quality: fuzz targets for the input parsers and make fuzz`.

---

### Task 12: `go-quality.yml` workflow, race repetition, docs

**Files:**
- Create: `.github/workflows/go-quality.yml`
- Modify: `go/Makefile` (`race-repeat` target: `go test -race -count=$(RACE_COUNT) -shuffle=on -timeout 80m ./...`, `RACE_COUNT ?= 5`, `.PHONY`)
- Modify: `go/README.md`:
  - "Build, test, lint, run": add `make fuzz`, `make race-repeat`, `make mutation PKG=…` and `make complexity`;
  - "## CI": the gates and their floors, with a link to `docs/quality-baseline.md`.

**Interfaces:**
- Consumes: `make fuzz` (Task 11), `make mutation`, `make mutation-header` (Task 1), `make race-repeat`.

The workflow:
- **Name and triggers:** `name: Go quality`. Runs on:
  - `schedule: - cron: '0 3 * * *'`;
  - `workflow_dispatch`;
  - `push` to branch `go`, on paths `go/**` and `.github/workflows/go-quality.yml`;
  - `pull_request`, on the same paths.

  Copy the comment from `go-e2e.yml` explaining that the schedule only fires from the default branch.
- **Concurrency:** `concurrency: {group: go-quality-${{ github.ref }}, cancel-in-progress: true}`. `permissions: contents: read`.
- **`fuzz` job** (timeout 30 min): runs `make fuzz FUZZTIME=2m`. On `failure()` it uploads the artifact `fuzz-reproducers` with path `go/**/testdata/fuzz/**` (Review Focus 3), using `actions/upload-artifact@v4`.
- **`race` job** (timeout 90 min): runs `make race-repeat`.
- **`mutation` job:**
  - `strategy: fail-fast: false`, with a matrix over the six packages of the Global Constraints;
  - `timeout-minutes: 240`;
  - checks out with `fetch-depth: 0`, so `--diff` has the base;
  - runs `{ make -s mutation-header; make -s mutation PKG=${{ matrix.pkg }} DIFF=$DIFF; } >> "$GITHUB_STEP_SUMMARY"`, where `DIFF` is `origin/${{ github.base_ref }}` on `pull_request` and empty otherwise;
  - uploads `go/mutation-*.json` as artifact `mutation-<pkg with / as ->` with `if: always()`.

  If Task 1 measured a package over 200 minutes, it becomes two matrix entries sharing one `PKG`. Split its files between them with a new optional `EXCLUDE=<regexp>` passed to `--exclude-files`, using one regexp and its complement. Each shard still gates at the floors.

- [ ] **Step 1: Add `race-repeat` and run it once**

Run: `cd go && make race-repeat RACE_COUNT=1`
Expected: PASS.

- [ ] **Step 2: Write the workflow**
- [ ] **Step 3: Validate the workflows statically**

Run: `go run github.com/rhysd/actionlint/cmd/actionlint@latest .github/workflows/go-quality.yml .github/workflows/go.yml` (a one-off check, not pinned or added to CI).
Expected: no output, exit 0.

- [ ] **Step 4: Rehearse the PR path locally (Review Focus 5)**

1. Change one comment in `internal/core/uuid.go` and commit it on a throwaway branch.
2. Run `make mutation PKG=internal/core DIFF=go` and expect exit 0 with the row for the diff.
3. Run `make mutation PKG=internal/storage DIFF=go` and expect exit 0 with "no changed files".
4. Delete the throwaway branch.

- [ ] **Step 5: Update `go/README.md` as listed above**

Note three things:
- the schedule fires only once the workflow is on the default branch;
- `make lint` fetches golangci-lint the first time;
- the floors are 90/90 and take no exemptions.

- [ ] **Step 6: Final check and commit**

Run: `cd go && make lint test build`
Expected: PASS.

Commit with the message `go/quality: blocking fuzz, race repetition and mutation workflow`.

---

## After the plan

Hand back to the maintainer with:
1. `go/docs/quality-baseline.md`, showing before and after mutation scores per package;
2. the five rewritten functions and the two removed duplications;
3. the lint defects fixed and any crash fuzzing found;
4. a reminder that nothing is pushed, and that `make e2e` (the full suite) is worth one run before pushing, since Tasks 7-9 touch the repair engine.

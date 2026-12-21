# Code Quality Checks in CI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run four automated code-quality checks on the Go Reaper in CI: broad static analysis with complexity and duplication limits, fuzzing of the input parsers, repeated race-detector runs, and mutation testing.

**Architecture:**
- **Every push and PR** (existing `go.yml`): golangci-lint runs inside `make lint`, so it blocks merges like vet and staticcheck do today. A complexity hotspot table is added to the job summary.
- **Long checks** (new `go-quality.yml`): fuzzing (blocking), repeated race runs (blocking) and mutation testing (report only). They run nightly, by hand, and on pushes to `go`.
- **Tooling:** every tool is pinned and run with `go run` or `go install @version`, as the Makefile already does for staticcheck and govulncheck, so `go.mod` gains nothing.

**Tech Stack:** Go 1.26 (`go/go.mod`), GNU make, GitHub Actions, golangci-lint v2.16.0, gocognit v1.3.0, gremlins v0.10.0, Go native fuzzing.

**Spec:** There is no separate spec document. The requirements are "layer 1" as agreed with the maintainer on 2026-12-21, restated under Global Constraints. The baseline numbers below were measured on `go` at `d341c04b`.

## Global Constraints

- **Working directory:** the repository is `/Users/alexanderdejanovski/projects/thelastpickle/cassandra-reaper`, branch `go`, and all Go code is under `go/`. Do not push: the maintainer pushes.
- **Tool versions, used verbatim:**
  - `golangci-lint` `github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0`
  - `gocognit` `github.com/uudashr/gocognit/cmd/gocognit@v1.3.0`
  - `gremlins` `github.com/go-gremlins/gremlins/cmd/gremlins@v0.10.0`
- **Pinning:** each version is a `?=` Makefile variable next to `STATICCHECK_VERSION`, with a one-line comment. No tool enters `go.mod`.
- **Generated code:** `internal/management/mgmtapi/gen` is excluded from every check: lint, complexity report and mutation.
- **`make lint` keeps its current steps:** `go vet`, the gofmt check, and standalone staticcheck for both `./...` and `-tags e2e ./e2e/...`. golangci-lint is added; its own staticcheck stays disabled, because golangci-lint ignores the 28 existing `//lint:ignore ST1005` directives and standalone staticcheck honours them.
- **Lint thresholds:** gocognit `min-complexity: 30`; dupl `threshold: 100`. Test files are exempt from both.
- **Suppressions:** every one is `//nolint:<linter> // <reason>`, naming exactly one linter (or a comma list) and giving a reason. nolintlint enforces this. A suppression for an existing function over a threshold uses the reason `pre-existing, see go/docs/plans/2026-12-21-quality-ci.md`.
- **Behaviour:** no runtime behaviour change except fixes of real defects the lint finds. Each such fix comes with a test that fails before it, and Java-parity behaviour (comments starting `// Java`) is not a defect.
- **Workflow conventions:** match `go.yml` (licence header, `actions/checkout@v4`, `actions/setup-go@v5` with `go-version-file: go/go.mod` and `cache-dependency-path: go/go.mod`, `working-directory: go`, `permissions: contents: read`).
- **Commits:** one commit per task. Messages start `go/quality:` and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Validation:** `make lint test build` passes after every task.

## Baseline (measured 2026-12-21 with the config of Task 1)

**gocognit above 30, production code.** All five get the pre-existing suppression:

| Function | Cognitive complexity |
|---|---|
| `(*RepairRunner).startNextSegment`, `internal/service/repair_runner.go` | 59 |
| `(*SchedulingManager).ManageSchedule`, `internal/service/scheduling_manager.go` | 46 |
| `checkRequestForAddRepair`, `internal/api/repair_run.go` | 44 |
| `(*SegmentGenerator).GenerateSegments`, `internal/service/segment_generator.go` | 42 |
| `(*SegmentRunner).handleJmxNotificationForCassandra22`, `internal/service/segment_runner.go` | 32 |

**dupl.** Production code has two groups, both suppressed as pre-existing:
- `internal/service/repair_schedule_service.go` 84-111 and 117-145;
- `internal/storage/{repair_run_dao.go:361,repair_schedule_dao.go:276,repair_segment_dao.go:381}`.

**Other production findings, already triaged:**

| Finding | Ruling |
|---|---|
| nilerr `internal/api/repair_run.go:133` | Intentional Java parity (comment above it): suppress. |
| errorlint `internal/api/middleware.go:72` (`v == http.ErrAbortHandler`) | `v` is a recover() value, not an error chain: suppress. |
| errorlint `internal/api/view/nodes_status.go:205` (`numErr.Err == strconv.ErrRange`) | Comparing a sentinel inside `*NumError`: suppress. |
| bodyclose, 12 in `internal/management/httpproxy/{proxy,repair}.go` | Each is a generated client's `Execute()` second return. The generated client reads and closes the body itself, which you can confirm in `mgmtapi/gen`. Suppress, or add the client package to bodyclose's exclusions if v2.16.0 supports it. Fix any that is a real unclosed body. |
| contextcheck, 12 | Triage each: pass the caller's ctx where one is in scope and the callee takes one; suppress where Java parity or a detached lifetime is intended (shutdown, background gauges). |
| gosec G115 (18), G304 (4), G404 (3), G705 (1), G101 (1) | Triage each. G115 conversions with a bounded range, G304 paths from operator config, and G404 math/rand for non-secret IDs: suppress with the bound or reason. Fix a real overflow or a secret-bearing use of math/rand. |
| noctx (3: `net.Listen` ×2, `sql.DB.Ping`) | Use the ctx variant where a ctx is in scope; otherwise suppress. |
| errcheck on `rows.Close` (9), `resp.Body.Close` (2), `f.Close` (2) | `rows.Close` is covered by rowserrcheck/`rows.Err()`: add `(*database/sql.Rows).Close` to errcheck's exclusions. `f.Close` on a written file is a real defect: return its error. A read-only close is suppressed. |

The broad run also produced findings that this plan does not enable. They are deliberately excluded as noise for this codebase, not forgotten:
- gosec G706 (log injection via structured slog attributes);
- revive;
- nilnil, prealloc, forcetypeassert and unparam;
- errcheck on `fmt.Fprint*`.

**Mutation, `internal/core`:** 1 min 52 s with 4 workers. Efficacy 93.92% (170 killed, 11 lived); mutator coverage 95.77%.

## Review Focus

1. **A fuzz failure in CI must leave a reproducer the maintainer can download and replay.** Go writes it to `<pkg>/testdata/fuzz/<Target>/`, so the workflow must upload those directories as an artifact on failure. *(Task 4)*
2. **`go test -fuzz` refuses a pattern that matches more than one target in a package** ("will not fuzz, -fuzz matches more than one fuzz test"). The fuzz script must anchor each target (`^Name$`), and running it over `internal/core`, which has two targets, proves it. *(Task 2)*
3. **A new function over gocognit 30 must actually fail `make lint`,** not just be reported, or the gate is decorative. Prove it once with a throwaway function, then revert. *(Task 1)*
4. **A suppression with no reason, or one naming no linter, must fail lint** (nolintlint `require-explanation` and `require-specific`). Prove it once, then revert. *(Task 1)*
5. **Mutation testing must not turn the nightly workflow red just because a package's test efficacy is low.** It is report-only. A gremlins crash or a build failure still fails the job, so the report can't silently vanish. *(Tasks 3, 4)*

---

### Task 1: golangci-lint gate, lint triage, complexity summary

**Files:**
- Create: `go/.golangci.yml`
- Modify: `go/Makefile` (variables, `lint`, new `complexity` target, `.PHONY`)
- Modify: production files named in the Baseline, as their triage requires
- Modify: `.github/workflows/go.yml` (one summary step in the `go` job)
- Test: alongside any defect fix, in that package's existing `_test.go`

**Interfaces:**
- Produces: `make lint` (now includes golangci-lint); `make complexity` prints the top 20 gocognit functions of production code as a Markdown table to stdout; `GOLANGCI_LINT_VERSION`, `GOCOGNIT_VERSION` Makefile variables.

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

- [ ] **Step 2: Add the variables and wire the linter into `make lint`**

Add `GOLANGCI_LINT_VERSION ?= v2.16.0` and `GOCOGNIT_VERSION ?= v1.3.0` to `go/Makefile`. Append `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...` as the last line of `lint`; with `build-tags: [e2e]` it covers `e2e/` too.

- [ ] **Step 3: Run it and record the findings**

Run: `cd go && make lint`
Expected: FAIL. The findings should roughly match the Baseline: 5 gocognit, 5 dupl, and the triaged table. A count far off means the config differs from Step 1, so stop and compare.

- [ ] **Step 4: Triage every finding per the Baseline rulings**

For each one, either suppress it with the reason the Baseline gives or fix it. For each fix that changes behaviour, write the failing test first, see it fail, fix it, and see it pass. Keep a list of fixes for the commit message.

- [ ] **Step 5: Run lint and tests**

Run: `cd go && make lint test build`
Expected: PASS, with owned coverage still at or above 80%.

- [ ] **Step 6: Prove the gates bite (Review Focus 3, 4), then revert**

Do both of these, then `git checkout` the file:
1. Add a function with five nested `if`/`for` levels and boolean chains (cognitive complexity over 30) to `internal/core/uuid.go`. Run `make lint` and expect a gocognit failure.
2. Add `//nolint` with no linter and no reason to any line. Run `make lint` and expect a nolintlint failure.

- [ ] **Step 7: Add the `complexity` target**

`complexity` runs `go run github.com/uudashr/gocognit/cmd/gocognit@$(GOCOGNIT_VERSION) -top 20 -ignore '_test|mgmtapi/gen' .`. A small awk turns its `<complexity> <pkg> <func> <file:line:col>` lines into a Markdown table with the header `| Cognitive complexity | Function | Location |`. Run `make complexity` and expect 20 rows with `startNextSegment` (59) first.

- [ ] **Step 8: Publish the table in CI**

Add a step to the `go` job in `.github/workflows/go.yml`, after "Lint, test and build", named "Complexity hotspots", with `if: always()`. It runs `{ echo '### Cognitive complexity, top 20 (gate: 30)'; make complexity; } >> "$GITHUB_STEP_SUMMARY"`.

- [ ] **Step 9: Commit**

```bash
git add go/.golangci.yml go/Makefile .github/workflows/go.yml go/   # the triaged files
git commit   # "go/quality: golangci-lint gate with complexity and duplication limits", listing the fixes
```

---

### Task 2: Fuzz targets for the input parsers and `make fuzz`

**Files:**
- Create: `go/internal/config/fuzz_test.go`, `go/internal/api/fuzz_test.go`, `go/internal/management/fuzz_test.go`, `go/internal/management/httpproxy/fuzz_test.go`
- Create: `go/internal/tools/quality/fuzz.sh` (executable, licence header as in `internal/tools/imagecheck/smoke.sh`)
- Modify: `go/Makefile` (`fuzz` target, `FUZZTIME ?= 1m`, `.PHONY`)

**Interfaces:**
- Consumes the existing functions, unchanged: `config.ParseISODuration(string) (time.Duration, error)`, `config.ParseFlowList(string) ([]string, error)`, `config.ParseFlowMap(string) ([]FlowEntry, error)`, `api.parseScheduleTriggerTime(string, *time.Location) (time.Time, error)`, `management.parseVersion(string) (version, error)` and `(*httpproxy.MetricsProxy).parsePrometheusMetrics(metricPrefix, metrics string, keyspaceName *string) ([]management.GenericMetric, error)`. The fuzz files use the internal test package (`package config`, etc.) so the unexported ones are reachable.
- Produces: `make fuzz [FUZZTIME=…]`, which runs every `func Fuzz*` in the module for `FUZZTIME` each and exits non-zero on the first failure. `fuzz.sh` takes no arguments, runs from `go/`, and prints `fuzz <pkg> <Target>` before each run.

Each target seeds its corpus from the inputs the package's existing tests already use (take them from those tests, not new invented ones). Its property is: no panic, and the same input gives the same result twice (call it twice, compare value and error text). Model the files on `internal/core/fuzz_test.go`. The targets:

| Target | Calls | Extra property |
|---|---|---|
| `FuzzParseISODuration` | `ParseISODuration(s)` | none |
| `FuzzParseFlowList` | `ParseFlowList(s)` | none |
| `FuzzParseFlowMap` | `ParseFlowMap(s)` | none |
| `FuzzParseScheduleTriggerTime` | `parseScheduleTriggerTime(s, time.UTC)` | none |
| `FuzzParseVersion` | `parseVersion(s)` | none |
| `FuzzParsePrometheusMetrics` | `parsePrometheusMetrics(prefix, body, nil)` | none |

For `FuzzParsePrometheusMetrics`: fuzz `body` with the prefix fixed to `threadPoolMetricsPrefix`, and build the proxy with `NewMetricsProxy` the way `metrics_test.go` does. Seed it with the small files in `testdata/` (`metrics_pending_tasks.txt` etc.), never the 6.8 MB `prom-metrics.txt`.

- [ ] **Step 1: Write the six targets**
- [ ] **Step 2: Run each target's seed corpus**

Run: `cd go && go test -run '^Fuzz' ./internal/config/ ./internal/api/ ./internal/management/ ./internal/management/httpproxy/`
Expected: PASS.

- [ ] **Step 3: Write `fuzz.sh`**

It finds `^func (Fuzz\w+)` in `*_test.go` files under the current directory, excluding `mgmtapi/gen`, and maps each file to its package as `./<dir>`. For each target it runs `go test -run '^$' -fuzz "^${target}\$" -fuzztime "${FUZZTIME:-1m}" "./${dir}"`. It uses `set -euo pipefail`, so the first failure stops it.

- [ ] **Step 4: Add `fuzz: ; FUZZTIME=$(FUZZTIME) internal/tools/quality/fuzz.sh`**
- [ ] **Step 5: Run it briefly (Review Focus 2)**

Run: `cd go && make fuzz FUZZTIME=5s`
Expected: 8 `fuzz …` lines, including both `internal/core` targets, and exit 0. If a target finds a crash, it is a real parser defect. Fix it in the parser (the reproducer under `testdata/fuzz/` stays committed as a regression seed), then rerun.

- [ ] **Step 6: `make lint test` passes; commit**

The message is `go/quality: fuzz targets for the input parsers and make fuzz`.

---

### Task 3: Mutation testing script

**Files:**
- Create: `go/internal/tools/quality/mutation.sh` (executable, licence header)
- Modify: `go/Makefile` (`GREMLINS_VERSION ?= v0.10.0`, `mutation` target, `.PHONY`)

**Interfaces:**
- Produces: `make mutation PKG=internal/core` runs `mutation.sh internal/core`. The script:
  - installs gremlins with `go install github.com/go-gremlins/gremlins/cmd/gremlins@$GREMLINS_VERSION` if `$(go env GOPATH)/bin/gremlins` is missing or reports a different version;
  - runs `gremlins unleash --workers "$(nproc 2>/dev/null || sysctl -n hw.ncpu)" --timeout-coefficient 3 --output "$OUT" .` inside `go/<PKG>`, where `OUT` defaults to `mutation-<pkg with / as ->.json` in the `go/` directory;
  - prints one Markdown table row to stdout: `| <PKG> | <efficacy %> | <mutator coverage %> | <killed> | <lived> | <not covered> | <timed out> |`, read from the JSON (use `jq`, which ubuntu-latest has);
  - exits with gremlins' code: it passes no threshold flags, so a low score still exits 0 (Review Focus 5), but a crash or build error is non-zero.
- Produces: `MUTATION_HEADER`, the matching header and separator rows, echoed by `make mutation-header`. CI prints it once.

- [ ] **Step 1: Write `mutation.sh` and the two make targets**
- [ ] **Step 2: Run on the baseline package**

Run: `cd go && make mutation PKG=internal/core`
Expected: exit 0, and a row with efficacy about 93.9 and coverage about 95.8, within a point of the Baseline (gremlins' results vary slightly with timing).

- [ ] **Step 3: Prove a crash fails**

Run: `cd go && make mutation PKG=internal/nonexistent`
Expected: non-zero exit.

- [ ] **Step 4: Ignore the JSON output**

Add `mutation-*.json` to `go/.gitignore`. Run `make lint` and expect a pass. Commit with the message `go/quality: mutation testing script (gremlins, report-only)`.

---

### Task 4: `go-quality.yml` workflow, race repetition, docs

**Files:**
- Create: `.github/workflows/go-quality.yml`
- Modify: `go/Makefile` (`race-repeat` target: `go test -race -count=$(RACE_COUNT) -shuffle=on -timeout 80m ./...`, `RACE_COUNT ?= 5`, `.PHONY`)
- Modify: `go/README.md` ("Build, test, lint, run" block: add `make fuzz`, `make race-repeat`, `make mutation PKG=…`, `make complexity`. "## CI": one paragraph on `go-quality.yml` and one on what `make lint` now gates.)

**Interfaces:**
- Consumes: `make fuzz` (Task 2), `make mutation`, `make mutation-header` (Task 3), `make race-repeat`.

The workflow:
- **Name and triggers:** `name: Go quality`. Runs on `schedule: - cron: '0 3 * * *'`, `workflow_dispatch`, and `push` to branch `go` on paths `go/**` and `.github/workflows/go-quality.yml`. Copy the comment from `go-e2e.yml` explaining that the schedule only fires from the default branch.
- **Concurrency:** `concurrency: {group: go-quality-${{ github.ref }}, cancel-in-progress: true}`. `permissions: contents: read`.
- **`fuzz` job** (timeout 30 min): runs `make fuzz FUZZTIME=2m`. On `failure()` it uploads the artifact `fuzz-reproducers` with path `go/**/testdata/fuzz/**` (Review Focus 1), using `actions/upload-artifact@v4`.
- **`race` job** (timeout 90 min): runs `make race-repeat`.
- **`mutation` job:**
  - `strategy: fail-fast: false`, with a matrix over `pkg` = `internal/core`, `internal/config`, `internal/api`, `internal/service`, `internal/storage`, `internal/management/httpproxy`;
  - `timeout-minutes: 240`;
  - runs `{ make -s mutation-header; make -s mutation PKG=${{ matrix.pkg }}; } >> "$GITHUB_STEP_SUMMARY"`;
  - uploads `go/mutation-*.json` as artifact `mutation-<pkg with / as ->` with `if: always()`.

- [ ] **Step 1: Add `race-repeat`**

Run: `cd go && make race-repeat RACE_COUNT=1`
Expected: PASS, the same as `make test` without coverage.

- [ ] **Step 2: Write the workflow**
- [ ] **Step 3: Validate the workflow statically**

Run: `go run github.com/rhysd/actionlint/cmd/actionlint@latest .github/workflows/go-quality.yml .github/workflows/go.yml` (a one-off check, not pinned or added to CI).
Expected: no output, exit 0.

- [ ] **Step 4: Update `go/README.md` as listed above**

Document three things:
- mutation is report-only, and the next step is to set per-package efficacy floors after a week of nightly runs;
- the schedule fires only once the workflow is on the default branch;
- `make lint` now needs a network fetch of golangci-lint the first time.

- [ ] **Step 5: Final check and commit**

Run: `cd go && make lint test build`
Expected: PASS.

Commit with the message `go/quality: nightly fuzz, race repetition and mutation workflow`.

---

## After the plan

Hand back to the maintainer with:
1. the list of lint defects fixed (Task 1) and any crash fuzzing found (Task 2);
2. a reminder that nothing is pushed;
3. a reminder that the first `go-quality.yml` run, after the push, sets the mutation baseline for the five packages not measured here.

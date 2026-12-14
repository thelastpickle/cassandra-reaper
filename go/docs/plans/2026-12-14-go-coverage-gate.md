# Go Coverage Gate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `make test` and the `Go` CI job report coverage of the code we own and fail when it drops
below 80%. Generated code is reported on its own line and not gated. The weakest hand-written
spots get tests.

**Architecture:**
- A small Go command, `internal/tools/covergate`, reads the profile `go test` writes. It splits
  each block into *generated* or *owned* by its source file's `Code generated … DO NOT EDIT.` line,
  prints both percentages, writes an owned-only profile, and exits non-zero below the floor.
- The Makefile and `go.yml` call it. Then targeted tests raise the packages that pull the owned
  figure down.

**Tech Stack:** Go 1.26 standard library (`bufio`, `regexp`, `flag`, `os`). Nothing new.

**Spec (agreed with the user on 2026-12-14):**
- **Finding.** The drop from about 91% to 57–60% comes entirely from the generated Management
  API client RGO-13 committed (`internal/management/mgmtapi`: 2,004 statements at 19%, which is
  43% of all statements). Hand-written code is at about 91% (2,440 of 2,680).
- **Approach A (picked):** gate on owned code at **80%**, report generated code separately so
  nothing is hidden, and raise the weak owned packages. **Approach B (rejected):** test the
  generated client up to an 80% overall figure. That means about 1,000 statements of tests on
  generator boilerplate, which catch little and churn on every regeneration. The generated client
  is already checked by `make mgmtapi-check` and by the proxy tests on recorded payloads.

Measured on `go-rewrite` at `8b529254` (`go test -coverprofile`):

| Owned package | Coverage | Main gaps |
|---|---|---|
| `internal/management/mgmtapi/gen/trim` | 75.2% | `main` and `runFiles` (0%), error branches of `run` |
| `cmd/reaper` | 83.3% | `main` (0%) |
| `internal/management` | 85.2% | `compareTo` branches |
| `internal/storage` | 87.1% | SQL error branches in the DAOs, `Migrate`, `ClearDatabase`, `realClock.Now`, `initError` |
| `internal/management/tlsstore` | 89.6% | `loadJKS` and `ClientTLSConfig` error branches |
| `internal/core` | 96.4% | the `With*` builder methods on `RepairSegment`/`RepairRun` |

## Global Constraints

- **Branch.** `go-coverage-gate`, created from `go-rewrite`, with this plan committed first. Commit
  per task with messages in the style `go/build: ...` or `go/<package>: ...`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Fast-forward merge into `go-rewrite`
  and push to `fork` only once `make lint test build` passes; then the `Go` workflow must be green
  on the pushed commit (same gate as the ticket automation design).
- **Generated code is never edited** to raise coverage, and no generated file is excluded by name:
  only the standard marker decides.
- **No coverage theatre.** Each new test asserts a behavior (an error is returned and names its
  cause, a value round-trips). No test exists only to execute lines. `main` functions stay
  untested if testing them would need `os.Exit` tricks; move logic out of `main` instead.
- **Floor value.** 80% (`COVER_MIN ?= 80` in the Makefile).

## Decisions

1. **Generated-file rule.** A file is generated when it contains a line matching Go's convention,
   `^// Code generated .* DO NOT EDIT\.$`, anywhere in the file (the OpenAPI Generator puts it after
   a block comment, on line 9). Today that is every generator-written file in `mgmtapi/`, and not
   `mgmtapi/newclient.go` or the tests.
2. **Profile to file.** Profile lines are `<importpath>/<file>.go:<pos> <stmts> <count>`. Strip the
   module path (read from `go.mod`'s `module` line in the directory given by `-root`, default `.`)
   to get the file path relative to the module root. A block that appears more than once (several
   packages or `-coverpkg`) counts once, as covered if any count is > 0.
3. **covergate interface.**

   ```
   go run ./internal/tools/covergate -profile coverage.out -owned coverage.owned.out -min 80
   ```

   Output, exactly two lines:

   ```
   owned:     91.2% of statements (2440/2678), floor 80%
   generated: 19.4% of statements (389/2004), not gated
   ```

   If owned < min: a third line `FAIL: owned coverage 78.9% is below the 80% floor`, exit 1.
   Percentages are rounded down to one decimal so 79.99 never prints as 80.0 and still fails.
   Unreadable profile or source file → error naming it, exit 2.
   `-owned` writes the owned-only profile (same `mode:` line), so `go tool cover -func` and `-html`
   work on it.
4. **Makefile `test` target:**

   ```make
   COVER_MIN ?= 80
   test:
   	go test -race -coverprofile=coverage.out ./...
   	@go run ./internal/tools/covergate -profile coverage.out -owned coverage.owned.out -min $(COVER_MIN)
   ```

   Add `coverage.owned.out` to `go/.gitignore`.
5. **CI summary.** In `.github/workflows/go.yml`, the "Coverage summary" step writes the output of
   `go run ./internal/tools/covergate -profile coverage.out -min 0` to `$GITHUB_STEP_SUMMARY`
   instead of `go tool cover -func=coverage.out | tail -1`. `-min 0` keeps the summary step from
   failing; the gate itself already runs in `make test`.
6. **Per-package targets after Task 3** (not gated, stated so the work has an end): trim ≥ 90%,
   storage ≥ 90%, every other owned package where it is or higher. Owned total is expected around
   93%.

## Review Focus

1. **A block listed twice** (two packages' profiles) counts once. (Task 1.)
2. **The marker inside a string or after code** (`x := "// Code generated foo DO NOT EDIT."`) must not
   mark a file generated: the regex is anchored at line start, and the line must start with `//`.
   (Task 1.)
3. **79.95% owned** fails and prints 79.9%. (Task 1.)
4. **The real repository:** running covergate on a fresh profile of `go-rewrite` classifies every
   `mgmtapi` generated file as generated, `newclient.go` as owned, and reports owned ≥ 80%.
   (Task 2.)
5. **A storage error path** returns an error that wraps the SQL failure, not a panic or a nil
   result with nil error. (Task 3.)

## File Structure

```
go/internal/tools/covergate/
  main.go          create: flags, exit codes
  covergate.go     create: parse, classify, summarize, write owned profile
  covergate_test.go create
go/Makefile        modify: decision 4
go/.gitignore      modify: coverage.owned.out
.github/workflows/go.yml  modify: decision 5
go/internal/management/mgmtapi/gen/trim/main_test.go   modify (Task 3)
go/internal/storage/*_test.go                          modify (Task 3)
go/internal/core/*_test.go, go/internal/management/*_test.go, tlsstore tests   modify (Task 3)
```

---

### Task 1: covergate

**Interfaces:**
- Produces:

  ```go
  type Summary struct{ OwnedStmts, OwnedCovered, GenStmts, GenCovered int }
  func Analyze(profile io.Reader, root string, isGenerated func(relPath string) (bool, error)) (Summary, []string /*owned profile lines incl. mode*/, error)
  func IsGeneratedFile(path string) (bool, error) // decision 1
  func Percent(covered, total int) float64        // rounded down to 0.1; total 0 → 100
  ```

- [ ] **Step 1: Write the failing tests** (`covergate_test.go`, inputs inline, sources in `t.TempDir()`
  with a fake `go.mod`):
  - `TestIsGeneratedFile`: marker on line 1; on line 9 after a block comment; inside a string literal
    (Review Focus 2) → false; `// Code generated by hand` without `DO NOT EDIT.` → false.
  - `TestAnalyze_splitsOwnedAndGenerated`: a profile with blocks in one generated and one owned file
    → the right four counts, owned lines only in the output profile, `mode:` line kept.
  - `TestAnalyze_duplicateBlocks` (Review Focus 1).
  - `TestPercent`: 2440/2678 → 91.1; 7995/10000 → 79.9 (Review Focus 3); 0/0 → 100.
  - `TestAnalyze_errors`: missing `mode:` line, malformed line, file missing from the tree → error
    naming the line or path.
  - `TestRun_exitCodes`: a `run(args []string, stdout io.Writer) int` helper behind `main` returns
    0 above the floor, 1 below with the `FAIL:` line, 2 on an unreadable profile.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/tools/covergate/ -v`. Expected: build failure.
- [ ] **Step 3: Implement** `covergate.go` and `main.go` (`main` only calls `os.Exit(run(os.Args[1:], os.Stdout))`).
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/build: add covergate to split owned and generated coverage`.

### Task 2: Wire the gate into make and CI

- [ ] **Step 1:** Apply decisions 4 and 5 and the `.gitignore` line.
- [ ] **Step 2: Verify the floor works both ways.** `cd go && make test` prints both lines and exits 0
  (Review Focus 4: check the generated line's statement count is about 2,000 and that
  `go tool cover -func=coverage.owned.out | grep mgmtapi` lists only `newclient.go` and `gen/trim`).
  Then `make test COVER_MIN=99` exits non-zero with the `FAIL:` line.
- [ ] **Step 3: Commit.** `go/build: gate owned coverage at 80% in make test and CI`.

### Task 3: Raise the weak owned packages

Each sub-step: write the tests, run the package with `-race -cover`, commit with
`go/<package>: cover <what> (coverage)`.

- [ ] **trim** (`gen/trim`): move the flag parsing in `main` into `runMain(args []string, stderr io.Writer) int`
  and test it: missing flags → 2 with usage; unreadable `-in`, `-ops`, `-overrides` → 1 naming the
  file; a good run writes the expected output file. Cover `run`'s error branches: invalid JSON input,
  invalid overrides JSON, an override targeting a missing schema/property, a dangling `$ref`. Target ≥ 90%.
- [ ] **storage:** one table test, `TestDAOs_sqlErrorsAreReturned`, that closes the underlying
  `*sql.DB` (`db.SQL.Close()` from inside the package) and calls each DAO method that runs SQL,
  asserting a non-nil error that `errors.Is`/wraps `sql.ErrConnDone` (or at least is non-nil and
  the result is the zero value) and no panic (Review Focus 5). Add `Migrate` on a database whose
  `schema_version`/migrations table is corrupt → error; `ClearDatabase` on a closed DB → error;
  `initError` wraps and keeps Java's text; `realClock.Now` is within a second of `time.Now()`.
  Target ≥ 90%.
- [ ] **core:** tests for `RepairSegment.WithRunID`, `WithRepairUnitID`, `WithTokenRange`,
  `WithCoordinatorHost`, `WithID`, `WithHostID` and `RepairRun.WithCreationTime`: each returns a
  copy with only that field changed and leaves the receiver untouched; `MustParseUUID` panics on
  bad input.
- [ ] **management / tlsstore / config / httpproxy:** the `compareTo` branches not yet hit
  (pre-release vs release, differing lengths); `loadJKS` on a JKS whose key password differs and on
  a JKS holding a secret-key entry; `ClientTLSConfig` when the per-cluster truststore loads but
  the keystore is missing; `flowScalar`'s unterminated-quote and escape branches; `resolveHostAddress`
  with an unresolvable name (use `.invalid`, which never resolves).
- [ ] **Step: Check the result.** `cd go && make test`: owned ≥ 90% expected, each package at or
  above decision 6's target. Record the before/after table in the last commit message.

### Task 4: Final check

- [ ] **Step 1: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 2: Report.** Status, head commit, the before/after coverage table (owned, generated,
  per package), and any branch left uncovered on purpose with the reason. Then the orchestrator
  merges, pushes and watches CI as in Global Constraints.

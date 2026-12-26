# CFG-17 Java samples Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every YAML under master's `src/packaging/resource/` (5) and
`src/server/src/test/resources/` (13) goes through Go's file mode to an outcome written down in a
table test, next to Java's own `check` result; every difference from Java has a reason.

**Architecture:** byte copies under `go/internal/config/testdata/java-samples/`, Java's `check`
output captured beside each, and one table test in `internal/config` that runs each file through
two layers: the read (`DecodeSource` → `Substitute` → `yamldoc.Parse` → `FromYAML`), which shows
whether Go reads every key as Java does, then CFG-16's file-mode validation (`validateFile`), which shows whether
Go would start on it. No production code changes, unless a sample is a finding (see Global
Constraints).

**Tech Stack:** Go tests only. Java oracle: the master jar
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`, JDK 17), `java -jar <jar> check <file>`.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("Verification", "Java
samples"); ticket `go/docs/tickets/cfg/CFG-17-java-samples.md` (notes binding); ledger
`go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- **A Go outcome that disagrees with Java and has no reason under a ledger decision is a
  finding.** Report it; do not encode Go's behavior as expected. A small fix in `internal/config`
  for a finding is in scope (own commit, own test, named in the report); anything touching
  Docker-mode behavior, a decision, or a new classification is a stop: report `blocked`.
- Reasons allowed for "Java accepts, Go refuses" (cite them in the table): Cassandra storage
  (project 2, spec non-goal); JMX (`httpManagement.enabled` false, RGO-03); `EACH`/`SIDECAR`
  datacenter availability (several instances); a key refused or warned under a "Decisions" row
  of the ledger (name the row's ticket); `persistenceStoragePath` missing or `""` (Java's
  `InitializeStorage` refuses it at startup, which `check` does not run).
- `check` runs Jackson and Bean Validation only, not `ReaperApplication.checkConfiguration` or
  storage init: say so in the README, and compare Go's read layer with `check`; Go's validation
  layer has no Java `check` equivalent.
- Fixed environment for `${…}` (the packaged files): `REAPER_AUTH_USER=admin`,
  `REAPER_AUTH_PASSWORD=admin-pw`, `REAPER_READ_USER=reader`, `REAPER_READ_USER_PASSWORD=reader-pw`;
  `REAPER_AUTH_ENABLED`, `JWT_SECRET`, `JWT_TOKEN_EXPIRATION` unset (defaults apply). The same
  environment for Java's captures.
- No new dependency. `make lint test build` green; `GOTOOLCHAIN=go1.26.12 go fmt ./...`;
  `git status --ignored` before each commit (the samples are `.yaml`; captures `.out`).
- Commit prefix `go/config:` / `go/docs:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Branch `cfg-17-java-samples`; do
  not merge or push.
- Reuse `internal/config` test helpers (`grep -h '^func \|^type \|^var ' internal/config/*_test.go`).

## Review Focus

1. A sample whose read fails in Go at a path where Java's `check` passes: a finding unless a
   ledger reason covers it. The test fails loudly with both outcomes.
2. Warnings: each file's expected warnings are listed (path + message prefix) so a new silent
   ignore or a lost warning shows; an unexpected warning fails the test.
3. Values must not leak: a test asserts none of the fixed environment's passwords appears in any
   outcome text (error or warning).
4. Files that reference paths (`/tmp/log/reaper.log`, keystores): the read layer must not touch
   the filesystem; only the validation/startup layer may. Assert the read layer leaves no file.
5. A new YAML appearing on master later: `TestJavaSamples_everyFileCovered` fails when
   `testdata/java-samples/` holds a file the table lacks, or the reverse.

---

### Task 1: Copies and Java's `check` captures

**Files:**
- Create: `go/internal/config/testdata/java-samples/{packaging,test}/*.yaml` (byte copies),
  `.../<name>.check` (Java's stdout+stderr with the scratch path replaced by `<dir>`, and the exit
  code on the last line), `capture.sh`, `README.md` (source paths, master `86623305`, JDK 17,
  the environment, what `check` does and does not run).

- [ ] **Step 1:** copy the 18 files (`cmp` each against master), write `capture.sh`, run it.
- [ ] **Step 2:** add the rows to the ledger's "Java sources synced" table (in the Task 3 docs
  commit).
- [ ] **Step 3: Commit** `go/config: Java samples and their check captures (CFG-17)`.

### Task 2: The table test

**Files:**
- Create: `go/internal/config/java_samples_test.go`

**Interfaces:**
- Consumes (merged by CFG-16, `internal/config/file_entry.go`, `validate.go`):
  `FromFile(path, env)` (the whole chain; errors are `*FileError`, values from `${…}` shown as
  `${NAME}`) for the end-to-end outcome; for the two layers, `Substitute(DecodeSource(b), env)` →
  `yamldoc.Parse` → `FromYAML` (read layer) and `validateFile(cfg)` (validation layer). Read the
  ticket's "Note from CFG-16" first: substitution runs in comments, so the fixed environment
  must define every `${…}` without a default, comments included (add `REAPER_READ_USER*` etc.
  as the files need; check with Java's `check` on the same environment).

- [ ] **Step 1: Write the table**, one row per file:
  `file`, `javaCheck` (`ok` or the captured error lines, parsed from `.check`),
  `read` (`ok` + key `Config` fields, or `*StartupError`/`PathError` path + message substring),
  `warnings` (path + message prefix each), `validate` (nil or path of the refusal),
  `reason` (required whenever `javaCheck` is `ok` and `read` or `validate` refuses; one of the
  Global Constraints' reasons). Key fields on `read: ok`: `StorageType`,
  `PersistenceStoragePath`, the application and admin connectors (type, port, bindHost),
  `AccessControl` enabled and users (names and roles, never passwords), logging appenders (type,
  threshold, `currentLogFilename`), `DatacenterAvailability`, `HTTPManagement.Enabled`.
- [ ] **Step 2: Write** `TestJavaSamples` (runs the table: asserts `javaCheck` against the
  `.check` file, then the two layers), `TestJavaSamples_everyFileCovered`,
  `TestJavaSamples_noSecretInOutcomes` and the read-layer no-file assertion (Review Focus 3–5).
- [ ] **Step 3: Run** `go test ./internal/config -run JavaSamples -v`. Each failure is either a
  table typo (fix the table only if Java's capture agrees) or a finding (Global Constraints).
- [ ] **Step 4: Commit** `go/config: every Java sample maps to an expected outcome (CFG-17)`.

### Task 3: Docs and notes

**Files:**
- Modify: `go/docs/configuration.md` (a short "Java's sample files" section: the table's
  summary, one line per file: starts / refused at `<path>` because `<reason>`),
  `go/docs/tickets/cfg/LEDGER.md` ("Java sources synced" rows only),
  `go/docs/tickets/cfg/CFG-18-e2e-docs.md` ("Note from CFG-17" if anything bears on it).

- [ ] **Step 1:** write them; `cd go && make lint test build` green.
- [ ] **Step 2: Commit** `go/docs: CFG-17 Java samples summary`.

### Final check

- [ ] `make lint test build` green, fmt clean, `git status --ignored` clean.
- [ ] Report: status, head commit, findings (Go vs Java with no reason) and what you did with
  each, judgment calls, notes for CFG-18.

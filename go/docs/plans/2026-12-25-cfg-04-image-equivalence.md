# CFG-04 Image equivalence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** prove, in CI on every pull request, that `config.RenderImageConfig` writes the same
`cassandra-reaper.yml` as the Java image's own scripts for a matrix that covers CFG-03's cases,
the k8ssandra-operator's environments, and every variable the scripts and template read set to a
non-default value at least once; and that both files load to equal trees after `Substitute` and
`yamldoc.Parse`.

**Architecture:** reuse CFG-03's pieces: the byte-identical master scripts in
`internal/config/testdata/java-image/`, `render.sh`, and the capture tool's container logic. A
test behind the build tag `imageequiv` (`internal/config/image_equivalence_test.go`) runs every
case live in the pinned `bash:5` image, renders it with `RenderImageConfig`, and compares bytes,
then trees. The same cases stay committed as `.json`/`.out` pairs, so the untagged
`TestRenderImageConfig_golden` keeps checking them offline; the tagged test also fails when a
committed `.out` differs from the live run (a stale capture). `make image-equivalence` runs the
tagged test; a new job in `.github/workflows/go.yml` runs the target on pull requests.

**Tech Stack:** Go stdlib, Docker (`bash:5` pinned by digest). Java oracle for one YAML shape:
the master jar `/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`) with CFG-01's `Capture.java`
(`go/internal/config/yamldoc/testdata/jackson/`).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Verification, "Image
equivalence"), ticket `go/docs/tickets/cfg/CFG-04-image-equivalence.md` (its notes from CFG-02,
CFG-03 and the user's 2026-12-25 decision are binding), ledger `go/docs/tickets/cfg/LEDGER.md`,
`go/docs/operator-dropin.md`.

## Global Constraints

- **A difference is a CFG-03 bug: fix `image_render.go`, never an expected file.** A difference
  that would change Docker-mode behaviour beyond the ledger's decisions is a stop: report
  `blocked`.
- `RenderImageConfig` stays a faithful port: JMX address translator cases must equal Java's
  output (user decision 2026-12-25); compare them as text and as trees, not as loaded configs.
- The scripts and template in `testdata/java-image/` stay byte-identical to master `86623305`.
  Check them against `/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/src/main/docker/`
  (`cmp`) in Task 1 and say so in the commit.
- No new Go module. `make lint test build` green in `go/` (the untagged build must not need
  Docker), formatted with `GOTOOLCHAIN=go1.26.12 go fmt ./...`; `git status --ignored` before
  each commit. `make lint` must also vet the `imageequiv` tag (add it next to the `e2e` lines).
- Commit prefix `go/config:` (or `go/ci:`, `go/docs:`); each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-04-image-equivalence`. Do not merge or push.
- Reuse the `internal/config` test helpers (`readJavaTemplate`, `readImageCases`, `mapEnv`,
  `lineDiff`, `nodeAt`, `unparsedImageCases`, ...: `grep -h '^func \|^var \|^type ' go/internal/config/*_test.go`
  first); never redeclare one.

## Review Focus

1. **The matrix really covers every variable.** A test without Docker extracts every variable
   name the template (`${NAME...}`) and the four scripts (`$NAME`, `${NAME...}`) read, minus the
   shell's own (`HOME`, `PATH`, ...), and fails if one is never set to a value different from its
   Dockerfile `ENV` default by some case. A variable that only `configure-jmx-credentials.sh`
   reads is out (CFG-03 left that script out by spec): list those in the test with the reason.
2. **Trees, with the container's environment.** `Substitute` runs on both files with the case
   environment layered over the Java Dockerfile's `ENV` block and the container's own `HOME`,
   `PATH`, `HOSTNAME` (as the CFG-03 note says), so `read_user_dollar` compares too. The seven
   `unparsedImageCases` compare their errors (same error from both sides), not trees.
3. **Operator environments**: build the two cases from `docs/operator-dropin.md`'s table, local
   storage and cassandra storage, with the secret-backed values filled with placeholders that
   need quoting (`p@ss:w"rd`).
4. **The one unverified YAML shape** (CFG-03 note): a double-quoted value continued at column 0
   (`read_user_multiline`). Capture it with the master jar's Jackson (CFG-01's tool) and add it
   to CFG-01's captures; if `yamldoc` disagrees, that is a CFG-01 finding: fix `yamldoc`.
5. **CI determinism.** The image is pinned by digest in one place (the capture tool and the test
   share the constant); the job fails, never skips, when Docker is missing; one container per
   case is fine, but run cases in parallel with a bound (`-parallel 8`) to keep the job under
   five minutes.

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/config/testdata/java-image/capture/main.go` | shares the container runner with the test (move it to an importable internal test package, or keep a copy that a test proves identical: prefer moving to `internal/config/imagetest`) |
| `go/internal/config/image_equivalence_test.go` | `//go:build imageequiv`: live run, bytes, trees, stale captures |
| `go/internal/config/image_matrix_test.go` | untagged: the variable coverage test |
| `go/internal/config/testdata/image/*.json`, `.out` | new cases: operator envs, the coverage matrix |
| `go/Makefile` | `image-equivalence` target; `lint` vets the tag |
| `.github/workflows/go.yml` | `image-equivalence` job |
| `go/docs/configuration.md` or `go/README.md` | one paragraph: what the job proves and how to run it |

---

### Task 1: Sources and the pinned image

- [ ] **Step 1:** `cmp` every file of `testdata/java-image/` (except `render.sh`, `capture/`,
  `SOURCE`) with master's `src/server/src/main/docker/` copy. Record in `SOURCE`.
- [ ] **Step 2:** Resolve `bash:5`'s current digest (`docker pull bash:5`, then
  `docker inspect --format '{{index .RepoDigests 0}}'`), pin it in one constant, rerun the
  capture tool on all existing cases, and check that no `.out` changes (`git diff --exit-code`).
  A change is a finding to report, not to commit silently.
- [ ] **Step 3: Commit** (`go/config: pin the bash image of the image captures (CFG-04)`).

### Task 2: The coverage matrix (no Docker)

**Files:**
- Create: `go/internal/config/image_matrix_test.go`; new `testdata/image/*.json` cases.

- [ ] **Step 1: Failing test** `TestImageCases_coverEveryVariable` (Review Focus 1). It fails now,
  listing the uncovered names.
- [ ] **Step 2:** Add cases until it passes: `matrix_<group>.json` files, each setting a group
  of related variables to non-default values (server, auto scheduling, storage memory, storage
  cassandra, metrics, auth, TLS, http management, JMX), plus `operator_local.json` and
  `operator_cassandra.json` (Review Focus 3). Run the capture tool on the new cases only, and
  commit the `.out` files with the cases. `TestRenderImageConfig_golden` must pass on them; a
  failure is a CFG-03 bug: fix `image_render.go` in its own commit
  (`go/config: <what> as the image scripts do (CFG-04)`), with a test of its own.
- [ ] **Step 3: Commit** (`go/config: image cases cover every variable (CFG-04)`).

### Task 3: The live equivalence test

**Files:**
- Create: `go/internal/config/image_equivalence_test.go` (and the shared runner package).

- [ ] **Step 1:** Move the container runner out of `capture/main.go` into a package both use
  (`internal/config/imagetest`, test-only by convention: imported only from `_test.go` files
  and the capture command). The capture tool's output must not change: rerun it, `git diff
  --exit-code testdata/image`.
- [ ] **Step 2: Failing tests** (`//go:build imageequiv`):
  - `TestImageEquivalence_bytes`: per case, the live Java output equals `RenderImageConfig`'s
    and equals the committed `.out`.
  - `TestImageEquivalence_trees`: per case, `Substitute` (Review Focus 2) then `yamldoc.Parse`
    on both; equal trees (compare kind, value, tag-free scalars, key order, line numbers not
    compared), or equal errors for `unparsedImageCases`.
  Write a small tree-equality helper with a path in its failure message.
- [ ] **Step 3:** Run `go test -tags imageequiv -run ImageEquivalence -parallel 8 ./internal/config`:
  PASS (fix CFG-03 bugs as in Task 2).
- [ ] **Step 4:** Review Focus 4: capture `read_user_multiline`'s shape with Jackson and add it
  to CFG-01's captures; run `TestJackson*`/the yamldoc capture test.
- [ ] **Step 5: Commit** (`go/config: live image equivalence test (CFG-04)`).

### Task 4: Make target and CI job

- [ ] **Step 1:** `make image-equivalence` (`go test -tags imageequiv -count=1 -parallel 8 -run ImageEquivalence ./internal/config`);
  `make lint` vets and staticchecks `-tags imageequiv`.
- [ ] **Step 2:** `.github/workflows/go.yml`: job `image-equivalence` (name "Image equivalence
  (Go)"), `runs-on: ubuntu-latest`, `needs: go`, same checkout and Go setup steps as the `go`
  job, then `make image-equivalence` in `go/`. It must run on pull requests (the workflow's
  existing triggers). Add it to the PR's required checks only if the other jobs are (do not
  change repository settings).
- [ ] **Step 3:** Run the target locally once more from a clean `go clean -testcache`.
- [ ] **Step 4: Commit** (`go/ci: image equivalence job (CFG-04)`).

### Task 5: Docs, notes, self-review

- [ ] **Step 1:** Document the job and the target (where the README describes CI jobs; else in
  `go/docs/configuration.md`'s Docker-mode section).
- [ ] **Step 2:** Forward notes ("Note from CFG-04") in CFG-15 (the equivalence covers
  `RenderImageConfig`, not the Docker-mode entry's omission of `JMX_ADDRESS_TRANSLATOR_*`; any
  variable the coverage test found that Go's env mode handles differently) and CFG-18 if the job
  belongs in its e2e story.
- [ ] **Step 3:** `cd go && make lint test build && make image-equivalence`: green.
- [ ] **Step 4:** Self-review against the ticket's acceptance criteria and the Review Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-04 notes`).

## Report

Status `done` or `blocked`, head commit, every CFG-03 bug found and fixed, the variables left out
of the matrix and why, the pinned digest, judgment calls, notes for later tickets.

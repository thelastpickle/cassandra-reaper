# CFG-09 Java logger names, part 1 (engine, management, storage) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every log record from `internal/service`, `internal/management/...` and
`internal/storage` carries a `logger` attribute naming the Java class its code was ported from,
and a guard test keeps it that way.

**Architecture:** a new package `internal/logging` holds the attribute names and `For(name)`,
which wraps `slog.Default()` at call time. Each log site calls `logging.For(<const>)`, with one
unexported name constant per Java class. A test-only package `internal/logging/loggingtest`
holds a checking handler that test mains install to prove every record has the attribute. An
AST guard test refuses direct `slog.Default()`, package-level `slog.<Level>(…)` calls and
`slog.New` in the three trees.

**Tech Stack:** Go stdlib (`log/slog`, `go/parser`, `go/ast`). No new module.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Logging, "Logger names"),
ticket `go/docs/tickets/cfg/CFG-09-logger-names-engine.md`, ledger
`go/docs/tickets/cfg/LEDGER.md` (shared names; decisions: `%t` prints the `thread` attribute or
`main`; names live in `internal/logging`, which `config` imports).

## Global Constraints

- Shared names fixed by the ledger, exactly: package `internal/logging`,
  `const LoggerAttr = "logger"`, `func For(name string) *slog.Logger`, and the `thread`
  attribute (`const ThreadAttr = "thread"`).
- `internal/logging` imports only the standard library: `config` will import it (CFG-11), so it
  must never import `config` or any other internal package.
- Messages, levels and attributes of existing log calls do not change: only the logger they go
  through. No log line is added or removed.
- A logger name is a real Java class on master `86623305`
  (`/private/tmp/claude-501/s/581555061074/scratchpad/master`, `src/server/src/main/java/`).
  Check every name there; never guess a package.
- `make lint test build` green in `go/`; `go test -race ./internal/service/...` too. Commit
  prefix `go/logging:` for the new package, `go/service:`, `go/management:`, `go/storage:` for
  the call sites; each message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Do not merge or push. Work on branch `cfg-09-logger-names-engine`.

## Review Focus

1. **A logger resolved too early**: a package-level `var log = logging.For(…)`, a struct field
   set in a constructor that runs before `main` calls `slog.SetDefault`, or a goroutine that
   captures `slog.Default()` once. Records would then bypass the configured handler. The guard
   refuses package-level `logging.For` (Task 3), and `TestFor_followsSetDefault` covers `For`
   itself (Task 1).
2. **Injected loggers** (`SegmentGenerator.Logger`, `runTry(ctx, log, …)`): a nil injected logger
   must fall back to `logging.For(<name>)`, never `slog.Default()`; a non-nil one built in
   production code must come from `logging.For`. Task 2 covers both with tests.
3. **The attribute under `.With` and `WithGroup`**: a call site that adds a group
   (`log.WithGroup("x")`) would nest `logger` inside it if it were added after. `For` adds
   `logger` first, at the top level; the checking handler looks at top-level attributes only, so a
   misplaced one fails the test (Task 1).
4. **Tests that install their own default handler** (`slog.SetDefault` in a test to capture
   output) replace the test main's checking handler; their captured records must still be
   checked. Task 4.
5. **Two Java classes in one Go file** (a Go file porting a class and its inner or helper
   class): each log site takes the class whose method it ports, not the file's main class.
   Task 2's mapping table lists such sites.

---

### Task 1: `internal/logging` and `loggingtest`

**Files:**
- Create: `go/internal/logging/doc.go`, `logging.go`, `logging_test.go`
- Create: `go/internal/logging/loggingtest/check.go`, `check_test.go`
- Modify: `.github/workflows/go-quality.yml` (add `internal/logging` to the `mutation` matrix)

**Interfaces:**
- Produces:

```go
package logging
const LoggerAttr = "logger"  // Java logger name, e.g. "io.cassandrareaper.service.RepairRunner"
const ThreadAttr = "thread"  // what %t prints (CFG-12); "main" when absent. Not set by CFG-09.
func For(name string) *slog.Logger // slog.Default().With(LoggerAttr, name), resolved at each call

package loggingtest
type Checker struct{ /* … */ }
func NewChecker(next slog.Handler) *Checker            // a slog.Handler passing records to next
func (c *Checker) Missing() []string                    // messages of records without a top-level LoggerAttr
func Install(m interface{ Run() int }) int               // for TestMain: SetDefault(slog.New(NewChecker(discard))), m.Run(), then if Missing() is non-empty print them and return 1
```

`Checker` sees attributes added through `WithAttrs` (it is a handler, so `.With` on the logger
reaches it) and through the record. An attribute added after `WithGroup` is inside a group and
does not count.

- [ ] **Step 1: Write the failing tests:**
  - `TestFor_attachesLogger`: with a JSON handler on a buffer as default,
    `For("io.cassandrareaper.service.Heart").Info("hi", "k", 1)` writes `"logger":"io.cassandrareaper.service.Heart"` and `"k":1`.
  - `TestFor_followsSetDefault`: call `For` after a first `SetDefault`, then `SetDefault` again;
    a new `For` call logs to the second handler (restore the original default with `t.Cleanup`).
  - `TestChecker`: a record from `slog.New(c).Info("a")` is missing; from
    `slog.New(c).With(LoggerAttr, "x").Info("b")` is not; from
    `slog.New(c).Info("c", LoggerAttr, "x")` is not; from
    `slog.New(c).WithGroup("g").With(LoggerAttr, "x").Info("d")` is missing. `Missing()` returns
    `["a", "d"]`. Records still reach `next`.
- [ ] **Step 2: Run** `cd go && go test ./internal/logging/...`. Expected: FAIL (no package).
- [ ] **Step 3: Implement.** `doc.go` explains: the name is the Java class the code was ported
  from, so `logging.loggers` entries keep working; resolve at call time; `ThreadAttr` is reserved
  for CFG-12.
- [ ] **Step 4: Run** the same command. Expected: PASS.
- [ ] **Step 5: Add `internal/logging`** to the mutation matrix after `internal/config`
  (`loggingtest` is test support: only include it if `mutation.sh` takes subpackages anyway).
- [ ] **Step 6: Commit** — `go/logging: Java logger names as a slog attribute (CFG-09)`.

### Task 2: Name every log site

**Files:**
- Modify: every non-test `.go` file under `go/internal/service`, `go/internal/management`
  (including `httpproxy`, `tlsstore`, `mgmtapi` if it logs — the generated `mgmtapi/gen` is out
  of scope unless it logs), `go/internal/storage` that uses `slog`: today 13 files in service, 8
  in management, 6 in storage (`grep -rl 'slog\.' internal/service internal/management internal/storage --include='*.go' | grep -v _test.go`).

**Interfaces:**
- Consumes: `logging.For`, `logging.LoggerAttr`.
- Produces: one unexported constant per Java class, in the Go file that ports it, named
  `<goType>Logger` (for example `const repairRunnerLogger = "io.cassandrareaper.service.RepairRunner"`),
  or `<file>Logger` for Go-only files.

- [ ] **Step 1: Build the mapping table** in the scratchpad: Go file (and type, where a file has
  several) → Java FQN, found by reading the Go file's comments (the "Java member | Go member"
  tables, `// Java:` comments) and the class on master. Rules:
  - a Go type porting a Java class takes that class's FQN;
  - Go-only code takes the nearest Java class's name (the class whose behavior it replaces, for
    example the SQLite DAO's Java class, or `io.cassandrareaper.management.http.HttpCassandraManagementProxy`
    for its helpers);
  - only when there is none, `io.cassandrareaper.<package>` (Java's package that holds the
    nearest code). Each such choice goes in the report.
- [ ] **Step 2: Replace** every `slog.Default()` and package-level `slog.Debug|Info|Warn|Error(…)`
  in those files with `logging.For(<const>)` at the call site (or once at the top of a function
  that logs several times: `log := logging.For(<const>)`). Keep the message, level and
  attributes identical. For injected loggers:
  - `SegmentGenerator.Logger` nil falls back to `logging.For(segmentGeneratorLogger)`; a non-nil
    value is used as it is (the caller is responsible);
  - `runTry`'s `log` parameter must come from `logging.For(repairRunnerLogger)` (`.With(…)` on
    it is fine);
  - any production caller that sets an injected logger builds it with `logging.For`.
  Update the "Java member | Go member" tables that say `slog.Default()` to say
  `logging.For(<const>)`.
- [ ] **Step 3: Add a test** `TestSegmentGenerator_defaultLoggerName` (or extend an existing one
  in `segment_generator_test.go`): with `Logger` nil and a capturing default handler, a logged
  record carries `logger=io.cassandrareaper.service.SegmentGenerator` (the FQN from the table).
- [ ] **Step 4: Run** `cd go && go build ./... && go test -race ./internal/service/... ./internal/management/... ./internal/storage/...`.
  Expected: PASS. Tests that compare captured log text and now see `logger=…` are updated to
  expect it: that is the intended change, not a behavior change.
- [ ] **Step 5: Commit** per tree — `go/service: Java logger names on every log site (CFG-09)`,
  `go/management: …`, `go/storage: …`.

### Task 3: Guard test

**Files:**
- Create: `go/internal/logging/guard_test.go`

**Interfaces:**
- Produces: `var guardedTrees = []string{"internal/service", "internal/management", "internal/storage"}`
  (paths relative to the module root) and `func checkTree(t *testing.T, root string) []string`
  returning findings as `file:line: reason`, so CFG-10 extends `guardedTrees` to the whole module.

- [ ] **Step 1: Write the test** `TestGuard_loggerNames`: parse every non-test `.go` file under
  each guarded tree (skip `mgmtapi/gen`, and any file starting with a `Code generated` marker)
  with `go/parser`, and report:
  - a call `slog.Default()`;
  - a call `slog.Debug|Info|Warn|Error|Log|LogAttrs|DebugContext|InfoContext|WarnContext|ErrorContext(…)`;
  - a call `slog.New(…)`;
  - a package-level `var` whose initializer calls `logging.For` (Review Focus 1).
  Resolve the `slog` and `logging` import names from each file's imports (handle renamed
  imports). Plus `TestGuard_findsViolations`: run `checkTree` on a `testdata/guard/` tree with
  one file per violation kind and one clean file, and assert one finding for each violation and
  none for the clean file.
- [ ] **Step 2: Run** `cd go && go test ./internal/logging/ -run TestGuard`. Expected: PASS on
  the real trees after Task 2 (if it fails, fix the call site, not the guard).
- [ ] **Step 3: Commit** — `go/logging: guard against log calls without a logger name (CFG-09)`.

### Task 4: Every engine record carries the name

**Files:**
- Create or modify: `go/internal/service/main_test.go`, `go/internal/storage/main_test.go`,
  `go/internal/management/main_test.go`, `go/internal/management/httpproxy/main_test.go` (and
  `tlsstore` if it logs), each `func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }`
  (merge with an existing `TestMain` if there is one).
- Modify: tests in those packages that call `slog.SetDefault` or build their own capture handler.

- [ ] **Step 1: Add the `TestMain`s.**
- [ ] **Step 2: Find tests that install their own handler**
  (`grep -rn 'slog.SetDefault\|slog.New(' --include='*_test.go' internal/service internal/management internal/storage`)
  and wrap their handler in `loggingtest.NewChecker`, failing the test with `t.Errorf` if
  `Missing()` is non-empty at the end. A helper in `loggingtest`
  (`func Capture(t testing.TB, next slog.Handler)` that sets the default, restores it in
  `t.Cleanup`, and checks `Missing()` there) is the cleanest way; add it to Task 1's package if
  several tests need it, with its own test.
- [ ] **Step 3: Prove the check bites:** temporarily replace one `logging.For(...)` call site in
  `internal/service` with `slog.Default()`, run `cd go && go test ./internal/service/`, and see it
  fail naming the message; revert.
- [ ] **Step 4: Run** `cd go && go test -race -count=3 ./internal/service/... ./internal/management/... ./internal/storage/...`
  and then `make lint test build`. Expected: all green.
- [ ] **Step 5: Commit** — `go/service: every engine test record carries a logger name (CFG-09)`.

### Final self-review

Acceptance: in a full engine test run every captured record carries `LoggerAttr` (Task 4's
`TestMain`s). Report: status, head commit, deviations from Java (expected: none), the mapping
table (Go file/type → Java FQN) with every fallback choice marked, judgment calls, and notes for
CFG-10 (the guard's `guardedTrees`, `loggingtest.Install`/`Capture`), CFG-11 (level lookup reads
`LoggerAttr` from handler attributes) and CFG-12 (`ThreadAttr` is reserved, nothing sets it yet).

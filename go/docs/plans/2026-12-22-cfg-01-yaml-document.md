# CFG-01 YAML document layer with Jackson semantics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a package `internal/config/yamldoc` that parses a `cassandra-reaper.yml` into a node
tree with Dropwizard paths and reads typed values the way Jackson does, proven against captures
from the Java master jar.

**Architecture:** `go.yaml.in/yaml/v3` parses the bytes into a `yaml.Node` tree. `Parse` turns
that into our own `Node` tree: kind, line, Dropwizard path, raw scalar text and whether the
scalar was quoted. Typed reads are methods on `*Node` that apply Jackson's coercions to the raw
text, never yaml.v3's. Unknown keys are refused by `CheckKeys`, which a decoder calls with the
keys its Java class declares. Every error is a `*PathError`.

**Tech Stack:** Go stdlib, `go.yaml.in/yaml/v3` (latest release; this package is its only
importer). Java oracle: `cassandra-reaper-5.3.0-SNAPSHOT.jar` built from master `86623305`,
Java 17.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Constraints), ticket
`go/docs/tickets/cfg/CFG-01-yaml-document.md`, ledger `go/docs/tickets/cfg/LEDGER.md`
(shared names, stop conditions).

## Global Constraints

- One new module only: `go.yaml.in/yaml/v3`. Any other new module is a stop: report `blocked`.
- Shared names fixed by the ledger, exactly: package `internal/config/yamldoc`,
  `Parse([]byte) (*Node, error)`, `Node` (path, kind, line), `PathError{Path string; Err error}`.
- Java's semantics, not Go's. **A Go test that disagrees with a Java capture is a finding:
  never change an expected value to match Go.** If a capture contradicts the ticket text, follow
  the capture and list it in your report as a judgment call.
- Never port Jackson, SnakeYAML or Dropwizard from memory. Read their behavior from captures and,
  for formats (`Duration`, `DataSize`), from the 5.0.2 sources.
- `make lint test build` green in `go/`: lint has no exemptions, coverage floor 80 %.
- Commit prefix `go/config:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Do not merge or push. Work on branch `cfg-01-yaml-document`.

## Review Focus

1. **YAML 1.1 words** (`yes`, `no`, `on`, `off`, `y`, `n`) in a boolean, string or level field:
   SnakeYAML resolves some as booleans, yaml.v3 does not. `logging.level: OFF` and
   `level: off` must give what Java gives. Capture both (Task 1); test in Task 3.
2. **Duplicate keys** in one mapping: yaml.v3's node API keeps both, Jackson may keep the last or
   refuse. Capture it (Task 1); `Parse` follows the capture (Task 2).
3. **Several documents** (`---` twice) and an **empty file / comment-only file**: capture them
   (Task 1); `Parse` follows the capture (Task 2). The ticket says "exactly one document, mapping
   or empty root"; the capture wins if it differs.
4. **Fractional and out-of-range ints:** `1.5`, `2147483648`, `-2147483649`, `"5"`, `1e3`. Jackson
   may truncate floats to ints. Capture and test (Tasks 1, 3).
5. **Anchors, aliases and merge keys** (`<<: *base`): the alias must expand into the path it is
   used at, with that path in errors, and an unknown key inside a merged map is reported at the
   using mapping. Test in Task 2.

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/config/yamldoc/doc.go` | package doc: Jackson semantics, absent vs null, paths |
| `go/internal/config/yamldoc/node.go` | `Kind`, `Node`, `Parse`, `PathError`, `Get`, `Items`, `Entries`, `CheckKeys` |
| `go/internal/config/yamldoc/scalar.go` | `ParseBool`, `ParseInt`, `ParseFloat` (moved from `config/scalar.go`) and `Node.Str/Int/Long/Float/Bool/Level` |
| `go/internal/config/yamldoc/duration.go` | `ParseISODuration` (moved from `config/duration.go`), `ParseDWDuration`, `ParseDataSize`, `Node.ISODuration/DWDuration/DataSize` |
| `go/internal/config/yamldoc/collection.go` | `Node.StringList`, `Node.StringMap` |
| `go/internal/config/yamldoc/*_test.go` | unit, capture and fuzz tests |
| `go/internal/config/yamldoc/testdata/jackson/` | capture inputs (`*.yml`), Java outputs (`*.out`), `Capture.java`, `capture.sh`, `README.md` |
| `go/internal/config/{scalar,duration}.go` | deleted; `config.go` calls the `yamldoc` versions |
| `.github/workflows/go-quality.yml` | `internal/config/yamldoc` in the mutation matrix |

`flow.go` stays in `config`: flow text only occurs in `REAPER_*` values.

---

### Task 1: Java captures

**Files:**
- Create: `go/internal/config/yamldoc/testdata/jackson/Capture.java`, `capture.sh`, `README.md`, one `<case>.yml` and `<case>.out` per case

**Interfaces:**
- Produces: `testdata/jackson/<case>.yml` (input) and `<case>.out` (Java output, format below),
  read by Task 3's capture test.

- [ ] **Step 1: Get the Dropwizard 5.0.2 sources** into the scratchpad (not the repo):
  `mvn dependency:get -Dartifact=io.dropwizard:dropwizard-util:5.0.2:jar:sources` and the same for
  `dropwizard-configuration`; read `io.dropwizard.util.Duration`, `io.dropwizard.util.DataSize`,
  `DataSizeUnit`, `YamlConfigurationFactory` and `ConfigurationParsingException`. Also read
  `ReaperApplication.initialize` and `ReaperApplicationConfiguration` on master.

- [ ] **Step 2: Write `Capture.java`** (single-file source, run with
  `java -cp <jar> Capture.java <files…>`). For each file it builds a `Bootstrap` for
  `new ReaperApplication()`, calls `initialize(bootstrap)`, then loads the file the way
  Dropwizard's `ConfiguredCommand` does:
  `bootstrap.getConfigurationFactoryFactory().create(ReaperApplicationConfiguration.class, bootstrap.getValidatorFactory().getValidator(), bootstrap.getObjectMapper(), "dw").build(bootstrap.getConfigurationSourceProvider(), path)`.
  It writes `<case>.out` next to the input:
  - on success, line 1 `OK`, then one line `<path>=<value>` for each path listed in the file's
    first-line comment `# probe: <path>[, <path>…]`, read with the getter for that path
    (`String.valueOf`; `null` printed as `null`);
  - on failure, line 1 `ERROR`, then the exception's message exactly as `getMessage()` gives it.
  Keep it under 150 lines; it needs no Mockito.

- [ ] **Step 3: Write `capture.sh <jar>`**, which runs `Capture.java` on every `*.yml` in the
  directory. `README.md` says how to rebuild the jar (`mvn -pl src/server package -DskipTests
  -Denforcer.skip=true`, Java 17) and records master commit `86623305`.

- [ ] **Step 4: Write the cases.** Each file starts with the probe comment, then a valid base
  (`storageType: memory`, `hangingRepairTimeoutMins: 30`, `incrementalRepair: false`,
  `repairIntensity: 0.9`, `repairParallelism: DATACENTER_AWARE`, `repairRunThreadCount: 15`,
  `scheduleDaysBetween: 7` …, whatever `check` needs to pass), then the field under test. Cases,
  at least:
  - bool (`incrementalRepair`): `true`, `True`, `TRUE`, `"true"`, `yes`, `no`, `on`, `off`, `1`, `0`, `maybe`;
  - int (`hangingRepairTimeoutMins`): `1.0`, `1.5`, `"5"`, `1e3`, `0x1F`, `1_000`, `2147483647`,
    `2147483648`, `-2147483649`, `abc`, a sequence `[1]`, a mapping `{a: 1}`;
  - long (pick a `long`/`Long` field of the config, if any; else skip);
  - float (`repairIntensity`): `1`, `"0.5"`, `.5`, `1e-1`, `.nan`, `abc`;
  - string (`storageType` is an enum; use a `String` field such as `jmxAuth.username` or
    `enforcedLocalNode`): `123`, `true`, `~`, `null`, `Null`, empty value, `''`;
  - enum (`repairParallelism`): `sequential` (lower case), `PARALLEL`, `bogus`;
  - null in a required field (`repairRunThreadCount: ~`, `: null`, empty value);
  - java.time.Duration (a `java.time.Duration` field of `ReaperApplicationConfiguration`, found by
    searching it for `Duration`; skip if there is none and say so): `PT10S`, `10s`, `P1D`;
  - Dropwizard Duration (`server.shutdownGracePeriod`): `30s`, `30 seconds`, `1 minute`, `1m`,
    `10`, `10 parsecs`, `-1s`;
  - Dropwizard DataSize (`logging.appenders[0].maxFileSize` on a `file` appender, with
    `currentLogFilename` and `archive: false`): `10MB`, `10 MiB`, `100 KiB`, `1KB`, `1kb`, `10`,
    `10 XB`;
  - level (`logging.level`): `DEBUG`, `debug`, `OFF`, `off`, `bogus`, `false`;
  - string list (`blacklistTwcsTables`-style list field): `[a, b]`, a block list, a scalar `a`,
    `[]`, `~`;
  - string map (`logging.loggers` with level values, and another `Map<String,String>` field if
    one exists): flow, block, scalar;
  - unknown key at top level (`fooBar: 1`), nested (`server: {fooBar: 1}`), in a sequence item
    (`server.applicationConnectors[0].fooBar`), wrong case (`StorageType: memory`);
  - polymorphic: `logging.appenders[0]` with `type: console` and a `file`-only key
    (`currentLogFilename`), and an unknown `type: bogus`;
  - duplicate key (`storageType: memory` twice, then once `memory` and once `bogus`);
  - two documents; an empty file; a comment-only file; a root that is a list; a root that is a
    scalar;
  - anchors and merge keys: an alias for a whole block, and `<<: *base` with one key overridden.

- [ ] **Step 5: Run `capture.sh`** with the master jar and check that every `.out` exists and
  makes sense. Spot-check three of the failures with
  `java -cp <jar> io.cassandrareaper.ReaperApplication check <file>`.

- [ ] **Step 6: Commit**

```bash
git add go/internal/config/yamldoc/testdata/jackson
git commit -m "go/config: Jackson captures for the YAML document layer (CFG-01)"
```

### Task 2: Node tree, paths, unknown keys

**Files:**
- Create: `go/internal/config/yamldoc/doc.go`, `node.go`, `node_test.go`
- Modify: `go/go.mod`, `go/go.sum` (`go get go.yaml.in/yaml/v3@latest`)

**Interfaces:**
- Produces:

```go
type Kind int
const ( KindNull Kind = iota; KindScalar; KindMapping; KindSequence )

type Node struct {
    Kind   Kind
    Path   string // Dropwizard notation: "" for the root, "server.applicationConnectors[0].port"
    Line   int    // 1-based source line
    Value  string // scalar text as written, after YAML unquoting; "" otherwise
    Quoted bool   // the scalar was single- or double-quoted, or a block scalar
}
type Entry struct { Key string; Node *Node }

func Parse(src []byte) (*Node, error)
func (n *Node) Get(key string) *Node      // nil when n is nil, not a mapping, or has no such key
func (n *Node) Entries() []Entry          // mapping entries in source order; nil otherwise
func (n *Node) Items() []*Node            // sequence items; nil otherwise
func (n *Node) IsAbsent() bool            // n == nil or n.Kind == KindNull
func (n *Node) CheckKeys(known ...string) error

type PathError struct { Path string; Err error }
func (e *PathError) Error() string        // "<path>: <err>"; just "<err>" when Path is ""
func (e *PathError) Unwrap() error
```

- [ ] **Step 1: Write failing tests** in `node_test.go`:
  - `TestParse_paths`: for
    `server:\n  applicationConnectors:\n    - type: http\n      port: 8080\nlogging:\n  loggers:\n    io.cassandrareaper: DEBUG\n`,
    the port node has `Path == "server.applicationConnectors[0].port"`, `Line == 4`,
    `Value == "8080"`; the logger node's path is `logging.loggers.io.cassandrareaper` (a dotted
    key is appended as it is, as Jackson's path does — confirm against the
    `logging.loggers` unknown-key capture if one exists and follow it).
  - `TestParse_nullForms`: `a: ~`, `b: null`, `c: Null`, `d: NULL`, `e:` are `KindNull`;
    `f: ''` and `g: "null"` are `KindScalar` with `Quoted == true`.
  - `TestParse_roots`: empty file and comment-only file give a root of `KindNull` or an
    error, a list or scalar root is a `*PathError` with `Path == ""`, two documents follow the
    capture. Expected outcomes come from Task 1's `.out` files.
  - `TestParse_duplicateKey`: follows the capture (either the last value wins or a `*PathError`
    at the key's path).
  - `TestParse_anchorsAndMerge`: `base: &b {x: 1, y: 2}\nuse:\n  <<: *b\n  y: 3\n` gives
    `use.x == "1"` and `use.y == "3"`, with `Path` `use.x` and `use.y`; an aliased block is a
    copy whose paths are where it is used.
  - `TestCheckKeys`: `server: {port: 1, fooBar: 2}` with
    `root.Get("server").CheckKeys("port")` returns `*PathError{Path: "server.fooBar"}` whose
    `Error()` is `server.fooBar: Unrecognized field` (the text after the path is Dropwizard's
    leading words from the capture, "Unrecognized field"); keys are case-sensitive; `CheckKeys`
    on a null or absent node returns nil; on a scalar returns a `*PathError` at the node's path.
  - `TestPathError`: `Error()` and `errors.As`/`Unwrap`.

- [ ] **Step 2: Run** `cd go && go test ./internal/config/yamldoc/ -run 'TestParse|TestCheckKeys|TestPathError'`.
  Expected: FAIL (package does not compile).

- [ ] **Step 3: Implement** `node.go`. `Parse` unmarshals into a `yaml.Node`
  (`yaml.NewDecoder` to see a second document), then converts recursively, building paths with
  `.key` and `[i]`. Resolve aliases by converting the alias target at the current path. Merge keys
  `<<` (a mapping or a sequence of mappings) contribute entries the mapping does not define
  itself, in yaml.v3's order. Null is a plain scalar whose text is `~`, `null`, `Null`, `NULL` or
  empty (tag `!!null` from yaml.v3), or whatever the null captures say. A parse error from
  yaml.v3 becomes `*PathError{Path: "", Err: …}` keeping its line.

- [ ] **Step 4: Run** the same command. Expected: PASS.

- [ ] **Step 5: Commit** — `go/config: yamldoc node tree, Dropwizard paths and unknown keys (CFG-01)`.

### Task 3: Typed reads with Jackson's coercions

**Files:**
- Create: `go/internal/config/yamldoc/scalar.go`, `duration.go`, `collection.go`, their `_test.go`, `capture_test.go`
- Move: `go/internal/config/scalar.go` → `yamldoc/scalar.go`, `go/internal/config/duration.go` → `yamldoc/duration.go`, with their tests (`scalar_test.go`, `duration_test.go`)
- Modify: `go/internal/config/config.go` (call `yamldoc.ParseInt`, `ParseBool`, `ParseFloat`, `ParseISODuration`)

**Interfaces:**
- Consumes: Task 2's `Node`, `PathError`.
- Produces (every read returns `present == false` and no error for a nil or `KindNull` node;
  every error is a `*PathError` at `n.Path`):

```go
func ParseBool(s string) (bool, error)
func ParseInt(s string) (int, error)          // kept for config.go's REAPER_* path, rules unchanged
func ParseFloat(s string) (float64, error)
func ParseISODuration(s string) (time.Duration, error)
func ParseDWDuration(s string) (time.Duration, error) // io.dropwizard.util.Duration.parse
func ParseDataSize(s string) (int64, error)            // io.dropwizard.util.DataSize.parse, in bytes

func (n *Node) Str() (string, bool, error)
func (n *Node) Int() (int, bool, error)                // Java int range
func (n *Node) Long() (int64, bool, error)             // Java long range
func (n *Node) Float() (float64, bool, error)
func (n *Node) Bool() (bool, bool, error)
func (n *Node) Level() (string, bool, error)           // upper-case logback level name
func (n *Node) ISODuration() (time.Duration, bool, error)
func (n *Node) DWDuration() (time.Duration, bool, error)
func (n *Node) DataSize() (int64, bool, error)
func (n *Node) StringList() ([]string, bool, error)    // non-nil when present
func (n *Node) StringMap() ([]Entry, bool, error)      // source order; values are scalar nodes
```

The `REAPER_*` path keeps its current rules: if a capture shows Jackson accepts more than
`ParseInt`/`ParseBool` do (for example `1.0` as an int), `Node.Int`/`Node.Bool` apply the
Jackson rule themselves and the exported `Parse*` functions stay as they are, so the existing
`internal/config` tests pass unchanged.

- [ ] **Step 1: Move** `scalar.go`, `duration.go` and their tests into `yamldoc` (exporting
  `ParseBool`, `ParseInt`, `ParseFloat`), update `config.go` and any test that calls them, and
  run `cd go && go test ./internal/config/...`. Expected: PASS. Commit
  `go/config: move scalar and ISO duration parsers to yamldoc (CFG-01)`.

- [ ] **Step 2: Write failing tests:**
  - `TestCaptures` in `capture_test.go`: a table, one row per `testdata/jackson/*.yml`, naming
    the probed path, the read to use (`Int`, `Bool`, …, or `"keys"` for unknown-key cases with
    the key set the row lists) and nothing else. The expected outcome is read from the `.out`
    file: `OK` → the read succeeds and its value, formatted as Java's `String.valueOf` would
    (`true`, `5`, `0.5`, `PT10S` for ISO, `30 seconds` for Dropwizard Duration — format with a
    helper in the test), equals the probed value; `ERROR` → the read (or `Parse`, or `CheckKeys`)
    fails and its `PathError.Path` equals the path Jackson names in the message. A test fails if
    a `.yml` has no row. Enum, validation-only cases (required field null) assert only that the
    node is absent or present as the capture implies.
  - `TestDWDuration`: from the sources (`Duration.parse` pattern and unit table), at least `30s`,
    `30 seconds`, `1 minute`, `1m`, `2 days`, `10 ns`, ` 30s ` (spaces), and the errors `10`,
    `10 parsecs`, `-1s`, an overflow.
  - `TestDataSize`: `10MB` = 10 000 000, `10 MiB` = 10 485 760, `100 KiB`, `1KB`, `1kb`, `1 byte`,
    `0B`, and the errors `10`, `10 XB`, `-1MB`, an overflow; values from the 5.0.2 `DataSizeUnit`
    table, not from memory.
  - `TestTypedReads_absent`: every read on `nil` and on a `KindNull` node gives zero, `false`, nil.
  - `TestTypedReads_kindErrors`: a mapping or sequence where a scalar is expected, and a scalar
    where a list or map is expected, is a `*PathError` at the node's path; follow the captures
    where one exists (a scalar for a list may be accepted as a one-item list by Jackson).

- [ ] **Step 3: Run** `cd go && go test ./internal/config/yamldoc/`. Expected: FAIL.

- [ ] **Step 4: Implement** the reads in `scalar.go`, `duration.go`, `collection.go`. Messages
  name the type and the value, as the existing parsers do (`invalid integer "abc"`), without the
  path (the `PathError` adds it).

- [ ] **Step 5: Run** the same command. Expected: PASS.

- [ ] **Step 6: Commit** — `go/config: typed reads with Jackson's coercions (CFG-01)`.

### Task 4: Fuzzing, mutation job, docs

**Files:**
- Create: `go/internal/config/yamldoc/fuzz_test.go`
- Modify: `.github/workflows/go-quality.yml` (mutation matrix), `go/docs/tickets/README.md` (the allowed dependency is `go.yaml.in/yaml/v3`, the maintained successor of `gopkg.in/yaml.v3`)

- [ ] **Step 1: Write `FuzzParse`**, seeded with every `testdata/jackson/*.yml`: `Parse` never
  panics; on success, walking the tree and calling every typed read on every node never panics,
  and every node's `Path` is non-empty except the root's.

- [ ] **Step 2: Run** `cd go && go test ./internal/config/yamldoc/ -run x -fuzz FuzzParse -fuzztime 1m`.
  Expected: PASS. Keep any failing input under `testdata/fuzz/`, fix, and rerun.

- [ ] **Step 3: Add `internal/config/yamldoc`** to the `mutation` matrix in
  `.github/workflows/go-quality.yml` after `internal/config` (check `mutation.sh` first: if it
  already includes subpackages of `PKG`, do not add it and say so in the report). Run
  `cd go && make mutation PKG=internal/config/yamldoc` locally and kill survivors with tests until
  efficacy and mutant coverage are both ≥ 90 %.

- [ ] **Step 4: Run** `cd go && make lint test build`. Expected: all green.

- [ ] **Step 5: Commit** — `go/config: fuzz yamldoc and gate it with mutation testing (CFG-01)`.

### Final self-review

Check each acceptance criterion of the ticket: every capture has the same outcome in Go as in
Java (`TestCaptures`), and `yamldoc` is in the mutation job. Report: status, head commit,
deviations from Java (expected: none), judgment calls (including every place a capture
contradicted the ticket or this plan), and notes for later tickets (CFG-03, 05, 07, 11 consume
these reads: name any Jackson rule they must know, such as enum case handling).

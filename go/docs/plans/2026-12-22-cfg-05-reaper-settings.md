# CFG-05 Reaper's own settings from the YAML tree Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `config.FromYAML` turns a parsed `cassandra-reaper.yml` into a `*Config` with every
key of master's `ReaperApplicationConfiguration` read as Jackson reads it, Java's defaults and
validation, and the spec's warn-or-refuse rule, proven against Java captures.

**Architecture:** a `decoder` walks the `yamldoc` tree: it collects warnings and keeps the first
decode error (Jackson stops at the first one). Reaper keys are read in `reaper_keys.go`, one
function per Java class (`ReaperApplicationConfiguration`, `AutoSchedulingConfiguration`,
`HttpManagement`, `AccessControlConfiguration`, `JwtConfiguration`, `UserConfiguration`,
`JmxCredentials`, …). Dropwizard's own top-level blocks (`server`, `logging`, `metrics`, `admin`,
`health`) are handed to hooks; `server` and `logging` are stubs here (CFG-07, CFG-11). After a
clean decode, `validate*` functions apply the Bean Validation constraints and return every
violation at once, as Dropwizard does. `FromYAML` is not wired into production (CFG-15, CFG-16).

**Tech Stack:** Go stdlib, `internal/config/yamldoc` (CFG-01). Java oracle: CFG-01's
`yamldoc/testdata/jackson/Capture.java` and `capture.sh`, master jar from master `86623305`.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("What each key does",
Constraints: validation as well as parsing), ticket `go/docs/tickets/cfg/CFG-05-reaper-settings.md`,
ledger `go/docs/tickets/cfg/LEDGER.md` (shared names, decisions: Prometheus only; `repairThreadCount`
supported, `repairRunThreadCount` required and ignored; JMX/sidecar/Cassandra/`httpClient` read
then refused or warned).

## Global Constraints

- Shared names fixed by the ledger, exactly:
  `config.FromYAML(root *yamldoc.Node) (*Config, []Warning, error)` in
  `internal/config/yaml_config.go`; hooks `decodeServer` and `decodeLogging`;
  `Config.SegmentCount`, `RepairThreadCount`, `ClusterTimeoutInDays`, `RepairRunThreadCount`.
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.** If a capture contradicts the ticket or this plan, follow the capture and report it
  as a judgment call. If it contradicts the spec or a ledger decision, stop and report `blocked`.
- A setting that fits none of the classification rules (refuse when ignoring it changes what
  Reaper does or exposes, or loses data or access; warn when ignoring it is harmless; else
  support) is a stop: report `blocked` with the key.
- Warnings and errors never contain a value read from the file (passwords, secrets).
- No new module. `Load` (the `REAPER_*` path) keeps its behavior; its tests pass unchanged.
- `make lint test build` green in `go/`; mutation on `internal/config` ≥ 90 % efficacy and
  mutant coverage on the new files. Commit prefix `go/config:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Do not merge or push. Work on branch `cfg-05-reaper-settings`.

## Merged facts to use (CFG-01, read its "Note from CFG-01" in the ticket)

- Paths are Jackson's form: `server.applicationConnectors.[0].port` (dot before the index).
- `yamldoc` API as merged: `Parse`, `Node{Kind, Path, Line, …}`, `Get`, `Entries`, `Items`,
  `IsAbsent`, `CheckKeys`, `Str`, `Int`, `Long`, `Float`, `Bool`, `Level`, `ISODuration`,
  `DWDuration`, `DataSize`, `StringList`, `StringMap`, `*PathError`. A read returns
  `(value, present, err)`; an explicit null gives `present == false` with `n != nil`.
- Captures: `internal/config/yamldoc/testdata/jackson/Capture.java` with `cases.sh` and
  `capture.sh <jar>`; reuse them (point them at this ticket's testdata directory), do not write a
  second capture program.

## Review Focus

1. **Explicit null for a key whose setter takes a primitive** (`setSegmentCountPerNode(int)`,
   `setScheduleDaysBetween(int)`, …): Jackson may call the setter with 0 instead of leaving the
   field null, so `segmentCountPerNode: ~` can give 0, not the getter's 64. Task 1 captures an
   explicit null for **every** key; Task 2's tests follow each capture.
2. **A JMX, sidecar, Cassandra or `httpClient` key holding a secret** (`jmxAuth.password`,
   `cassandra.authProvider.password`, `cryptograph`): the warning names the path, never the
   value. `TestFromYAML_warningsHoldNoValues` in Task 3.
3. **Validation and decode errors together**: a file with an unknown key *and* a missing
   required field fails on the unknown key only (Jackson runs before validation). Capture and
   test in Tasks 1 and 4.
4. **`users[]` edge cases**: a user with no password, roles not in Java's set, a duplicate
   username, `users: ~`. Whatever Java accepts at load time is accepted; checks Java does later
   in `run()` belong to the auth wiring, not here. Capture and test (Tasks 1, 2).
5. **Enum case** (`repairParallelism: parallel`, `datacenterAvailability: local`): Jackson's
   enum handling decides; CFG-01's report says how. Capture and test (Tasks 1, 2).

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/config/yaml_config.go` | `FromYAML`, `decoder` (warnings, first error), top-level key set, `decodeServer`/`decodeLogging` stubs, `metrics`/`admin`/`health` blocks |
| `go/internal/config/reaper_keys.go` | one `decode<JavaClass>` function per Reaper class, getter defaults |
| `go/internal/config/yaml_validate.go` | `ValidationError`, `Violation`, Bean Validation checks |
| `go/internal/config/config.go` | new `Config` fields; `Load` sets them to Java's getter defaults |
| `go/internal/config/yaml_config_test.go`, `reaper_keys_test.go`, `yaml_validate_test.go`, `fuzz_test.go` | tests |
| `go/internal/config/testdata/yaml/` | capture inputs and outputs (same format as CFG-01's) |
| `go/docs/configuration.md` | new: one row per Reaper key and its treatment |

---

### Task 1: Java captures for Reaper keys

**Files:**
- Create: `go/internal/config/testdata/yaml/*.yml`, `*.out`, `README.md`

- [ ] **Step 1: Read** master's `ReaperApplicationConfiguration` (all fields, getters, setters
  and their parameter types, nested classes), `JmxCredentials`, `AddressTranslator` and its
  subtypes, `CryptographFactory` and its subtypes (find them with
  `META-INF/services/io.dropwizard.jackson.Discoverable` and `@JsonTypeName` on master), and
  Dropwizard 5.0.2's `Configuration` (`server`, `logging`, `metrics`, `admin`, `health`),
  `MetricsFactory`, `AdminFactory`, `HealthFactory` and their nested factories (sources via
  `mvn dependency:get -Dartifact=io.dropwizard:<artifact>:5.0.2:jar:sources` into the scratchpad).
- [ ] **Step 2: Write the cases** with CFG-01's probe format (`# probe: <path>, …` first line,
  then a valid base). Run CFG-01's `capture.sh` on this directory (it takes the directory, or
  extend it to; keep one `Capture.java`). If `Capture.java` cannot reach a getter (nested
  object), extend its probe syntax there, with a test-data note. Cases:
  - **every key**: one file with all keys absent (base only), probing every getter; one with an
    explicit `~` per key (one file per key where a null makes the file fail, else grouped); one
    with an explicit non-default value per key;
  - every nested block absent, `~`, `{}`;
  - each `@NotNull`, `@NotEmpty`, `@DecimalMin`, `@Max` violation alone, and several together
    (for the order and format of Dropwizard's list);
  - `repairIntensity: 0`, `1`, `1.0000001`, `-0.5`;
  - enums in lower case and unknown values;
  - `accessControl.users` with: two users; no password; no roles; unknown role; duplicate
    username; `users: ~`; a user with an unknown key;
  - `jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxAddressTranslator` (each subtype), `cryptograph`
    (each subtype), with a valid shape and with an unknown key;
  - `cassandra:` with nonsense keys (Java's outcome is recorded; Go accepts any shape: ticket);
  - `httpClient:` with a valid key and with an unknown key;
  - `metrics:` with `frequency`, `reporters: []`, `reporters: [{type: log}]`, a valid other key,
    an unknown key; `admin:` and `health:` with one valid key each and an unknown key;
  - an unknown key next to a missing required field (Review Focus 3).
- [ ] **Step 3: Check** three failure outputs with `check`, as in CFG-01.
- [ ] **Step 4: Commit** — `go/config: Java captures for Reaper's own keys (CFG-05)`.

### Task 2: `FromYAML` and the Reaper keys

**Files:**
- Create: `go/internal/config/yaml_config.go`, `reaper_keys.go`, `yaml_config_test.go`, `reaper_keys_test.go`
- Modify: `go/internal/config/config.go`

**Interfaces:**
- Consumes (CFG-01): `yamldoc.Node` (`Get`, `Entries`, `Items`, `IsAbsent`, `CheckKeys`), the
  typed reads `Str`, `Int`, `Long`, `Float`, `Bool`, `ISODuration`, `DWDuration`, `StringList`,
  `StringMap`, `Level`, and `*yamldoc.PathError`. **Check these names against what CFG-01 merged
  before starting, and use the merged ones.**
- Produces:

```go
// New Config fields (comment each with its YAML key, as the others are):
SegmentCount         int // segmentCount (deprecated); getter default 0
RepairThreadCount    int // repairThreadCount; getter default (read it on master)
ClusterTimeoutInDays int // clusterTimeoutInDays; getter default 7
RepairRunThreadCount int // repairRunThreadCount; required; value ignored (decision)

func FromYAML(root *yamldoc.Node) (*Config, []Warning, error)

type decoder struct { warnings []Warning; err error }
func (d *decoder) fail(err error)                       // keeps the first error only
func (d *decoder) warn(path, reason string)             // Warning{Var: path, Message: path + " is set but ignored by Go Reaper (" + reason + ")"}
func decodeServer(d *decoder, n *yamldoc.Node, cfg *Config)   // stub: n.CheckKeys skipped, cfg.Server left at Dropwizard defaults (App :8080, Admin :8081, no TLS)
func decodeLogging(d *decoder, n *yamldoc.Node, cfg *Config)  // stub: cfg.Logging left at Dropwizard defaults (INFO, INFO, no loggers)
```

  `Load` sets the four new fields to the Java getter defaults (and `RepairRunThreadCount` to the
  parsed `REAPER_REPAIR_RUN_THREADS`, else 15): nothing reads them yet (CFG-06).
  `Warning.Var` holds the YAML path here (the type is unchanged).

- [ ] **Step 1: Write failing tests:**
  - `TestFromYAML_captures`: one row per `testdata/yaml/*.yml` (a file with no row fails the
    test), as CFG-01's `TestCaptures`: `OK` → every probed getter equals the matching `Config`
    field (a small table maps probe paths to `func(*Config) string`, formatted as Java's
    `String.valueOf`); `ERROR` → `FromYAML` fails and, for a decode error, the `PathError.Path`
    equals Jackson's; for validation, see Task 4.
  - `TestFromYAML_defaults`: `FromYAML` of the base file gives every getter default of the
    "all absent" capture.
  - `TestFromYAML_nullEqualsCapture` is covered by the captures; add nothing that guesses.
  - `TestFromYAML_cassandraAnyShape`: `cassandra: {foo: [1, {bar: 2}]}` with memory storage gives
    a warning at `cassandra` and no error.
- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run TestFromYAML`. Expected: FAIL.
- [ ] **Step 3: Implement** `FromYAML`: `root.CheckKeys` with the full top-level key set
  (Reaper's `@JsonProperty` fields plus `server`, `logging`, `metrics`, `admin`, `health`), then
  one `decode<Class>` per Java class in `reaper_keys.go`, each calling `CheckKeys` with its
  class's keys and applying the getter's default when the read reports absent (or the capture's
  value for an explicit null, Review Focus 1). Polymorphic blocks (`jmxAddressTranslator`,
  `cryptograph`) read `type`, then check that subtype's keys. Keys Go does not use are decoded
  for shape (so a wrong type fails as in Java) and then dropped.
- [ ] **Step 4: Run** the same command. Expected: PASS for decode cases (validation rows fail
  until Task 4: mark them `t.Skip("Task 4")` until then and remove the skip in Task 4).
- [ ] **Step 5: Commit** — `go/config: Reaper keys from the YAML tree (CFG-05)`.

### Task 3: Classification and warnings

**Files:**
- Modify: `go/internal/config/yaml_config.go`, `reaper_keys.go`, tests

- [ ] **Step 1: Write failing tests** `TestFromYAML_classification`, one row per spec row and
  per key found in Task 1 that the spec does not name, asserting the exact warnings (`Var` and
  `Message`) or error:
  - JMX family (`jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxAddressTranslator`,
    `jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `cryptograph`): set with
    `httpManagement.enabled: true` → one warning per set key, reason `JMX is not supported`;
    with `httpManagement.enabled: false` → no warning (Validate refuses: assert
    `Validate(cfg)` returns its existing JMX `*StartupError`);
  - `enforcedLocalNode`, `enforcedLocalClusterName`, `enforcedLocalDatacenter` → warning, reason
    `sidecar mode is not supported`;
  - `cassandra`, `activateQueryLogger`, `enableConcurrentMigrations` with `storageType: memory`
    → warning, reason `Cassandra storage is not supported` (the existing `REAPER_CASS_` reason);
    with `storageType: cassandra` → no warning, and `Validate` refuses;
  - `httpClient` → warning, reason `diagnostic events are not supported`;
  - `metrics.frequency`, `metrics.reporters: []` → nothing; `metrics.reporters` non-empty →
    warning at `metrics.reporters` with the existing `REAPER_METRICS_` reason text;
  - `repairRunThreadCount` other than 15 → warning with the existing `REAPER_REPAIR_RUN_THREADS`
    reason text; 15 → nothing (as the env path, which warns only off the image default);
  - `admin.*` and `health.*` keys: the treatment you settle under the rule (for example a
    `health.healthCheckUrlPaths` or `health.enabled: false` that would change what is exposed is
    refused by name; thread-pool sizes warn), each listed in `configuration.md`.
  A warning is given only when the key is present and non-null.
  - `TestFromYAML_warningsHoldNoValues`: with distinctive values in every warned key
    (`s3cr3t-…`), no warning text contains them.
- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run TestFromYAML_`. Expected: FAIL.
- [ ] **Step 3: Implement.** Reuse the reason strings in `ignoredReasons` (`validate.go`) by key,
  do not copy them; add the new reasons next to them.
- [ ] **Step 4: Run** the same command. Expected: PASS.
- [ ] **Step 5: Commit** — `go/config: warn or refuse Reaper keys Go does not support (CFG-05)`.

### Task 4: Validation

**Files:**
- Create: `go/internal/config/yaml_validate.go`, `yaml_validate_test.go`

**Interfaces:**
- Produces:

```go
type Violation struct{ Path, Message string }      // Error(): Path + " " + Message, as Dropwizard prints it
type ValidationError struct{ Violations []Violation } // in Dropwizard's order (read ConfigurationValidationException)
func (e *ValidationError) Error() string           // one violation per line, "  * " prefixed, as `check` prints them, without the file-name header
```

- [ ] **Step 1: Write failing tests:** un-skip the validation rows of `TestFromYAML_captures`;
  they assert `errors.As(err, &*ValidationError)` and that `Violations` equal the capture's
  bullet lines, in order. `TestFromYAML_decodeBeforeValidate`: the Review Focus 3 capture gives
  only the decode error.
- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run 'TestFromYAML'`. Expected: FAIL.
- [ ] **Step 3: Implement** one check per annotation on master (`@NotNull`, `@NotEmpty`,
  `@DecimalMin(value="0", inclusive=false)`, `@Max(1)`, and the nested `@Valid` paths). Read the
  message text from the captures; do not invent any.
- [ ] **Step 4: Run** the same command. Expected: PASS.
- [ ] **Step 5: Commit** — `go/config: Java's validation constraints for Reaper keys (CFG-05)`.

### Task 5: Fuzzing, mutation, `configuration.md`

**Files:**
- Modify: `go/internal/config/fuzz_test.go`
- Create: `go/docs/configuration.md`

- [ ] **Step 1: Add `FuzzFromYAML`**, seeded with every `testdata/yaml/*.yml`: `yamldoc.Parse`
  then `FromYAML` never panics; on success, `Validate` never panics. Run
  `cd go && go test ./internal/config/ -run x -fuzz FuzzFromYAML -fuzztime 1m`. Expected: PASS.
- [ ] **Step 2: Write `go/docs/configuration.md`**: a short intro (Go reads Java's
  `cassandra-reaper.yml`; three treatments: supported, warned, refused, with the rule), then one
  table of Reaper keys: key (YAML path), Java type, default (Java getter), `REAPER_*` variable
  (from `vars.go`, or "—"), treatment, note. Sections `server` (CFG-07) and `logging` (CFG-11)
  hold a one-line "to come" placeholder.
- [ ] **Step 3: Run** `cd go && make lint test build && make mutation PKG=internal/config`, kill
  survivors in the new files. Expected: green, ≥ 90 %.
- [ ] **Step 4: Commit** — `go/config: fuzz FromYAML; start configuration.md (CFG-05)`.

### Final self-review

Acceptance: `configuration.md` exists with one row per Reaper key. Every key has a value, null
and absent case. Report: status, head commit, deviations from Java (expected: none, except
blocks accepted in any shape where the ticket says so), judgment calls (every `admin`/`health`
classification, every capture that contradicted the plan), and notes for CFG-06 (the four new
fields' defaults), CFG-07 and CFG-11 (the hook signatures, the decoder), CFG-15 and CFG-16
(`Warning.Var` holds a path; `ValidationError` format).

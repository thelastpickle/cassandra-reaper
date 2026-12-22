# CFG-02 `${VAR}` substitution as Dropwizard does it Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `config.Substitute` turns a config file's text into what Java Reaper's configuration
source provider hands to Jackson, byte for byte, including the error messages.

**Architecture:** on master, `ReaperApplication.initialize` wraps the file source in a
`SubstitutingSourceProvider` with `new EnvironmentVariableSubstitutor(false)` (non-strict), then
wraps that in a second one with `new EnvironmentVariableSubstitutor()` (strict). Opening the
source reads the file and runs the non-strict pass, then the strict pass over its output.
`Substitute` ports commons-text 1.15.0 `StringSubstitutor.substitute` as Dropwizard 5.0.2
configures it, and runs it twice in that order.

**Tech Stack:** Go stdlib. Java oracle: master jar `cassandra-reaper-5.3.0-SNAPSHOT.jar` built
from master `86623305` (bundles commons-text 1.15.0, Dropwizard 5.0.2), Java 17.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Constraints, substitution),
ticket `go/docs/tickets/cfg/CFG-02-substitution.md`, ledger `go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- Shared name fixed by the ledger, exactly:
  `config.Substitute(src string, lookup func(string) (string, bool)) (string, error)` in
  `go/internal/config/substitute.go`.
- No new module.
- Never port commons-text or Dropwizard from memory: read the 1.15.0 / 5.0.2 sources and pin
  every rule with a capture. **A test that disagrees with a capture is a finding: never change
  the expected value to match Go.**
- Never log or echo a substituted value. Error messages may name a variable, as Java's do, and
  hold only what Java's hold.
- `make lint test build` green in `go/`. Commit prefix `go/config:`; each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Do not merge or push. Work on branch `cfg-02-substitution`.

## Review Focus

1. **A variable's value that itself holds `${…}` or `$${…}`** (a password with `$` in it):
   commons-text substitutes inside resolved values unless disabled, and the second pass sees the
   first pass's output. Whatever Java does to `P@ss${x}` and `a$$b` must happen in Go. Captures
   in Task 1, table test in Task 2.
2. **A cycle** (`A=${B}`, `B=${A}`, and `A=${A}`): Java throws; Go must return the same message
   and never loop. Task 1 and 2.
3. **Unterminated and odd syntax:** `${A`, `${}`, `${ A }`, `${A:-}`, `$A`, `$$`, `$` at end of
   text, `${A:-x}}`. Task 1 and 2.
4. **Invalid UTF-8 and a BOM** in the file: Java decodes the bytes as UTF-8 (check
   `SubstitutingSourceProvider` and `FileConfigurationSourceProvider`) before substituting, so bad
   bytes may become U+FFFD. `Substitute` takes a `string`; its doc says what the caller must do
   with the bytes first, and a helper `SubstituteBytes` is **not** added unless a capture shows
   the decode changes bytes, in which case Task 2 adds
   `func DecodeSource(b []byte) string` matching Java and tests it. Task 1 and 2.
5. **Variable names with odd characters** (`${A.B}`, `${A-B}`, `${1A}`, `${A B}`, `${é}`): Java
   looks them up with `System.getenv`, so they are just names; an unset one is an error in the
   strict pass. Task 1 and 2.

---

### Task 1: Java captures

**Files:**
- Create: `go/internal/config/testdata/substitution/Substitute.java`, `capture.sh`, `README.md`, `env`, and per case `<case>.in` and `<case>.out`

- [ ] **Step 1: Read the sources** (download into the scratchpad, never into the repo):
  `mvn dependency:get -Dartifact=org.apache.commons:commons-text:1.15.0:jar:sources` and
  `io.dropwizard:dropwizard-configuration:5.0.2:jar:sources`. Read `StringSubstitutor`
  (`substitute`, `resolveVariable`, `checkCyclicSubstitution`, defaults for prefix, suffix,
  escape, value delimiter, `substitutionInVariables`, `disableSubstitutionInValues`,
  `preserveEscapes`), `EnvironmentVariableSubstitutor`, `EnvironmentVariableLookup`,
  `UndefinedEnvironmentVariableException`, `SubstitutingSourceProvider` and
  `FileConfigurationSourceProvider`.

- [ ] **Step 2: Write `Substitute.java`** (single-file source,
  `java -cp <jar> Substitute.java <case.in>`). It builds a `Bootstrap` for `new ReaperApplication()`,
  calls `initialize(bootstrap)`, opens the file through `bootstrap.getConfigurationSourceProvider()`
  (the real two-pass chain) and writes to stdout either `OK\n` followed by the bytes it read, or
  `ERROR\n<exception class simple name>\n<getMessage()>`. `capture.sh <jar>` runs it for every
  `*.in` under `env -i PATH="$PATH" JAVA_HOME="$JAVA_HOME" $(cat env)`, so the environment is the
  fixed one in `env` (one `NAME=value` per line; no value with spaces or quotes there: use a
  second env file per case only if a case needs one, named `<case>.env`, which then replaces
  `env`). Output goes to `<case>.out`. `README.md` records the jar, master `86623305`, and how to
  rerun.

- [ ] **Step 3: Write the cases.** The shared `env` sets at least `A=alpha`, `EMPTY=` (set to
  empty), `COLON=a:b`, `BRACE=x}y`, `DOLLAR=p$$q`, `REF=${A}`, `ESC=$${A}`, `CYC1=${CYC2}`,
  `CYC2=${CYC1}`, `SELF=${SELF}`, `A.B=dot`, `A-B=dash`. One case per line of input, or a few
  related lines per case:
  - `${A}`, `x${A}y`, `${A}${A}`, `${UNSET}` (strict error), `${UNSET:-def}`;
  - defaults containing `:`, `}`, spaces and `-`: `${UNSET:-a:b}`, `${UNSET:-a}b}`,
    `${UNSET:- spaced value }`, `${UNSET:--x}`, `${UNSET:-}`;
  - set-to-empty: `${EMPTY}`, `${EMPTY:-def}`;
  - escapes: `$${A}`, `$$${A}`, `$${UNSET}`, `$$`, `a$b`, `$` at end, `$A`;
  - nested: `${UNSET:-${A}}`, `${UNSET:-${UNSET2}}`, `${${NAME_OF_A}}` (with `NAME_OF_A=A` in a
    case env), `${A:-${UNSET}}`;
  - values holding syntax: `${REF}`, `${ESC}`, `${DOLLAR}`, `${COLON}`, `${BRACE}`;
  - cycles: `${CYC1}`, `${SELF}`;
  - odd syntax: `${A`, `${}`, `${ A }`, `${A:-x}}`, `${A.B}`, `${A-B}`, `${1A}`;
  - placement: inside a `#` comment, inside single and double quotes, as a key
    (`${A}: 1`), across two lines (`${A\n}`);
  - a realistic block (from `src/server/src/main/docker/cassandra-reaper.yml` on master, three
    keys with `${REAPER_…}`, env set for two and the third with a default);
  - bytes: a file starting with a UTF-8 BOM, and one with an invalid UTF-8 byte (`\xff`) next to
    `${A}`.

- [ ] **Step 4: Run `capture.sh`**, check every `.out` exists, and that none of them holds an
  unexpected `ERROR` (for example from a missing `JAVA_HOME`).

- [ ] **Step 5: Commit** — `go/config: Java captures for ${VAR} substitution (CFG-02)`.

### Task 2: `Substitute`

**Files:**
- Create: `go/internal/config/substitute.go`, `substitute_test.go`
- Modify: `go/internal/config/fuzz_test.go` (add `FuzzSubstitute`)

**Interfaces:**
- Produces: `func Substitute(src string, lookup func(string) (string, bool)) (string, error)`.
  `lookup` returns `(value, true)` for a set variable, also when the value is empty, and
  `("", false)` for an unset one (callers pass `os.LookupEnv`). On error the returned string is
  `""`. The error's `Error()` is the Java exception's `getMessage()`, byte for byte; it is a
  `*SubstitutionError{Name string; msg string}` when Java throws
  `UndefinedEnvironmentVariableException` (so later tickets can map a name to a source), and a
  plain error for the cycle case.

- [ ] **Step 1: Write the failing tests:**
  - `TestSubstitute_captures`: for every `testdata/substitution/*.in`, read the matching `env`
    (or `<case>.env`) into a map, call `Substitute(string(in), mapLookup)`, and compare with the
    `.out`: `OK` → output bytes equal; `ERROR` → `err.Error()` equals the message line(s) exactly
    and, for `UndefinedEnvironmentVariableException`, `errors.As` gives a `*SubstitutionError`
    whose `Name` is the variable. A case with no `.out` fails the test.
  - `TestSubstitute_lookupCalls`: a lookup that records names shows an undefined variable with a
    default is looked up, and text with no `$` makes no call.
  - `TestSubstitute_noSecretsInErrors`: for each error case, the error text does not contain any
    env *value* used in that case (values are distinctive strings such as `s3cr3t-value`).

- [ ] **Step 2: Run** `cd go && go test ./internal/config/ -run TestSubstitute`. Expected: FAIL
  (undefined: `Substitute`).

- [ ] **Step 3: Implement** `substitute.go`: one unexported `substitutor{strict bool}` whose
  `replace` is a port of `StringSubstitutor.substitute` with Dropwizard's settings as read in
  Task 1 (prefix `${`, suffix `}`, escape `$`, value delimiter `:-`, and whatever
  `substitutionInVariables` / `substitutionInValues` / `preserveEscapes` 5.0.2 sets). Keep the
  Java method's structure and name it in a `// Java: StringSubstitutor.substitute` comment;
  cycle detection follows `checkCyclicSubstitution` and its message. `Substitute` runs the
  non-strict pass, then the strict pass. Doc comment: the input is the file decoded as Java
  decodes it (Review Focus 4), and the result is never logged.

- [ ] **Step 4: Run** the same command. Expected: PASS.

- [ ] **Step 5: Add `FuzzSubstitute`** to `fuzz_test.go`, seeded with every `.in`: never panics;
  a text with no `$` comes back unchanged with a nil error; with a lookup that knows every name,
  the strict pass never returns `*SubstitutionError`. Run
  `cd go && go test ./internal/config/ -run x -fuzz FuzzSubstitute -fuzztime 1m`. Expected: PASS.

- [ ] **Step 6: Run** `cd go && make lint test build`, then
  `make mutation PKG=internal/config` and kill survivors in `substitute.go` (efficacy and mutant
  coverage ≥ 90 % on that file). Expected: green.

- [ ] **Step 7: Commit** — `go/config: ${VAR} substitution as Dropwizard does it (CFG-02)`.

### Final self-review

Acceptance: byte-for-byte equal to every capture, including error messages. Report: status,
head commit, deviations from Java (expected: none), judgment calls (each place a capture
contradicted the ticket), and notes for CFG-03, 04, 15, 16 (for example how an empty variable
renders, what a `$` in a value becomes, whether file bytes need decoding first).

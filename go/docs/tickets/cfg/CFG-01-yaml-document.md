# CFG-01: YAML document layer with Jackson semantics

**Estimate:** 1.5d · **Depends on:** — · **Spec:** Constraints ("Java's semantics, not Go's", the one new dependency)

## Why
Java reads `cassandra-reaper.yml` with SnakeYAML through Jackson. Go's YAML-to-struct decoding
coerces differently (booleans, numbers, nulls, unknown keys). Every later ticket reads the file
through this layer, so Jackson's rules live in one place.

## Scope
- Add `go.yaml.in/yaml/v3` (latest release) to `go/go.mod`. This package is its only importer.
- New package `internal/config/yamldoc`:
  - `Parse(src []byte) (*Node, error)`. Exactly one document with a mapping (or empty) root;
    anything else is an error.
  - `type Node`: kind (null, scalar, mapping, sequence), source line, and its path in Dropwizard's
    notation (`server.applicationConnectors[0].port`). Anchors, aliases and merge keys resolve
    as yaml.v3 resolves them.
  - `type PathError struct{ Path string; Err error }`, with `Error()` giving `<path>: <err>`.
  - Typed reads that follow Jackson's coercions. Reuse the rules in `scalar.go`, `duration.go`
    and `flow.go`, moving them here if that is cleaner:
    - string, int (Java `int` range), float, bool;
    - `java.time.Duration` (ISO-8601), Dropwizard `io.dropwizard.util.Duration` (`10s`,
      `1 minute`) and Dropwizard `DataSize` (`10MB`, `100 KiB`);
    - string list, string map, and a level.
    - Null and absent are reported as "absent", so callers apply the Java getter default.
  - Unknown-key check: a decoder declares the keys a mapping may hold. Any other key fails with
    Dropwizard's "Unrecognized field" message (captured, below) at the key's path. Keys are
    case-sensitive, as in Jackson. Polymorphic blocks (`type: http|https|console|file`) choose
    their key set from `type`.
- Fuzz target `FuzzParse`.

## Java oracle
Capture Jackson's real behavior: build the master jar and run Dropwizard's `check` command
(`java -cp <jar> io.cassandrareaper.ReaperApplication check <file>`) on small files. Cover:
- booleans written as `yes`, `True` and `"true"`;
- an int written as `1.0`, an int overflow, and a quoted number;
- `~`, `null`, and an empty value;
- an unknown key at the top level and at a nested level.

Commit the files and the outputs as `testdata/jackson/`. The Go tests assert the same
accept/refuse outcome and the same field path.

## Tests
- Table tests over the captures.
- Path rendering for nested mappings and sequences.
- Dropwizard Duration and DataSize formats, including their errors.

## Acceptance criteria
- Every capture in `testdata/jackson/` gives the same outcome in Go as in Java.
- `internal/config/yamldoc` is covered by the mutation job in `.github/workflows/go-quality.yml`.
  Add it to the matrix if `internal/config` does not already include subpackages.

# RGO-05: RingRange, Segment, token math

**Estimate:** 1d · **Depends on:** RGO-04 · **Spec:** Architecture → Repair engine (`RingRange`)

## Why
Token arithmetic decides which segments exist. An off-by-one here changes what gets repaired,
which the spec names as an anti-goal.

## Scope
`internal/core/ring_range.go` (the Java class is in `service`, but `core.Segment` needs the type and `core` cannot import `service`; the `RingRange` and `Segment` structs already exist from RGO-04, add their methods and the `Segment` builder) and `core.Segment`.
- Port `service/RingRange.java` exactly: `start`/`end` as `*big.Int`, `span(ringSize)`,
  `encloses`, `isWrapping`, `merge`, the comparator(s), `toString` format, and the static helpers.
- Port `core/Segment.java`: a list of `RingRange` (coalesced segments) plus a replicas map, with
  its builder.
- JSON encoding used by storage (`JsonParseUtils.writeTokenRangesTxt` / `parseRingRangeList`):
  find which properties Jackson serializes for `RingRange`, by reading its getters/annotations and
  by running Java once to capture real output. Emit byte-identical JSON, and parse both the
  numeric and string token forms if Java ever wrote strings. Put these helpers in `internal/core`
  or `internal/storage` and reference them from here.

## Tests
- Port `src/server/src/test/java/io/cassandrareaper/service/RingRangeTest.java` case by case.
- Add a golden test: JSON produced by Java for a wrapping and a non-wrapping range list (paste the
  captured strings) round-trips byte-identically.

## Acceptance criteria
- All `RingRangeTest` cases pass.
- The JSON golden test passes.

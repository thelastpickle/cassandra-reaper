# RGO-05 RingRange, Segment and Token Math Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the behavior of Java's `service.RingRange` and `core.Segment` to the existing `core.RingRange` and `core.Segment` structs, plus the token-range JSON helpers that storage uses. The JSON must be byte-identical to what Java writes.

**Architecture:** RGO-04 already declared the two structs in `go/internal/core/segment.go`. This ticket adds:
- the `RingRange` methods (span, encloses, wrapping, merge, comparator, string form);
- a `SegmentBuilder`, which follows RGO-04's builder conventions: value type, copy on the way in and out, `Build() (T, error)`;
- `WriteTokenRangesTxt` and `ParseRingRangeList`, the Go equivalents of `storage.JsonParseUtils`.

Token values are `*big.Int` and are treated as immutable. No method writes through a token pointer.

**Tech Stack:** Go 1.26 and the standard library only (`math/big`, `encoding/json`, `slices`, `maps`, `strings`). Tests use `testing` with no assertion library.

**Spec:** `go/docs/tickets/RGO-05-ringrange-segment.md`. Shared conventions are in `go/docs/tickets/README.md`. The Java sources are:
- `src/server/src/main/java/io/cassandrareaper/service/RingRange.java`
- `src/server/src/main/java/io/cassandrareaper/core/Segment.java`
- `src/server/src/main/java/io/cassandrareaper/storage/JsonParseUtils.java` (`parseRingRangeList`, `writeTokenRangesTxt`)
- the test `src/server/src/test/java/io/cassandrareaper/service/RingRangeTest.java`

## Global Constraints

- **Branch:** work on `rgo-05-ringrange-segment`, created from `go-rewrite` with `git switch -c rgo-05-ringrange-segment go-rewrite`. Commit this plan there first.
- **Package:** all code goes in `go/internal/core` (`package core`). Use the standard library only.
- **Tokens:** use `*big.Int`. Never mutate a token you did not allocate. Arithmetic always goes into a fresh `new(big.Int)`.
- **Copy rule (from RGO-04, `core/doc.go`):** builders copy every slice and map they take in or hand out. A built value holds `nil` for an empty collection. Copy segments with the existing `cloneSegment` in `segment.go`.
- **Parity tables:**
  - `ring_range.go` and `ring_range_json.go` each open with a `// Java field | Go field | Notes` table. Each table has one row per Java member, plus one row per dropped or changed member with its reason.
  - In `segment.go`, update the existing table: replace its `(none yet)` / `RGO-05` rows with the real members.
- **Test names:** a ported Java `@Test` keeps its name, as `Test<JavaClass>_<javaMethod>`, for example `TestRingRange_testSpan`.
- **Errors:** messages start lower-case (staticcheck ST1005).
- **Gate:** run this from `go/` before every commit: `go test -race ./internal/core/ && go vet ./internal/core/ && test -z "$(gofmt -l internal/core)" && go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./internal/core/`.
- **JSON values captured from Java:** these were captured on 2026-12-09 by running `JsonParseUtils` from `src/server/target/cassandra-reaper-3.7.0-SNAPSHOT.jar` (Jackson, default `ObjectMapper`). They are the source of truth for Task 3:

  | Java call | Output |
  |---|---|
  | `writeTokenRangesTxt([(-9223372036854775808,-3074457345618258603], (-3074457345618258603,3074457345618258602]])` | `[{"start":-9223372036854775808,"end":-3074457345618258603},{"start":-3074457345618258603,"end":3074457345618258602}]` |
  | `writeTokenRangesTxt([(3074457345618258602,-9223372036854775808]])` (wrapping) | `[{"start":3074457345618258602,"end":-9223372036854775808}]` |
  | `writeTokenRangesTxt([(113427455640312821154458202477256070485,0]])` (RandomPartitioner, larger than int64) | `[{"start":113427455640312821154458202477256070485,"end":0}]` |
  | `writeTokenRangesTxt([])` | `[]` |
  | `parseRingRangeList("[{\"start\":\"5\",\"end\":\"10\"}]")` | `[(5,10]]`. String tokens are accepted, and are written back as numbers. |
  | `parseRingRangeList("[{\"end\":10,\"start\":5}]")` | `[(5,10]]` |
  | `parseRingRangeList(" [ {\"start\" : 5 , \"end\":10} ] ")` | `[(5,10]]` |
  | `parseRingRangeList("null")` | `null`, with no error |
  | `parseRingRangeList("")` | error (MismatchedInputException) |
  | `parseRingRangeList("[{\"start\":5}]")` (end missing) | error |
  | `parseRingRangeList("[{\"start\":null,\"end\":3}]")` | error |
  | `parseRingRangeList("[{\"start\":1.5,\"end\":3}]")` | error |
  | `parseRingRangeList("[{\"start\":\"abc\",\"end\":3}]")` | error |
  | `parseRingRangeList("[{\"start\":5,\"end\":10,\"wrapping\":false}]")` | error (UnrecognizedPropertyException). The `@JsonIgnoreProperties(ignoreUnknown = true)` on the class does not reach the builder. |
  | `new RingRange(0, 10).toString()` | `(0,10]` |

## Review Focus

1. **A token aliased through arithmetic.** `big.Int` methods write into their receiver. If `Span` or `CountTokens` computes into `r.Start` or into a cached value, it silently changes the range and every segment that shares the pointer, and that changes what gets repaired. (Task 1: `TestRingRange_SpanDoesNotMutate`; Task 2: `TestSegment_CountTokensDoesNotMutate`.)
2. **Tokens beyond int64 in stored JSON.** RandomPartitioner tokens go up to 2^127. Decoding through `float64` or `int64` corrupts them silently. (Task 3: the RandomPartitioner golden row and its round trip.)
3. **Merge reordering the caller's slice.** Java sorts the list passed to `merge` in place. Go sorts a copy, so the caller's order survives. (Task 1: `TestRingRange_MergeDoesNotReorderInput`.)
4. **Malformed or legacy `token_ranges` text.** Java accepts both the string and the number token forms, and returns no ranges for `null`. Anything else malformed must be rejected rather than half-parsed. (Task 3: `TestParseRingRangeList_JavaForms`, `TestParseRingRangeList_Rejects`.)
5. **Segment builder aliasing.** Mutating the token-range slice or replicas map passed to the builder must not change a built `Segment`. Segment runners share these values. (Task 2: `TestSegmentBuilder_CopiesInputs`.)

---

## File Structure

```
go/internal/core/
  segment.go              modify: SegmentBuilder, CountTokens, CompareSegmentStart; parity table updated
  ring_range.go           create: NewRingRange, ParseRingRange, Span, Encloses, IsWrapping, String, CompareRingRangeStart, MergeRingRanges
  ring_range_json.go      create: WriteTokenRangesTxt, ParseRingRangeList
  ring_range_test.go      create: ported RingRangeTest and new tests
  segment_test.go         create
  ring_range_json_test.go create: golden and parse tests
```

---

### Task 1: RingRange behavior

**Files:**
- Create: `go/internal/core/ring_range.go`
- Modify: `go/internal/core/segment.go`. Move the two `RingRange` rows and the "RingRange methods" row out of the parity table into `ring_range.go`'s table. The struct itself stays where it is.
- Test: `go/internal/core/ring_range_test.go`

**Interfaces:**
- Consumes: `type RingRange struct { Start, End *big.Int }` from `segment.go`.
- Produces:
  - `func NewRingRange(start, end *big.Int) RingRange`
  - `func ParseRingRange(start, end string) (RingRange, error)`: base-10 `SetString` on each value, matching Java's `RingRange(String...)`. On failure it returns the error `invalid token "<s>"`.
  - `func (r RingRange) Span(ringSize *big.Int) *big.Int`: returns `end - start + ringSize` when `start >= end`, otherwise `end - start`. The result is always a fresh `*big.Int`.
  - `func (r RingRange) Encloses(other RingRange) bool`: a branch-for-branch transcription of Java's `encloses`.
  - `func (r RingRange) IsWrapping() bool`: `start >= end`
  - `func (r RingRange) String() string`: `"(" + start + "," + end + "]"`
  - `func CompareRingRangeStart(a, b RingRange) int`: Java `START_COMPARATOR`. It returns `a.Start.Cmp(b.Start)`.
  - `func MergeRingRanges(ranges []RingRange) (RingRange, error)`: Java `merge`.
    - It stable-sorts a **clone** by start; Java's `Collections.sort` is stable.
    - It finds the first gap, where `left.End.Cmp(right.Start) != 0`.
    - If there is no gap, it returns `(sorted[0].Start, sorted[last].End)`. Otherwise it returns `(sorted[gap+1].Start, sorted[gap].End)`.
    - An empty input returns the error `cannot merge an empty list of ranges` (Java throws `IndexOutOfBoundsException`).

- [ ] **Step 1: Write the failing tests**

Port all four `RingRangeTest` methods, with the same names and the same values, building each range with `NewRingRange(big.NewInt(a), big.NewInt(b))`:
- `TestRingRange_testSpan`
- `TestRingRange_testEncloses`: all 20 assertions, in Java's order.
- `TestRingRange_isWrappingTest`
- `TestRingRange_mergeTest`

Then add:

```go
func TestRingRange_String(t *testing.T) // NewRingRange(0,10).String() == "(0,10]"; NewRingRange(-5,-9223372036854775808) → "(-5,-9223372036854775808]"
func TestParseRingRange(t *testing.T) // ("5","10") → (5,10]; ("113427455640312821154458202477256070485","0") keeps every digit; ("+5","10") ok (Java BigInteger accepts "+"); ("abc","1"), ("1_0","2"), (" 5","10"), ("","1") → error
func TestRingRange_SpanDoesNotMutate(t *testing.T) // r := (20,0]; s := r.Span(big.NewInt(200)); s == 180; r.Start == 20, r.End == 0 afterwards; mutating s leaves r unchanged
func TestRingRange_MergeDoesNotReorderInput(t *testing.T) // input [(30,50],(10,30],(80,10]] → merged (80,50]; input slice still in its original order
func TestRingRange_MergeEmpty(t *testing.T) // MergeRingRanges(nil) returns an error
func TestRingRange_MergeContiguous(t *testing.T) // [(10,30],(0,10]] → (0,30] (no-gap branch)
func TestCompareRingRangeStart(t *testing.T) // (5,x] vs (7,y] → -1; equal starts → 0; slices.SortFunc orders by start
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'RingRange'`
Expected: FAIL to compile, with `undefined: NewRingRange`.

- [ ] **Step 3: Implement `ring_range.go` with its parity table**

Add these rows to the parity table:
- Java's `Builder` and `withStart(String)` are replaced by `NewRingRange` and `ParseRingRange`. JSON decoding lives in Task 3.
- `getStart` and `getEnd` become fields.
- `merge` sorts a copy. Java sorts the caller's list in place, and no Java main-code caller depends on that.
- `merge` on an empty input returns an error.
- Java has no `equals`, so `==` on two `RingRange`s compares pointers, the same as Java's reference equality. Compare values with `Cmp`.
- `SegmentGenerator.greaterThanOrEqual` and `lowerThanOrEqual` become plain `Cmp` calls.

- [ ] **Step 4: Run the tests and check they pass**

Run the gate from Global Constraints.
Expected: PASS, with no lint output.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/ring_range.go go/internal/core/ring_range_test.go go/internal/core/segment.go
git commit -m "go/core: add RingRange token math; port RingRangeTest (RGO-05)"
```

---

### Task 2: Segment builder and token count

**Files:**
- Modify: `go/internal/core/segment.go`
- Test: `go/internal/core/segment_test.go`

**Interfaces:**
- Consumes: the `RingRange` methods from Task 1 (`Span`, `Start`), plus `cloneSegment` (`segment.go`). `helpers.go` has `nilIfEmpty[T any](in []T) []T` for slices only, so add `nilIfEmptyMap[K comparable, V any](m map[K]V) map[K]V` next to it.
- Produces:
  - `type SegmentBuilder struct { /* unexported: tokenRanges []RingRange; baseRange RingRange; baseRangeSet bool; replicas map[string]string */ }`
  - `func NewSegmentBuilder() SegmentBuilder`
  - `func (b SegmentBuilder) WithTokenRanges(r []RingRange) SegmentBuilder`: copies the slice.
  - `func (b SegmentBuilder) WithTokenRange(r RingRange) SegmentBuilder`: sets the slice to `[]RingRange{r}`.
  - `func (b SegmentBuilder) WithBaseRange(r RingRange) SegmentBuilder`
  - `func (b SegmentBuilder) WithReplicas(m map[string]string) SegmentBuilder`: copies the map.
  - `func (b SegmentBuilder) Build() (Segment, error)`. It returns the error `tokenRanges must not be empty` when there are no ranges (Java: `IndexOutOfBoundsException` on `get(0)`). `BaseRange` defaults to `TokenRanges[0]` unless `WithBaseRange` was called. The result goes through `cloneSegment`, and empty replicas become `nil`.
  - `func (s Segment) CountTokens(rangeSize *big.Int) *big.Int`: the sum of `Span(rangeSize)` over `TokenRanges`, as a fresh value. It returns 0 for no ranges.
  - `func CompareSegmentStart(a, b Segment) int`: Java `Segment.START_COMPARATOR`. It compares `BaseRange.Start`.

- [ ] **Step 1: Write the failing tests**

```go
func TestSegmentBuilder_BaseRangeDefaultsToFirst(t *testing.T) // WithTokenRanges([(0,10],(20,30]]) → BaseRange == (0,10] (compare with Cmp)
func TestSegmentBuilder_ExplicitBaseRange(t *testing.T) // WithBaseRange((0,30]) wins over TokenRanges[0]
func TestSegmentBuilder_WithTokenRange(t *testing.T) // single range → TokenRanges len 1, BaseRange that range
func TestSegmentBuilder_EmptyFails(t *testing.T) // NewSegmentBuilder().Build() and WithTokenRanges(nil).Build() → error "tokenRanges must not be empty"
func TestSegmentBuilder_CopiesInputs(t *testing.T) // mutate the input slice element and input map after Build → segment unchanged; two Builds from one builder share nothing
func TestSegmentBuilder_EmptyReplicasAreNil(t *testing.T) // no WithReplicas, and WithReplicas(map[string]string{}) → Replicas == nil
func TestSegment_CountTokens(t *testing.T) // ranges (0,20] and (190,10] on ring 200 → 20 + 20 = 40; no ranges → 0
func TestSegment_CountTokensDoesNotMutate(t *testing.T) // after CountTokens, every range's Start and End are unchanged
func TestCompareSegmentStart(t *testing.T) // segments with base starts 5 and 7 → -1; reversed → 1
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'Segment'`
Expected: FAIL to compile, with `undefined: NewSegmentBuilder`.

- [ ] **Step 3: Implement the builder in `segment.go`**

Update the parity table:
- `baseRange` defaults to `tokenRanges[0]`.
- `replicas` was a `ConcurrentHashMap` copy. It is now a cloned map, `nil` when empty.
- `START_COMPARATOR` becomes `CompareSegmentStart`.
- `countTokens` becomes `CountTokens`.
- `Builder` becomes `SegmentBuilder`, and `Build` errors where Java threw `IndexOutOfBoundsException`.
- Java `@JsonDeserialize` is not ported. Segment JSON is not stored; only the token-range list is (Task 3).

- [ ] **Step 4: Run the tests and check they pass**

Run the gate.
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/segment.go go/internal/core/segment_test.go go/internal/core/helpers.go
git commit -m "go/core: add Segment builder and CountTokens (RGO-05)"
```

---

### Task 3: Token-range JSON (storage format)

**Files:**
- Create: `go/internal/core/ring_range_json.go`
- Test: `go/internal/core/ring_range_json_test.go`

**Interfaces:**
- Consumes: `RingRange`, `NewRingRange` and `ParseRingRange` from Task 1.
- Produces (RGO-10's segment DAO calls these for the `repair_segment.token_ranges` column):
  - `func WriteTokenRangesTxt(ranges []RingRange) string`
    - Output is exactly `[` + `{"start":<start>,"end":<end>}` items joined by `,` + `]`, where each token is written with `(*big.Int).String()`.
    - `nil` and empty both give `[]`.
    - Build the text with `strings.Builder`, not `encoding/json`. The output is fixed, and the builder avoids any float path.
  - `func ParseRingRangeList(text string) ([]RingRange, error)`. It matches Java `parseRingRangeList(Optional.of(text))` on every row of the captured table:
    - Decode with a `json.Decoder` that has `UseNumber()` and `DisallowUnknownFields()`, into `[]struct{ Start, End json.RawMessage }`.
    - Accept each token as a JSON integer literal or as a JSON string. Both go through `ParseRingRange`'s base-10 parsing.
    - Reject a token that is missing, `null`, a fraction or exponent, or not numeric.
    - `"null"` gives `(nil, nil)` and `"[]"` gives `(nil, nil)`.
    - The empty string is an error.
    - Trailing content after the first value is ignored, which is Jackson's default.
    - Errors wrap the cause with the prefix `parse token ranges: `.
  - The SQL `NULL` column (Java `Optional.empty()`) belongs to the caller (RGO-10). Note this in the parity table.

- [ ] **Step 1: Write the failing tests**

```go
func TestWriteTokenRangesTxt_JavaGolden(t *testing.T) {
	// table: the four writeTokenRangesTxt rows of the Global Constraints table, byte-for-byte
	// (non-wrapping Murmur3 pair, wrapping, RandomPartitioner > int64, empty → "[]"); also nil → "[]"
}
func TestParseRingRangeList_GoldenRoundTrip(t *testing.T) // each golden string → Parse → Write == the same string byte-for-byte; the RandomPartitioner start keeps all 39 digits
func TestParseRingRangeList_JavaForms(t *testing.T) {
	// `[{"start":"5","end":"10"}]` → [(5,10]] and writes back as `[{"start":5,"end":10}]`
	// `[{"end":10,"start":5}]` → [(5,10]]
	// ` [ {"start" : 5 , "end":10} ] ` → [(5,10]]
	// "null" → nil, nil ; "[]" → nil (len 0), nil
}
func TestParseRingRangeList_Rejects(t *testing.T) {
	// each → non-nil error: "", `[{"start":5}]`, `[{"start":null,"end":3}]`, `[{"start":1.5,"end":3}]`,
	// `[{"start":1e3,"end":3}]`, `[{"start":"abc","end":3}]`, `[{"start":5,"end":10,"wrapping":false}]`, `{"start":5,"end":10}`
}
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'TokenRanges|RingRangeList'`
Expected: FAIL to compile, with `undefined: WriteTokenRangesTxt`.

- [ ] **Step 3: Implement `ring_range_json.go` with its parity table**

The table covers:
- `parseRingRangeList` and `writeTokenRangesTxt`, and the Jackson property order (`start`, `end`).
- `@JsonIgnore isWrapping`, which is never written.
- Unknown properties: rejected, as in Java.
- `parseReplicas` and `writeReplicas`: not ported here. The SQLite DAO uses `SqliteHelper.toJson` for replicas, so they belong to RGO-10.
- Java's logging of parse errors, which becomes a returned error.

- [ ] **Step 4: Run the module gate**

Run: `cd go && make lint test build`
Expected: vet, gofmt and staticcheck are clean, every test passes under `-race`, and the binary builds.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/ring_range_json.go go/internal/core/ring_range_json_test.go
git commit -m "go/core: add byte-identical token-range JSON with Java golden tests (RGO-05)"
```

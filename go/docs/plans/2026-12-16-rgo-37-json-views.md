# RGO-37 JSON view models Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Package `internal/api/view` produces byte-for-byte the JSON Java's Jackson writes for
`RepairRunStatus`, `RepairScheduleStatus`, `ClusterStatus` (with `NodesStatus`), the
`RepairSegment` list of `GET /repair_run/{id}/segments`, and the small map/list bodies, proven
by golden files generated from Java.

**Architecture:** First a Java fixture program serialises fixed inputs with the same
`ObjectMapper` the server uses and writes golden JSON under
`internal/api/view/testdata/javaviews/`. Then each Go view is a struct with explicit JSON
field order and small value types (`isoTime`, `javaDouble`, nullable collections) whose
`MarshalJSON` mimic Jackson. Constructors take `now time.Time` where Java calls
`DateTime.now()`.

**Tech Stack:** Go 1.26 stdlib; `internal/core`; Java 17 + the shaded jar for the fixture
(same approach as `internal/storage/testdata/sqlitecompat`, RGO-12).

**Spec:** `go/docs/tickets/RGO-37-json-views.md` (and any "Note from" sections); README
"Porting rules", "Ported tests"; design spec "Goals" 3 and the must-not-break list.

Java sources: `resources/view/RepairRunStatus.java`, `RepairScheduleStatus.java`,
`ClusterStatus.java`, `NodesStatus.java`; `core/RepairSegment.java`, `core/Segment.java`,
`core/RingRange` (in `core`), `core/RepairRun.java`, `core/RepairSchedule.java`,
`core/RepairUnit.java`; `ReaperApplication.initialize` (the `ObjectMapper` gets
`JavaTimeModule` and `JodaModule` on top of Dropwizard's `Jackson.newObjectMapper()`, and
`run` sets `DateTimeZone.setDefault(UTC)`); resources that build the views
(`ClusterResource.getClusterStatus`, `RepairRunResource`, `RepairScheduleResource`
`getRepairScheduleStatus`); tests `RepairRunStatusTest`, `RepairScheduleStatusTest`,
`NodesStatusTest`, `NodesStatusHttpTest` (already ported in `nodes_status_test.go`).

Merged Go code to read first: `internal/api/view/nodes_status.go` (+ test), `internal/core`
(`RepairRun`, `RepairUnit`, `RepairSchedule`, `RepairSegment`, `Segment`, `RingRange`,
`ring_range_json.go`, `UUID`, the enums' `String`), `internal/api/errors.go` (`writeJSON`:
no HTML escaping), `internal/storage/testdata/sqlitecompat/README.md` and
`SqliteCompatFixture.java` (how a Java fixture is compiled and run).

## Known facts (checked while planning; the goldens are the authority)

- `roundDoubleNicely(x) = Math.round(x * 10000f) / 10000f` divides in **float**, then widens
  to double, so 0.9 should come out as `0.8999999761581421` (the `doubles` golden confirms).
  Java's steps: `x * 10000.0` in double; `Math.round(double)` = `(long) floor(v + 0.5)`; the
  long converted to `float` and divided by `10000f` in float; widened to double. Go:
  `float64(float32(int64(math.Floor(x*10000+0.5))) / float32(10000))`.
- Doubles render as Java's `Double.toString` (`1.0`, `0.75`, `1.0E-5`, `1.0E7`). Implement
  `javaDouble` formatting: shortest repr; plain decimal with at least one fractional digit when
  `1e-3 <= |x| < 1e7`; otherwise `d.dddE<exp>` with no `+`.
- Dates in the status views are strings from `ISODateTimeFormat.dateTimeNoMillis()` in UTC
  (`2015-02-20T15:24:45Z`), or JSON `null` when unset (Jackson writes nulls; Dropwizard's mapper
  does not change that; the goldens confirm).
- `duration`: commons-lang3 `DurationFormatUtils.formatDurationWords(ms, true, false)`
  (`1 minute 0 seconds`, `2 hours 0 minutes 5 seconds`, `1 day 0 hours 0 minutes 1 second`).
  Port that function exactly (leading-zero suppression of days, then hours, then minutes, only
  in that chain; plural fixes with a leading-space marker). Negative durations throw in Java
  (a 500): Go clamps to 0 and records the deviation.
- ETA: `now + (now - start) / segmentsRepaired * (total - segmentsRepaired)` with Java `long`
  integer division; `null` for ERROR/DELETED/ABORTED, no start, or 0 repaired.
- `RepairScheduleStatus` has no `run_history` field (the ticket is out of date); the
  properties are the `@JsonProperty` list in the Java file.
- `RepairSegment` is serialised through its getters (`id`, `runId`, `repairUnitId`,
  `tokenRange`, `failCount`, `state`, `coordinatorHost`, `startTime`, `endTime`, `replicas`,
  `hostID`, plus anything else Jackson picks up); `startToken`/`endToken` are `@JsonIgnore`.
  Joda `DateTime` through `JodaModule` with Dropwizard's defaults: the golden decides whether
  that is an epoch-millis number or a string. `tokenRange` is a `Segment`
  (`baseRange`, `tokenRanges`, `replicas`); big integers as JSON numbers.

## Global Constraints

- **Branch.** `rgo-37-json-views`, created from `go-rewrite`, with this plan committed.
  Commits `go/<area>: ... (RGO-37)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 2: output must equal the goldens **byte for byte** (Java field order, no
  spaces, no HTML escaping), not only JSON-equal. `// Java: <Class>.<member>` markers and a
  `// Java member | Go member | Notes` table at the top of each view file.
- Goldens are the source of truth: if Go and a golden disagree, Go is wrong. Do not hand-edit
  goldens; regenerate them with the fixture.
- No new Go dependency. The fixture uses only what the shaded jar holds (no Mockito).
- Tests: `TestRepairRunStatus_<javaName>`, `TestRepairScheduleStatus_<javaName>`; Go-only end in
  `GoExtra`. `NodesStatusTest` cases parse JMX endpoint-state strings (`NodesStatus(String,
  EndpointStates)`): each becomes `t.Skip("dropped: JMX")` in `nodes_status_test.go`.

## Decisions (builder's calls)

1. **Fixture** `go/internal/api/view/testdata/javaviews/ViewGoldenFixture.java`
   (`package io.cassandrareaper.resources.view;` so package-private members are reachable),
   compiled with `javac -cp <shaded jar>` and run with `java -cp <jar>:<classes> ... <outdir>`;
   a `README.md` beside it gives the exact commands (copy the sqlitecompat README's shape) and
   lists the cases. It sets `DateTimeZone.setDefault(UTC)` and
   `DateTimeUtils.setCurrentMillisFixed(<2026-12-16T10:00:00Z>)` before building anything,
   builds the mapper as the server does
   (`Jackson.newObjectMapper().registerModule(new JavaTimeModule()).registerModule(new JodaModule())`),
   and writes one file per case: `<view>-<case>.json`, the exact `writeValueAsString` output, no
   trailing newline. UUIDs are fixed literals. Cases:
   - `repair_run_status`: `running` (start 1 h 2 min 3 s before now, 10/100 segments, ETA set),
     `not_started` (no dates; `cause`, `owner`, `last_event` null; empty collections),
     `done_long` (start to end 1 day 0 h 0 min 1 s; intensity 1.0), `paused` (pause time set;
     intensity 0.9), `error` (no ETA; intensity 0.12345678), `incremental` (both incremental
     flags true, adaptive true, nodes and datacenters and blacklist non-empty), `null_collections`
     (if the constructor accepts null collections, pass null for each).
   - `repair_schedule_status`: from a `RepairSchedule` + `RepairUnit` through the constructor
     the resource uses: `active` (next activation set, pause null, intensity 0.75), `paused`
     (pause set, adaptive true, percent unrepaired threshold 10, intensity 1.0), and the
     `RepairScheduleStatusTest` data object.
   - `cluster_status`: a `Cluster` with two seed hosts, one run status, one schedule status,
     and a `NodesStatus` from `new NodesStatus(List<GossipInfo>)` with two nodes in two DCs
     (use the existing Go `NodesStatus` tests' inputs so Go can build the same); and one with
     null `jmx_username`, `jmx_password_is_set` false, empty lists, as
     `ClusterResource.getClusterStatus` builds for a cluster without JMX credentials.
   - `repair_segments`: a list of two `RepairSegment`s, one NOT_STARTED (no times, no
     coordinator, no host id) and one DONE (times, coordinator, host id, replicas
     `{"127.0.0.1":"dc1"}`, a token range with two sub-ranges and replicas, tokens beyond
     `Long.MAX_VALUE`).
   - `datacenter_availability`: `ImmutableMap.of("datacenterAvailability", DatacenterAvailability.ALL)`.
   - `cluster_names`: a `Collection<String>` of two names (as `ClusterResource.getClusterList`).
   - `doubles`: a `double[]` of `0.0, 0.1, 0.5, 0.9, 1.0, 1.0E-5, 0.001, 1.0E7, 123456.789`
     and `roundDoubleNicely` of each (two arrays in one object), for the number formatter.
   Commit the fixture, README and goldens in one commit before any Go code.
2. **Value types** (`json_types.go`):
   - `type isoTime struct{ t time.Time; set bool }` → string `2006-01-02T15:04:05Z` in UTC or
     `null`; `UnmarshalJSON` parses the same layout (for the round-trip test).
   - `type javaDouble float64` → Java `Double.toString` text (Known facts).
   - `func roundDoubleNicely(x float64) float64` — exact Java arithmetic.
   - `func formatDurationWords(ms int64) string` — commons-lang3 port with
     `suppressLeading=true, suppressTrailing=false` hard-wired (the only call shape Reaper uses);
     comment the source version (commons-lang3 in the shaded jar).
   - Collections: a nil Go slice must render `null` only where Java had `null`; views store
     `[]string` and the constructors decide (`[]` for empty sets from core objects).
   - UUIDs as lower-case strings; enums by `String()` (names).
3. **View types and constructors** (one file each, Java order of `@JsonProperty`s as the
   goldens show it):
   ```go
   func NewRepairRunStatus(run core.RepairRun, unit core.RepairUnit, segmentsRepaired int, now time.Time) RepairRunStatus
   func NewRepairScheduleStatus(sched core.RepairSchedule, unit core.RepairUnit) RepairScheduleStatus
   func NewClusterStatus(c core.Cluster, jmxUsername *string, jmxPasswordIsSet *bool, runs []RepairRunStatus, schedules []RepairScheduleStatus, nodes NodesStatus) ClusterStatus
   type RepairSegmentJSON struct{ /* Java getter order */ }
   func NewRepairSegmentJSON(seg core.RepairSegment) RepairSegmentJSON
   ```
   Plus a lower-level `newRepairRunStatus(fields…)` mirroring Java's 25-argument constructor so
   the ported `RepairRunStatusTest` cases build views without core objects. `MarshalJSON` on
   each view writes the fields in order with `writeJSON`-compatible encoding (no HTML escaping).
   If `core.Segment`/`RingRange` already marshal as Java does (check `ring_range_json.go` against
   the golden), reuse them; otherwise add view-local types.
4. **Datacenter availability and cluster names** need no type: the golden pins
   `{"datacenterAvailability":"ALL"}` and `["a","b"]`; add a one-line helper only if RGO-38
   needs one (no).

## Review Focus

1. **Intensity values users actually set** (0.5, 0.75, 0.9, 1.0) render exactly as Java's
   float-rounded doubles. Covered by the `doubles` golden and every status golden.
2. **A run with no start time, or RUNNING with 0 segments repaired**: `duration` and
   `estimated_time_of_arrival` are `null` (not absent, not `""`). Golden `not_started` and
   `TestRepairRunStatus_noProgressGoExtra`.
3. **Durations at unit boundaries**: 0 ms → `0 seconds`; 59 999 ms → `59 seconds`; 1 h exactly →
   `1 hour 0 minutes 0 seconds`; 1 day 1 s → `1 day 0 hours 0 minutes 1 second`; 11 s →
   `11 seconds`; 21 min → `21 minutes 0 seconds`. `TestFormatDurationWordsGoExtra`
   (table; values cross-checked against commons-lang3 by adding them to the `doubles`-style
   fixture output as a `durations` golden).
4. **Strings with `<`, `>`, `&`, quotes and non-ASCII** in cluster names, owners and causes are
   written raw like Jackson. Add such an owner/cause to the `running` case.
5. **Token ranges above 2^63** in segments render as plain JSON integers, not floats or strings.
   Golden `repair_segments`.

---

### Task 1: Java fixture and goldens

**Files:** create `go/internal/api/view/testdata/javaviews/ViewGoldenFixture.java`,
`README.md`, the golden `.json` files (including `durations.json` from Review Focus 3).

- [ ] **Step 1:** Write the fixture per Decision 1. Build the jar only if missing
  (`src/server/target/cassandra-reaper-*-SNAPSHOT.jar` exists today).
- [ ] **Step 2:** Compile and run it per the README; check every case file exists and is valid
  JSON (`python3 -m json.tool` or `jq`).
- [ ] **Step 3: Commit** `go/view: add Java golden JSON for the view models (RGO-37)`.

### Task 2: Value types and helpers

**Files:** create `go/internal/api/view/json_types.go`, `json_types_test.go`.

- [ ] **Step 1: Failing tests**: `TestRepairRunStatus_testRoundIntensity`,
  `TestRepairRunStatus_testDateTimeToIso8601`, the `doubles` and `durations` goldens, `isoTime`
  null and round trip.
- [ ] **Step 2: Run** `go test ./internal/api/view/` — FAIL.
- [ ] **Step 3: Implement** Decision 2.
- [ ] **Step 4: Run** — PASS.
- [ ] **Step 5: Commit** `go/view: add Jackson-compatible doubles, dates and durations (RGO-37)`.

### Task 3: Views

**Files:** create `go/internal/api/view/repair_run_status.go`, `repair_schedule_status.go`,
`cluster_status.go`, `repair_segment.go` and tests; modify `nodes_status_test.go` (JMX skips),
`nodes_status.go` only if the `cluster_status` golden shows a mismatch.

- [ ] **Step 1: Failing tests**: one golden test per case file (byte equality, plus a
  `JSONEq`-style message showing the first differing key on failure); the four
  `RepairRunStatusTest` duration cases (with a fixed `now`); `RepairScheduleStatusTest`
  (marshal then unmarshal into `map[string]any`, assert each value); `NodesStatusTest` skips;
  Review Focus 2.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** Decision 3.
- [ ] **Step 4: Run** `go test -race ./internal/api/view/` — PASS.
- [ ] **Step 5: Commit** `go/view: port RepairRunStatus, RepairScheduleStatus, ClusterStatus and segment JSON (RGO-37)`.

### Task 4: Verify and forward notes

- [ ] **Step 1:** `make lint test build` in `go/` passes.
- [ ] **Step 2:** Self-review against the ticket's acceptance criteria and this plan.
- [ ] **Step 3: Forward notes** ("Note from RGO-37"), commit
  `go/docs: forward notes from RGO-37 (RGO-37)`: for RGO-38, 39, 40, which constructor each
  endpoint uses, that `now` comes from the server clock, and any Java quirk the goldens showed
  (intensity digits, date encoding inside segments); for RGO-45, the fixture's location.

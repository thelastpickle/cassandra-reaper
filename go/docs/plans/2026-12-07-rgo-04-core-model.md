# RGO-04 Core Domain Model Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port Reaper's core domain types (`io.cassandrareaper.core`) to `go/internal/core`, with the same fields, defaults, build-time invariants and enum orders as Java, so that the storage, engine and API tickets can use them line by line.

**Architecture:** Each Java immutable becomes a Go struct with exported fields and value semantics. Each Java builder becomes a `XxxBuilder` value type. Its chained `WithX` setters return a modified copy, it records the first precondition failure, and its `Build` returns `(T, error)`. `x.With()` returns a builder seeded from `x`, as Java's `with()` does. Enums are typed ints declared in Java ordinal order, with `String()` returning the Java constant name. Builders copy every slice and map they receive or hand out, so no two values share backing storage.

**Tech Stack:** Go 1.26, standard library only (`math/big`, `crypto/rand`, `time`, `slices`, `errors`), and `testing` with no assertion library.

**Spec:** `go/docs/tickets/RGO-04-core-model.md`. The shared conventions are in `go/docs/tickets/README.md`, and the Java sources are under `src/server/src/main/java/io/cassandrareaper/core/`.

## Global Constraints

- **Branch:** work on `rgo-04-core-model`, created from `go-rewrite` (`git switch -c rgo-04-core-model go-rewrite`). Commit this plan there first. The PR targets `go-rewrite`.
- **Package:** all code is in `go/internal/core` (`package core`). Do not import anything outside the standard library.
- **No JSON tags.** API JSON belongs to RGO-37 and storage JSON to RGO-07.
- **Times:** `time.Time`. Every builder setter that takes a time stores `t.Truncate(time.Millisecond)`. The zero `time.Time` stands for Java `null` (unset), and `IsZero()` replaces `== null`.
- **UUIDs:** the `core.UUID` type from Task 1. The zero UUID stands for Java `null`.
- **Tokens:** `*big.Int`.
- **Sets:** Java `Set<String>` becomes a sorted, deduplicated `[]string`, copied on the way in. A nil or empty input stays empty.
- **Parity tables:** every type file opens with a comment table, `// Java field | Go field | Notes`. It has one row per Java field and one row per dropped or changed member, giving the reason. The acceptance criteria require this table.
- **Test names:** a ported Java `@Test` keeps its name as `Test<JavaClass>_<javaMethod>`, for example `TestCluster_testCreate_0`.
- **Not ported:** `Snapshot`, `DiagEventSubscription`, `JmxCredentials`, `JmxStat`, `ThreadPoolStat`, `DroppedMessages`, `MetricsHistogram`, `Compaction`, `ClusterProperties` (JMX only), `LongCollectionSqlType` / `getRunHistorySql` (the old SQL backend).

## Review Focus

1. **UUID ordering.** `RepairRunService.sortByRunState` sorts by `UUID.compareTo`, which compares the most significant bits and then the least significant bits as **signed** longs. A bytewise comparison puts runs in a different order in the UI (Task 1: `TestUUID_CompareMatchesJavaSignedOrder`).
2. **Aliasing through builders.** If a caller mutates the slice or map it passed to a builder, or the one it got from `With()`, the built value must not change. A shared replicas map would race between segment runners (Task 4: `TestRepairUnit_BuildCopiesSlices`; Task 6: `TestRepairSegment_ReplicasNotAliased`).
3. **UUIDs in path parameters.** These must parse in the forms Java's `UUID.fromString` accepts: upper case, and short groups such as `1-2-3-4-5`. Anything malformed must be rejected rather than half-parsed (Task 1: `TestParseUUID_JavaLenientForms`, `TestParseUUID_Rejects`).
4. **Comparing a run with no end time.** Joda's `DateTimeComparator` treats `null` as *now*, so unfinished runs sort before finished ones (Task 5: `TestRepairRun_CompareUnsetEndTimeIsNow`).
5. **Sub-millisecond times.** A time with nanoseconds has to equal its value after a round trip through SQLite millis, so builders truncate on input (Task 5: `TestRepairRunBuilder_TruncatesToMillis`).

---

## File Structure

```
go/internal/core/
  uuid.go            UUID, ParseUUID, MustParseUUID, String, IsZero, Compare, NewTimeUUID
  errors.go          ReaperError
  enums.go           ClusterState, RunState, SegmentState, ScheduleState, RepairType, RepairParallelism
  cluster.go         Cluster, ClusterBuilder, ToSymbolicName
  node.go            Node
  table.go           Table, NewTable
  repair_unit.go     RepairUnit, RepairUnitBuilder
  repair_run.go      RepairRun, RepairRunBuilder
  segment.go         RingRange, Segment (types only; RGO-05 adds behavior)
  repair_segment.go  RepairSegment, RepairSegmentBuilder
  repair_schedule.go RepairSchedule, RepairScheduleBuilder, EditableRepairSchedule
  metrics.go         PercentRepairedMetric, GenericMetric, CompactionStats
  *_test.go          one per file above
go/docs/tickets/RGO-05-ringrange-segment.md   (Task 6: RingRange moves to internal/core)
```

**Builder conventions (every task):** `NewXxxBuilder(...)` sets the Java defaults. Setters are `func (b XxxBuilder) WithField(v T) XxxBuilder`. A setter whose Java version throws stores the error in `b.err`, but only if no error is stored yet. `Build` first returns `b.err` if it is set, then checks the Java preconditions in Java's order, using the Java messages verbatim (time values are formatted with Go's `%v`). Optional Java fields that `build()` requires (such as `Double intensity`) are held as pointers or set-flags inside the builder.

---

### Task 1: UUID and ReaperError

**Files:**
- Create: `go/internal/core/uuid.go`, `go/internal/core/errors.go`
- Test: `go/internal/core/uuid_test.go`, `go/internal/core/errors_test.go`

**Interfaces:**
- Produces:
  - `type UUID [16]byte`
  - `func ParseUUID(s string) (UUID, error)`
  - `func MustParseUUID(s string) UUID` (panics; for tests and constants)
  - `func (u UUID) String() string` (lower-case canonical form)
  - `func (u UUID) IsZero() bool`
  - `func (u UUID) Compare(o UUID) int` (−1/0/1, Java `UUID.compareTo`)
  - `func NewTimeUUID() UUID` (version-1 UUID, the replacement for the driver's `Uuids.timeBased()`, which the DAOs use for new ids)
  - `type ReaperError struct { Message string; Cause error }`, with `Error() string` (returns `Message`) and `Unwrap() error`
  - `func NewReaperError(message string) *ReaperError`
  - `func WrapReaperError(cause error) *ReaperError` (`Message` = `cause.Error()`)
  - `func NewReaperErrorWithCause(message string, cause error) *ReaperError`

- [ ] **Step 1: Write the failing tests**

```go
func TestParseUUID_Canonical(t *testing.T) // "123e4567-e89b-12d3-a456-426614174000" round-trips through String()
func TestParseUUID_JavaLenientForms(t *testing.T) {
	// input -> String()
	// "123E4567-E89B-12D3-A456-426614174000" -> "123e4567-e89b-12d3-a456-426614174000"
	// "1-2-3-4-5"                            -> "00000001-0002-0003-0004-000000000005"
}
func TestParseUUID_Rejects(t *testing.T) {
	// each must return a non-nil error:
	// "", "123e4567e89b12d3a456426614174000", "1-2-3-4", "1-2-3-4-5-6", "g-2-3-4-5",
	// "1--3-4-5", "123456789-2-3-4-5" (group longer than 8),
	// "123e4567-e89b-12d3-a456-4266141740000" (37 chars), "+1-2-3-4-5"
}
func TestUUID_CompareMatchesJavaSignedOrder(t *testing.T) {
	// MustParseUUID("80000000-0000-0000-0000-000000000000").Compare(MustParseUUID("00000000-0000-0000-0000-000000000000")) == -1
	// MustParseUUID("00000000-0000-0000-8000-000000000000").Compare(MustParseUUID("00000000-0000-0000-0000-000000000001")) == -1
	// x.Compare(x) == 0 ; the reverse of the first case == 1
}
func TestUUID_IsZero(t *testing.T) // UUID{}.IsZero() true; MustParseUUID("1-2-3-4-5").IsZero() false
func TestNewTimeUUID(t *testing.T) {
	// 10_000 calls: all distinct; u[6]>>4 == 1 (version); u[8]&0xC0 == 0x80 (RFC 4122 variant);
	// 60-bit timestamp ((time_hi&0x0FFF)<<48 | time_mid<<32 | time_low) strictly increasing
}
func TestReaperError_Message(t *testing.T) // NewReaperError("boom").Error() == "boom"
func TestReaperError_WrapUsesCauseMessage(t *testing.T) // WrapReaperError(errors.New("io")).Error() == "io"
func TestReaperError_Unwrap(t *testing.T) // cause := errors.New("io"); errors.Is(NewReaperErrorWithCause("ctx", cause), cause); errors.As finds *ReaperError
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/`
Expected: FAIL to compile with `undefined: ParseUUID` and the other new names.

- [ ] **Step 3: Implement `uuid.go` and `errors.go`**

- **`ParseUUID`** accepts a string only if its length is at most 36, it contains exactly 4 `-`, and each of the 5 groups has 1 to 8, 4, 4, 4 or 12 hex digits respectively (either case). This mirrors JDK 11 `UUID.fromString`, except for two things Java tolerates and Go rejects: over-long groups that Java silently masks, and a leading `+` or `-` sign. Note this deviation in the parity table.
- **`Compare`** compares `int64(msb)` and then `int64(lsb)`.
- **`NewTimeUUID`** builds the 60-bit count of 100 ns ticks since 1582-10-15. A package-level mutex holds the last timestamp, so each value is strictly greater than the previous one: if the clock hasn't advanced, the last value is incremented by 1. It uses a random 14-bit clock sequence and a random 48-bit node with the multicast bit set, both drawn once per process from `crypto/rand`.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/uuid.go go/internal/core/uuid_test.go go/internal/core/errors.go go/internal/core/errors_test.go
git commit -m "go/core: add UUID with Java parsing and ordering, ReaperError (RGO-04)"
```

---

### Task 2: Enums in Java ordinal order

**Files:**
- Create: `go/internal/core/enums.go`
- Test: `go/internal/core/enums_test.go`

**Interfaces:**
- Produces typed `int` enums, declared with `iota` in exactly this order, with `String()` returning the Java name (`"Name(n)"` when out of range) and a strict `ParseX(s string) (X, error)` (Java `valueOf`: exact, case-sensitive):
  - `ClusterState`: `ClusterStateUnknown`, `ClusterStateActive`, `ClusterStateUnreachable` → `UNKNOWN`, `ACTIVE`, `UNREACHABLE`
  - `RunState`: `RunStateRunning`, `RunStatePaused`, `RunStateNotStarted`, `RunStateError`, `RunStateDone`, `RunStateAborted`, `RunStateDeleted`, plus `IsActive()` (RUNNING, PAUSED) and `IsTerminated()` (DONE, ERROR, ABORTED, DELETED)
  - `SegmentState`: `SegmentStateNotStarted`, `SegmentStateRunning`, `SegmentStateDone`, `SegmentStateStarted`
  - `ScheduleState`: `ScheduleStateActive`, `ScheduleStatePaused`, `ScheduleStateDeleted`
  - `RepairType`: `RepairTypeSubrangeFull`, `RepairTypeIncremental`, `RepairTypeSubrangeIncremental`, plus `IsIncremental()`, `IsFull()`, `IsSubrange()`, `LowerName() string` (Java `getRepairType()`: `"subrange_full"`, …). `ParseRepairType` upper-cases its input first (Java `fromName`).
  - `RepairParallelism`: `RepairParallelismSequential`, `RepairParallelismParallel`, `RepairParallelismDatacenterAware` → `SEQUENTIAL`, `PARALLEL`, `DATACENTER_AWARE` (recreates `org.apache.cassandra.repair.RepairParallelism`)

- [ ] **Step 1: Write the failing tests**

```go
func TestEnumOrders(t *testing.T) {
	// table of {value int, want int, wantName string}, e.g.
	// {int(RunStateRunning),0,"RUNNING"}, {int(RunStatePaused),1,"PAUSED"}, {int(RunStateNotStarted),2,"NOT_STARTED"},
	// {int(RunStateError),3,"ERROR"}, {int(RunStateDone),4,"DONE"}, {int(RunStateAborted),5,"ABORTED"}, {int(RunStateDeleted),6,"DELETED"},
	// SegmentState NOT_STARTED 0, RUNNING 1, DONE 2, STARTED 3; ScheduleState ACTIVE 0, PAUSED 1, DELETED 2;
	// ClusterState UNKNOWN 0, ACTIVE 1, UNREACHABLE 2; RepairType SUBRANGE_FULL 0, INCREMENTAL 1, SUBRANGE_INCREMENTAL 2;
	// RepairParallelism SEQUENTIAL 0, PARALLEL 1, DATACENTER_AWARE 2 — check both the int and String()
}
func TestRunState_IsActiveIsTerminated(t *testing.T) // all 7 states against the Java definitions; NOT_STARTED is neither
func TestRepairType_Helpers(t *testing.T) // LowerName(): "subrange_full", "incremental", "subrange_incremental"; IsIncremental/IsFull/IsSubrange per Java
func TestParseEnums(t *testing.T) // every String() parses back; ParseRunState("running") errors; ParseRepairType("incremental") == RepairTypeIncremental
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'Enum|RunState|RepairType'`
Expected: FAIL to compile with `undefined: RunStateRunning`.

- [ ] **Step 3: Implement `enums.go`**

Use one unexported `names []string` per enum, shared by `String` and `Parse`.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/enums.go go/internal/core/enums_test.go
git commit -m "go/core: add domain enums in Java ordinal order (RGO-04)"
```

---

### Task 3: Cluster, Node, Table

**Files:**
- Create: `go/internal/core/cluster.go`, `go/internal/core/node.go`, `go/internal/core/table.go`
- Test: `go/internal/core/cluster_test.go`, `go/internal/core/node_table_test.go`

**Interfaces:**
- Consumes: `ClusterState` (Task 2).
- Produces:
  - `type Cluster struct { Name string; Partitioner string /* "" = Optional.empty */; SeedHosts []string; State ClusterState; LastContact time.Time /* date at 00:00 UTC; zero = LocalDate.MIN */ }`
  - `func ToSymbolicName(name string) string`: lower-cases, then removes every rune outside `[a-z0-9_\-.]`
  - `func NewClusterBuilder() ClusterBuilder` (state UNKNOWN, LastContact zero)
  - `func (c Cluster) With() ClusterBuilder`
  - `ClusterBuilder` setters:
    - `WithName(string)`: error if already set
    - `WithPartitioner(string)`: error if already set
    - `WithSeedHosts([]string)`: error if empty
    - `WithState(ClusterState)`
    - `WithLastContact(time.Time)`: truncates to the UTC date
  - `func (b ClusterBuilder) Build() (Cluster, error)`: errors if the name or the seed hosts were never set. The name is stored as `ToSymbolicName(name)`.
  - `func (c Cluster) Compare(o Cluster) int`: by state ordinal, then by name
  - `type Node struct { ClusterName string; Hostname string }` with `String() string` (`hostname@cluster`, or `hostname` when `ClusterName == ""`)
  - `type Table struct { Name string; CompactionStrategy string }`
  - `func NewTable(name, compactionStrategy string) Table` (an empty strategy becomes `"UNKNOWN"`), with `String() string` (`{name=%s, compactionStrategy=%s}`)

- [ ] **Step 1: Write the failing tests, porting `ClusterTest` case by case**

Port all 11 `@Test` methods with the same names and inputs. Drop the `withJmxPort` calls and the `getJmxPort` assertions: JMX is not ported, and the API JSON exposes no `jmx_port`. Then:
- `getPartitioner().isEmpty()` becomes `Partitioner == ""`.
- `LocalDate.MIN` becomes `LastContact.IsZero()`.
- `LocalDate.now()` becomes today's UTC date.
- `testCreate_fail_*` cases assert `Build()` returns a non-nil error.

Add these tests:

```go
func TestCluster_WithNameTwiceFails(t *testing.T) // NewClusterBuilder().WithName("a").WithName("b").WithSeedHosts([]string{"h"}).Build() errors
func TestCluster_NameIsSymbolic(t *testing.T) // WithName("Example2 Cluster") builds Name "example2cluster"
func TestCluster_SeedHostsSortedAndCopied(t *testing.T) // in := []string{"b","a","b"}; build; in[0]="z" → SeedHosts == ["a","b"]
func TestCluster_Compare(t *testing.T) // ACTIVE "b" < UNREACHABLE "a"; same state: "a" < "b"
func TestNode_String(t *testing.T) // {"c","h"} → "h@c"; {"","h"} → "h"
func TestTable_DefaultCompactionStrategy(t *testing.T) // NewTable("t","").CompactionStrategy == "UNKNOWN"; String() == "{name=t, compactionStrategy=UNKNOWN}"
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'Cluster|Node|Table'`
Expected: FAIL to compile with `undefined: NewClusterBuilder`.

- [ ] **Step 3: Implement the three files, each with its parity table**

In the parity tables:
- **`Cluster`:** list `jmxPort`, `jmxCredentials`, `properties` and `DEFAULT_JMX_PORT` as dropped (JMX). Note that RGO-08 keeps the `jmx_*` columns unchanged.
- **`Node`:** `Optional<Cluster>` becomes `ClusterName`, because only the name and the JMX fields were ever read from it.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/cluster.go go/internal/core/node.go go/internal/core/table.go go/internal/core/cluster_test.go go/internal/core/node_table_test.go
git commit -m "go/core: add Cluster, Node and Table; port ClusterTest (RGO-04)"
```

---

### Task 4: RepairUnit

**Files:**
- Create: `go/internal/core/repair_unit.go`
- Test: `go/internal/core/repair_unit_test.go`

**Interfaces:**
- Consumes: `UUID` (Task 1).
- Produces:
  - `type RepairUnit struct { ID UUID; ClusterName, KeyspaceName string; ColumnFamilies []string; IncrementalRepair, SubrangeIncrementalRepair bool; Nodes, Datacenters, BlacklistedTables []string; RepairThreadCount, Timeout int }`
  - `type RepairUnitBuilder struct { ClusterName, KeyspaceName string; ColumnFamilies []string; IncrementalRepair, SubrangeIncrementalRepair *bool; Nodes, Datacenters, BlacklistedTables []string; RepairThreadCount, Timeout *int }`. The fields are exported because Java's builder fields are public and services read them (RGO-21).
  - `func NewRepairUnitBuilder() RepairUnitBuilder`
  - `func (u RepairUnit) With() RepairUnitBuilder`
  - setters `WithClusterName`, `WithKeyspaceName`, `WithColumnFamilies([]string)`, `WithIncrementalRepair(bool)`, `WithSubrangeIncrementalRepair(bool)`, `WithNodes`, `WithDatacenters`, `WithBlacklistedTables`, `WithRepairThreadCount(int)`, `WithTimeout(int)`
  - `func (b RepairUnitBuilder) Build(id UUID) (RepairUnit, error)`: Java's six "… must be called before build(..)" checks, in Java's order. It sets `IncrementalRepair = incremental || subrangeIncremental`.
  - `func (b RepairUnitBuilder) Equal(o RepairUnitBuilder) bool`: Java `Builder.equals`, used by `getRepairUnit(Builder)`. An unset pointer differs from a set `false`/`0`.

- [ ] **Step 1: Write the failing tests**

```go
func TestRepairUnitBuilder_MissingRequired(t *testing.T) {
	// starting from a full builder, unset one field at a time; Build errors with exactly:
	// "clusterName(..) must be called before build(..)", "keyspaceName(..) …", "incrementalRepair(..) …",
	// "subrangeIncrementalRepair(..) …", "repairThreadCount(..) …", "timeout(..) …"
}
func TestRepairUnit_SubrangeIncrementalImpliesIncremental(t *testing.T) // incremental=false, subrange=true → IncrementalRepair true
func TestRepairUnitBuilder_Equal(t *testing.T) // same content, tables in different order → true; one differing field → false; IncrementalRepair unset vs false → false
func TestRepairUnit_BuildCopiesSlices(t *testing.T) // mutate the input slice after Build, and mutate u.With().ColumnFamilies → u.ColumnFamilies unchanged
func TestRepairUnit_WithRoundTrips(t *testing.T) // u.With().Build(u.ID) equals u field for field (reflect.DeepEqual)
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run RepairUnit`
Expected: FAIL to compile with `undefined: NewRepairUnitBuilder`.

- [ ] **Step 3: Implement `repair_unit.go` with its parity table**

`hashCode` is not ported: `Equal` covers its only use. Record that in the table.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/repair_unit.go go/internal/core/repair_unit_test.go
git commit -m "go/core: add RepairUnit and builder equality (RGO-04)"
```

---

### Task 5: RepairRun

**Files:**
- Create: `go/internal/core/repair_run.go`
- Test: `go/internal/core/repair_run_test.go`

**Interfaces:**
- Consumes: `UUID` (Task 1), `RunState` and `RepairParallelism` (Task 2).
- Produces:
  - `type RepairRun struct { ID, RepairUnitID UUID; ClusterName, Cause, Owner string; RunState RunState; CreationTime, StartTime, EndTime, PauseTime time.Time; Intensity float64; LastEvent string; SegmentCount int; RepairParallelism RepairParallelism; Tables []string; AdaptiveSchedule bool }`
  - `func NewRepairRunBuilder(clusterName string, repairUnitID UUID) RepairRunBuilder`. Defaults: `RunStateNotStarted`, `CreationTime = time.Now()` truncated to ms, `Cause = ""`, `Owner = ""`, `LastEvent = "no events"`. Callers that need a fixed time call `WithCreationTime(clock.Now())`.
  - The builder exposes the read-only fields `ClusterName string` and `RepairUnitID UUID` (public in Java).
  - setters:
    - `WithRunState(RunState)`: clears the pause time unless the state is PAUSED
    - `WithCreationTime`, `WithStartTime`, `WithEndTime`, `WithPauseTime` (`time.Time`; zero unsets)
    - `WithIntensity(float64)`
    - `WithCause`, `WithOwner`, `WithLastEvent` (`string`)
    - `WithSegmentCount(int)`
    - `WithRepairParallelism(RepairParallelism)`
    - `WithTables([]string)`
    - `WithAdaptiveSchedule(bool)`
  - `func (r RepairRun) With() RepairRunBuilder`
  - `func (b RepairRunBuilder) Build(id UUID) (RepairRun, error)`. It runs, in Java's order, the four "must be called" checks (repairParallelism, intensity, segmentCount, tables), then the six state/timestamp checks with Java's messages, for example `"startTime only valid when runState is not NOT_STARTED. %v %v"`.
  - `func (r RepairRun) Compare(o RepairRun) int`: Java `compareTo`, by `EndTime` descending, then `StartTime` descending. A zero time compares as `time.Now()` (Joda `DateTimeComparator`).
  - `func (r RepairRun) String() string`: `"RepairRun[<id>] for <clusterName>"`

- [ ] **Step 1: Write the failing tests, porting `RepairRunTest` case by case**

Port all 15 `@Test` methods with their names. They share the base builder `NewRepairRunBuilder("test", NewTimeUUID()).WithRepairParallelism(RepairParallelismDatacenterAware).WithTables([]string{"table1"}).WithIntensity(1.0).WithSegmentCount(10)`. `expected = IllegalStateException` becomes `err != nil`, and the other cases become `err == nil` (plus the state assertion in `testNotStartedWithNoStartTime`). Add these tests:

```go
func TestRepairRunBuilder_MissingRequired(t *testing.T) // each of the four "…(..) must be called before build(..)" messages, verbatim
func TestRepairRunBuilder_Defaults(t *testing.T) // RunState NOT_STARTED, Cause "", Owner "", LastEvent "no events", CreationTime within [before, after] of the call
func TestRepairRunBuilder_RunStateClearsPauseTime(t *testing.T) // PAUSED run with PauseTime → With().WithRunState(RunStateRunning) → built PauseTime.IsZero()
func TestRepairRunBuilder_TruncatesToMillis(t *testing.T) // StartTime 12:00:00.0015 → built StartTime == 12:00:00.001
func TestRepairRun_CompareUnsetEndTimeIsNow(t *testing.T) // run A (no EndTime) vs run B (EndTime = 1h ago): A.Compare(B) == -1
func TestRepairRun_CompareByStartWhenEndEqual(t *testing.T) // equal EndTime: later StartTime sorts first (-1)
func TestRepairRun_WithDoesNotAliasTables(t *testing.T) // r.With().WithTables(...) / mutating the input slice leaves r.Tables unchanged
func TestRepairRun_String(t *testing.T) // "RepairRun[<id>] for test"
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run RepairRun`
Expected: FAIL to compile with `undefined: NewRepairRunBuilder`.

- [ ] **Step 3: Implement `repair_run.go` with its parity table**

`equals`/`hashCode` are not ported: callers compare `ID`s. Record that in the table.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/repair_run.go go/internal/core/repair_run_test.go
git commit -m "go/core: add RepairRun with Java build invariants; port RepairRunTest (RGO-04)"
```

---

### Task 6: Segment types and RepairSegment

**Files:**
- Create: `go/internal/core/segment.go`, `go/internal/core/repair_segment.go`
- Modify: `go/docs/tickets/RGO-05-ringrange-segment.md` (the Scope line naming `internal/service/ring_range.go`)
- Test: `go/internal/core/repair_segment_test.go`

**Interfaces:**
- Consumes: `UUID` (Task 1), `SegmentState` (Task 2).
- Produces:
  - `type RingRange struct { Start, End *big.Int }`: the type only. RGO-05 adds its methods in `internal/core/ring_range.go`, because `Segment` needs it and `core` cannot import `service`.
  - `type Segment struct { BaseRange RingRange; TokenRanges []RingRange; Replicas map[string]string }`: the type only. RGO-05 adds its builder and `countTokens`.
  - `type RepairSegment struct { ID, RunID, RepairUnitID UUID; TokenRange Segment; FailCount int; State SegmentState; CoordinatorHost string; StartTime, EndTime time.Time; Replicas map[string]string; HostID UUID }`
  - `func (s RepairSegment) StartToken() *big.Int` and `EndToken() *big.Int` (from `TokenRange.BaseRange`)
  - `func (s RepairSegment) HasStartTime() bool` and `HasEndTime() bool`
  - `func NewRepairSegmentBuilder(tokenRange Segment, repairUnitID UUID) RepairSegmentBuilder`: state NOT_STARTED, fail count 0, replicas copied from `tokenRange.Replicas`. A zero `repairUnitID` records an error.
  - `func (s RepairSegment) With() RepairSegmentBuilder`
  - `func (s RepairSegment) Reset() RepairSegmentBuilder`: `With()` with state NOT_STARTED and both times cleared
  - setters:
    - `WithRunID(UUID)`
    - `WithRepairUnitID(UUID)`
    - `WithTokenRange(Segment)`
    - `WithFailCount(int)`
    - `WithState(SegmentState)`
    - `WithCoordinatorHost(string)`
    - `WithStartTime(time.Time)`: setting it to zero while an end time is set records `"unsetting startTime only permitted if endTime unset"`
    - `WithEndTime(time.Time)`
    - `WithID(UUID)`
    - `WithReplicas(map[string]string)`
    - `WithHostID(UUID)`
  - `func (b RepairSegmentBuilder) Build() (RepairSegment, error)`: errors if `RunID` is zero. Then it runs Java's three STRICT checks with their messages: `"if endTime is set, so must startTime be set"`, `"endTime can only be set if segment is DONE"`, `"startTime must be set if segment is RUNNING or DONE"`.

- [ ] **Step 1: Write the failing tests**

```go
func TestRepairSegmentBuilder_Defaults(t *testing.T) // State NOT_STARTED, FailCount 0, Replicas equal to the segment's, StartToken()/EndToken() from BaseRange
func TestRepairSegmentBuilder_RequiresRunID(t *testing.T)
func TestRepairSegmentBuilder_RequiresRepairUnitID(t *testing.T)
func TestRepairSegmentBuilder_StrictChecks(t *testing.T) // table: end without start; end with RUNNING; RUNNING without start → each exact message
func TestRepairSegmentBuilder_UnsetStartTimeWithEndTimeFails(t *testing.T)
func TestRepairSegment_Reset(t *testing.T) // DONE segment with both times → Reset().Build(): NOT_STARTED, both times zero, FailCount kept
func TestRepairSegment_ReplicasNotAliased(t *testing.T) // mutating the input map, the segment's Replicas, or With()'s copy never changes another value
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run RepairSegment`
Expected: FAIL to compile with `undefined: NewRepairSegmentBuilder`.

- [ ] **Step 3: Implement `segment.go` and `repair_segment.go`, with parity tables**

In the `RepairSegment` table, record the `reaper.disableSegmentChecks` lenient branch as dropped. It is a JVM system property with no `REAPER_*` equivalent, so Go always runs the strict checks. In `segment.go`, say that RGO-05 owns the behavior.

- [ ] **Step 4: Update RGO-05's ticket**

In `go/docs/tickets/RGO-05-ringrange-segment.md` § Scope, replace `` `internal/service/ring_range.go` (the Java class is in `service`) `` with `` `internal/core/ring_range.go` (the Java class is in `service`, but `core.Segment` needs the type and `core` cannot import `service`; the `RingRange` and `Segment` structs already exist from RGO-04, add their methods and the `Segment` builder) ``.

- [ ] **Step 5: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add go/internal/core/segment.go go/internal/core/repair_segment.go go/internal/core/repair_segment_test.go go/docs/tickets/RGO-05-ringrange-segment.md
git commit -m "go/core: add Segment types and RepairSegment; place RingRange in core (RGO-04)"
```

---

### Task 7: RepairSchedule and EditableRepairSchedule

**Files:**
- Create: `go/internal/core/repair_schedule.go`
- Test: `go/internal/core/repair_schedule_test.go`

**Interfaces:**
- Consumes: `UUID` (Task 1), `ScheduleState` and `RepairParallelism` (Task 2).
- Produces:
  - `type RepairSchedule struct { ID, RepairUnitID UUID; State ScheduleState; DaysBetween int; NextActivation time.Time; RunHistory []UUID; RepairParallelism RepairParallelism; Intensity float64; CreationTime time.Time; Owner string; PauseTime time.Time; SegmentCountPerNode int; Adaptive bool; PercentUnrepairedThreshold int; LastRun UUID }`. `PercentUnrepairedThreshold` is -1 when unset, which is the value Java's getter returns.
  - `func (s RepairSchedule) FollowingActivation() time.Time`: `NextActivation.AddDate(0, 0, DaysBetween)`
  - `func (s RepairSchedule) String() string`: `"RepairSchedule[<id>]"`
  - `func NewRepairScheduleBuilder(repairUnitID UUID) RepairScheduleBuilder`. Defaults: ACTIVE, empty RunHistory, `CreationTime = time.Now()` truncated to ms, `Owner = ""`, `Adaptive = false`, `PercentUnrepairedThreshold = -1`. It exposes `RepairUnitID UUID`.
  - `func (s RepairSchedule) With() RepairScheduleBuilder`
  - setters:
    - `WithState(ScheduleState)`
    - `WithDaysBetween(int)`
    - `WithNextActivation(time.Time)`
    - `WithRunHistory([]UUID)`
    - `WithRepairParallelism(RepairParallelism)`
    - `WithIntensity(float64)`
    - `WithCreationTime(time.Time)`
    - `WithOwner(string)`
    - `WithPauseTime(time.Time)`
    - `WithSegmentCountPerNode(int)`
    - `WithAdaptive(bool)`
    - `WithPercentUnrepairedThreshold(int)`
    - `WithLastRun(UUID)`
  - `func (b RepairScheduleBuilder) Build(id UUID) (RepairSchedule, error)`: Java's five "must be called" checks in order (daysBetween, nextActivation, repairParallelism, intensity, segmentCountPerNode)
  - `type EditableRepairSchedule struct { Owner *string; RepairParallelism *RepairParallelism; Intensity *float64; DaysBetween *int; SegmentCountPerNode *int; PercentUnrepairedThreshold *int; Adaptive *bool }`: the PATCH body type. Its validation is RGO-40.
  - `func (e EditableRepairSchedule) PercentUnrepairedThresholdOrDefault() int` (-1 when nil)

- [ ] **Step 1: Write the failing tests**

```go
func TestEditableRepairSchedule_testEditableValueInheritance(t *testing.T) // Java case: daysBetween 1, intensity 1.0, segmentCountPerNode 2, owner "test", PARALLEL → the four assertions on the built schedule
func TestRepairScheduleBuilder_MissingRequired(t *testing.T) // the five messages verbatim
func TestRepairScheduleBuilder_Defaults(t *testing.T) // ACTIVE, Owner "", Adaptive false, PercentUnrepairedThreshold -1, len(RunHistory)==0
func TestRepairSchedule_FollowingActivation(t *testing.T) // NextActivation 2026-03-01 10:00 UTC, DaysBetween 7 → 2026-03-08 10:00 UTC
func TestRepairSchedule_RunHistoryNotAliased(t *testing.T)
func TestEditableRepairSchedule_PercentUnrepairedThresholdOrDefault(t *testing.T) // nil → -1; ptr(30) → 30
```

- [ ] **Step 2: Run the tests and check they fail**

Run: `cd go && go test ./internal/core/ -run 'RepairSchedule|Editable'`
Expected: FAIL to compile with `undefined: NewRepairScheduleBuilder`.

- [ ] **Step 3: Implement `repair_schedule.go` with its parity table**

In the parity table, record two changes. Java's `RepairSchedule extends EditableRepairSchedule` becomes concrete fields on `RepairSchedule` plus a separate patch type. `getRunHistorySql`/`LongCollectionSqlType` are dropped as old-backend only.

- [ ] **Step 4: Run the tests and check they pass**

Run: `cd go && go test -race ./internal/core/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/repair_schedule.go go/internal/core/repair_schedule_test.go
git commit -m "go/core: add RepairSchedule and EditableRepairSchedule; port EditableRepairScheduleTest (RGO-04)"
```

---

### Task 8: Metric value types

**Files:**
- Create: `go/internal/core/metrics.go`
- Test: `go/internal/core/metrics_test.go`

**Interfaces:**
- Consumes: `UUID` (Task 1).
- Produces:
  - `type PercentRepairedMetric struct { Cluster, Node string; RepairScheduleID UUID; KeyspaceName, TableName string; PercentRepaired int }`
  - `type GenericMetric struct { ClusterName, MetricDomain, MetricType, MetricScope, MetricName, MetricAttribute, Host string; Ts time.Time; Value float64 }`
  - `func (m GenericMetric) MetricFullID() string`: `domain + ":type=" + type + ",scope=" + scope + ",name=" + name`. An empty `MetricScope` is written as `" "`, as Java's builder maps a `null` scope.
  - `type CompactionStats struct { PendingCompactions *int }` (Java `Optional<Integer>`; `activeCompactions` is not ported because the engine never reads it)

- [ ] **Step 1: Write the failing test**

```go
func TestGenericMetric_MetricFullID(t *testing.T) {
	// {Domain "org.apache.cassandra.metrics", Type "ThreadPools", Scope "RepairJobs", Name "PendingTasks"}
	//   → "org.apache.cassandra.metrics:type=ThreadPools,scope=RepairJobs,name=PendingTasks"
	// same with Scope "" → "...:type=ThreadPools,scope= ,name=PendingTasks"
}
```

- [ ] **Step 2: Run the test and check it fails**

Run: `cd go && go test ./internal/core/ -run GenericMetric`
Expected: FAIL to compile with `undefined: GenericMetric`.

- [ ] **Step 3: Implement `metrics.go` with one parity table per type**

In the parity table, record three things:
- builders are replaced by struct literals, because Java's builders validate nothing;
- `GenericMetric.toString` is dropped, since it is only used for logging;
- `Compaction` is dropped.

- [ ] **Step 4: Run the whole module gate**

Run: `cd go && make lint test build`
Expected: vet, gofmt and staticcheck are clean, every test passes under `-race`, and the binary builds.

- [ ] **Step 5: Commit**

```bash
git add go/internal/core/metrics.go go/internal/core/metrics_test.go
git commit -m "go/core: add metric value types (RGO-04)"
```

- [ ] **Step 6: Push and open the PR (only with the user's go-ahead)**

Run `git push -u fork rgo-04-core-model`, then `gh pr create -R adejanovski/cassandra-reaper --base go-rewrite --head rgo-04-core-model`. The PR description lists every intentional deviation from Java:
- JMX fields dropped;
- `Node.ClusterName`;
- the UUID parsing strictness;
- the lenient segment checks dropped;
- `RingRange` moved into `core`;
- the flattened `EditableRepairSchedule`;
- `NewTimeUUID` added here.

Expected: the `Go` CI job is green on the PR.

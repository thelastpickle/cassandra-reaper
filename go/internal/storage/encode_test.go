package storage

import (
	"database/sql"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// Ports of SqliteHelperTest. Java Integer and Long both map to Go int64; Java null maps to nil, a
// zero time.Time or an invalid sql.Null*.

func checkToLong(t *testing.T, in any, want int64) {
	t.Helper()
	got, err := toLong(in)
	if err != nil || !got.Valid || got.Int64 != want {
		t.Errorf("toLong(%v) = %+v, %v; want %d", in, got, err, want)
	}
}

func TestSqliteHelper_testToLongFromInteger(t *testing.T) { checkToLong(t, int64(42), 42) }

func TestSqliteHelper_testToLongFromLong(t *testing.T) { checkToLong(t, int64(123456789), 123456789) }

func TestSqliteHelper_testToLongFromNull(t *testing.T) {
	got, err := toLong(nil)
	if err != nil || got.Valid {
		t.Errorf("toLong(nil) = %+v, %v; want invalid", got, err)
	}
}

func TestSqliteHelper_testToLongFromZero(t *testing.T) { checkToLong(t, int64(0), 0) }

func TestSqliteHelper_testToLongFromNegativeInteger(t *testing.T) { checkToLong(t, int64(-100), -100) }

func TestSqliteHelper_testToLongFromMaxInteger(t *testing.T) {
	checkToLong(t, int64(math.MaxInt32), math.MaxInt32)
}

func TestSqliteHelper_testToLongFromMinInteger(t *testing.T) {
	checkToLong(t, int64(math.MinInt32), math.MinInt32)
}

func TestSqliteHelper_testToLongFromInvalidType(t *testing.T) {
	if _, err := toLong("not a number"); err == nil {
		t.Error("toLong(string) returned no error")
	}
}

func TestSqliteHelper_testToLongFromDouble(t *testing.T) {
	if _, err := toLong(float64(42.5)); err == nil {
		t.Error("toLong(float64) returned no error")
	}
}

func TestSqliteHelper_testToEpochMilliFromDateTime(t *testing.T) {
	now := time.Now()
	if got := timeToMillis(now); got != now.UnixMilli() {
		t.Errorf("timeToMillis(now) = %v, want %d", got, now.UnixMilli())
	}
}

func TestSqliteHelper_testToEpochMilliFromNull(t *testing.T) {
	if got := timeToMillis(time.Time{}); got != nil {
		t.Errorf("timeToMillis(zero) = %v, want nil", got)
	}
}

func TestSqliteHelper_testFromEpochMilliToDateTime(t *testing.T) {
	const ts = int64(1234567890123)
	got := millisToTime(sql.NullInt64{Int64: ts, Valid: true})
	if got.IsZero() || got.UnixMilli() != ts {
		t.Errorf("millisToTime(%d) = %v", ts, got)
	}
}

func TestSqliteHelper_testFromEpochMilliFromNull(t *testing.T) {
	if got := millisToTime(sql.NullInt64{}); !got.IsZero() {
		t.Errorf("millisToTime(NULL) = %v, want zero", got)
	}
}

func TestSqliteHelper_testRoundTripDateTimeConversion(t *testing.T) {
	orig := time.Now()
	ms, ok := timeToMillis(orig).(int64)
	if !ok {
		t.Fatalf("timeToMillis returned %T, want int64", timeToMillis(orig))
	}
	got := millisToTime(sql.NullInt64{Int64: ms, Valid: true})
	if got.IsZero() || got.UnixMilli() != orig.UnixMilli() {
		t.Errorf("round trip = %v, want millis %d", got, orig.UnixMilli())
	}
}

func TestSqliteHelper_testToJsonFromSet(t *testing.T) {
	js := jsonStrings([]string{"item1", "item2", "item3"})
	for _, s := range []string{"item1", "item2", "item3"} {
		if !strings.Contains(js, s) {
			t.Errorf("jsonStrings = %s, missing %s", js, s)
		}
	}
}

func TestSqliteHelper_testToJsonFromEmptySet(t *testing.T) {
	if got := jsonStrings([]string{}); got != "[]" {
		t.Errorf("jsonStrings(empty) = %q, want []", got)
	}
}

func TestSqliteHelper_testToJsonFromNull(t *testing.T) {
	// Java null → null. In Go nil and empty are the same set; both are written as "[]", which is
	// what Java writes for the empty sets its model always holds.
	if got := jsonStrings(nil); got != "[]" {
		t.Errorf("jsonStrings(nil) = %q, want []", got)
	}
}

func valid(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

func TestSqliteHelper_testFromJsonToSet(t *testing.T) {
	got := parseJSONStrings(valid(`["item1","item2","item3"]`))
	if !sameSet(got, []string{"item1", "item2", "item3"}) {
		t.Errorf("parseJSONStrings = %q", got)
	}
}

func TestSqliteHelper_testFromJsonEmptyArray(t *testing.T) {
	if got := parseJSONStrings(valid("[]")); len(got) != 0 {
		t.Errorf("parseJSONStrings([]) = %q, want empty", got)
	}
}

func TestSqliteHelper_testFromJsonNull(t *testing.T) {
	if got := parseJSONStrings(sql.NullString{}); got != nil {
		t.Errorf("parseJSONStrings(NULL) = %q, want nil", got)
	}
}

func TestSqliteHelper_testFromJsonStringCollectionToList(t *testing.T) {
	if got := parseJSONStrings(valid(`["a","b","c"]`)); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("parseJSONStrings = %q", got)
	}
}

func TestSqliteHelper_testFromJsonStringCollectionToSet(t *testing.T) {
	if got := parseJSONStrings(valid(`["x","y","z"]`)); !sameSet(got, []string{"x", "y", "z"}) {
		t.Errorf("parseJSONStrings = %q", got)
	}
}

func TestSqliteHelper_testFromJsonStringCollectionEmpty(t *testing.T) {
	if got := parseJSONStrings(valid("[]")); len(got) != 0 {
		t.Errorf("parseJSONStrings([]) = %q, want empty", got)
	}
}

func TestSqliteHelper_testFromJsonStringCollectionNull(t *testing.T) {
	if got := parseJSONStrings(sql.NullString{}); len(got) != 0 {
		t.Errorf("parseJSONStrings(NULL) = %q, want empty", got)
	}
}

func TestSqliteHelper_testRoundTripJsonConversion(t *testing.T) {
	orig := []string{"test1", "test2", "test3"}
	if got := parseJSONStrings(valid(jsonStrings(orig))); !sameSet(got, orig) {
		t.Errorf("round trip = %q, want %q", got, orig)
	}
}

func TestSqliteHelper_testToJsonWithSpecialCharacters(t *testing.T) {
	js := jsonStrings([]string{"item\"with\"quotes", "item\nwith\nnewlines"})
	if !strings.Contains(js, `\"`) && !strings.Contains(js, `\n`) {
		t.Errorf("jsonStrings = %s, not escaped", js)
	}
}

func TestSqliteHelper_testFromJsonWithUnicodeCharacters(t *testing.T) {
	if got := parseJSONStrings(valid(`["Hello 世界","Привет мир","مرحبا بالعالم"]`)); len(got) != 3 {
		t.Errorf("parseJSONStrings = %q, want 3 items", got)
	}
}

// UuidUtil has no Java test class; these pin its contract.

func TestUuidUtil_roundTrip(t *testing.T) {
	u := core.NewTimeUUID()
	b, ok := uuidToBlob(u).([]byte)
	if !ok || len(b) != 16 {
		t.Fatalf("uuidToBlob = %#v, want 16 bytes", uuidToBlob(u))
	}
	if got := blobToUUID(b); got != u {
		t.Errorf("blobToUUID(uuidToBlob(%v)) = %v", u, got)
	}
	if got := uuidToBlob(core.UUID{}); got != nil {
		t.Errorf("uuidToBlob(zero) = %#v, want nil", got)
	}
	for _, n := range []int{0, 15, 17} {
		if got := blobToUUID(make([]byte, n)); !got.IsZero() {
			t.Errorf("blobToUUID(%d bytes) = %v, want zero", n, got)
		}
	}
	if got := blobToUUID(nil); !got.IsZero() {
		t.Errorf("blobToUUID(nil) = %v, want zero", got)
	}
}

func TestEncode_bools(t *testing.T) {
	if boolToInt(true) != 1 || boolToInt(false) != 0 {
		t.Error("boolToInt")
	}
	for v, want := range map[int64]bool{0: false, 1: true, 2: false, -1: false} {
		if got := intToBool(v); got != want {
			t.Errorf("intToBool(%d) = %v, want %v (Java getInt(..) == 1)", v, got, want)
		}
	}
}

func TestEncode_jsonNilAndInvalid(t *testing.T) {
	if got := jsonStringMap(nil); got != "{}" {
		t.Errorf("jsonStringMap(nil) = %q, want {}", got)
	}
	if got := jsonUUIDs(nil); got != "[]" {
		t.Errorf("jsonUUIDs(nil) = %q, want []", got)
	}
	for _, s := range []sql.NullString{{}, valid(""), valid("not json"), valid(`{"a":1}`)} {
		if got := parseJSONStrings(s); got != nil {
			t.Errorf("parseJSONStrings(%+v) = %q, want nil", s, got)
		}
		if got := parseJSONUUIDs(s); got != nil {
			t.Errorf("parseJSONUUIDs(%+v) = %v, want nil", s, got)
		}
	}
	for _, s := range []sql.NullString{{}, valid(""), valid("not json"), valid("[1]"), valid("{}")} {
		if got := parseJSONStringMap(s); got != nil {
			t.Errorf("parseJSONStringMap(%+v) = %v, want nil", s, got)
		}
	}
	if got := parseJSONUUIDs(valid(`["not-a-uuid"]`)); got != nil {
		t.Errorf("parseJSONUUIDs(bad uuid) = %v, want nil", got)
	}
}

// Enums are stored by their Java name() and read with valueOf. The DAOs use String() and Parse* for
// every core enum, RepairParallelism included: its String() is the Java name, while Name() is
// Cassandra's wire value ("dc_parallel"), which Java's valueOf would reject.
func TestEncode_enumNames(t *testing.T) {
	cases := []struct{ got, want string }{
		{core.ClusterStateActive.String(), "ACTIVE"},
		{core.RunStateRunning.String(), "RUNNING"},
		{core.RunStateNotStarted.String(), "NOT_STARTED"},
		{core.SegmentStateStarted.String(), "STARTED"},
		{core.ScheduleStateActive.String(), "ACTIVE"},
		{core.RepairTypeSubrangeIncremental.String(), "SUBRANGE_INCREMENTAL"},
		{core.RepairParallelismDatacenterAware.String(), "DATACENTER_AWARE"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("stored enum text %q, want Java name %q", c.got, c.want)
		}
	}
	if p, err := core.ParseRepairParallelism("DATACENTER_AWARE"); err != nil || p != core.RepairParallelismDatacenterAware {
		t.Errorf("ParseRepairParallelism(DATACENTER_AWARE) = %v, %v", p, err)
	}
}

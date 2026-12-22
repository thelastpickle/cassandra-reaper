package storage

// Java member                                   | Go member                         | Notes
// UuidUtil.toBytes                              | uuidToBlob                        | Big-endian msb then lsb. The zero UUID (Go's null) is written as NULL; Java never writes UUID(0,0).
// UuidUtil.fromBytes                            | blobToUUID                        | Length != 16 reads as zero (Java null). A 16-byte all-zero BLOB also reads as zero.
// SqliteHelper.toEpochMilli                     | timeToMillis                      | Zero time.Time → NULL.
// SqliteHelper.fromEpochMilli                   | millisToTime                      | NULL and values <= 0 read as zero (Java uses > 0). UTC.
// SqliteHelper.toEpochMilliFromLocalDate        | dateToMillis                      | Also MemoryClusterDao's inline last_contact formula. Zero time.Time is LocalDate.MIN, whose product overflows int64 exactly as Java's long does.
// SqliteHelper.fromEpochMilliToLocalDate        | millisToDate                      | Values <= 0 read as zero (LocalDate.MIN for last_contact). 00:00 UTC of the epoch day.
// SqliteHelper.toLong                           | toLong                            | Java Integer and Long are both int64 in Go; anything else is an error (Java IllegalArgumentException).
// (getInt(..) == 1 / setInt(b ? 1 : 0))         | intToBool, boolToInt              | Any value other than 1 reads as false, as in Java.
// SqliteHelper.toJson(Set/List<String>)         | jsonStrings                       | Jackson text. Written in the order given; core keeps sets sorted, Java wrote HashSet order. Empty → "[]".
// SqliteHelper.fromJsonStringCollection/fromJson | parseJSONStrings                 | NULL, "" or invalid → nil (Java: empty collection or null), invalid logs a Warn. "[]" → nil.
// SqliteHelper.toJson(Map<String,String>)       | jsonStringMap                     | Jackson text, keys sorted (Java wrote the map's iteration order). Empty → "{}".
// SqliteHelper.fromJsonStringMap                | parseJSONStringMap                | NULL, "" or invalid → nil.
// SqliteHelper.toJson(List<UUID>)               | jsonUUIDs                         | run_history: lower-case UUID strings, order preserved.
// SqliteHelper.fromJson(.., List<UUID>)         | parseJSONUUIDs                    | NULL, "" or invalid → nil.
// Jackson WriterBasedJsonGenerator escaping     | writeJacksonString                | encoding/json escapes <>&, U+2028/2029 and uses lower-case hex; Jackson does neither.
// Enum name()/valueOf                           | core String()/Parse*              | No encoder here. RepairParallelism too: its String() is the Java name; Name() is Cassandra's wire value.
// RingRange list JSON (JsonParseUtils)          | core.WriteTokenRangesTxt, core.ParseRingRangeList | RGO-05; not re-implemented here.

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// sqliteHelperLogger is the Java logger name of the code ported from SqliteHelper.
const sqliteHelperLogger = "io.cassandrareaper.storage.sqlite.SqliteHelper"

const millisPerDay = 86400000

// localDateMinEpochDay is java.time.LocalDate.MIN.toEpochDay(). It is a variable so the
// multiplication in dateToMillis wraps at run time, as Java's long arithmetic does.
var localDateMinEpochDay int64 = -365243219162

// uuidToBlob returns the 16-byte BLOB for u, or nil (SQL NULL) for the zero UUID.
//
// Java: UuidUtil.toBytes
func uuidToBlob(u core.UUID) any {
	if u.IsZero() {
		return nil
	}
	return u[:] // u is a copy, so the slice shares nothing with the caller
}

// blobToUUID reads a 16-byte BLOB. Any other length is the zero UUID (Java null).
//
// Java: UuidUtil.fromBytes
func blobToUUID(b []byte) core.UUID {
	var u core.UUID
	if len(b) != 16 {
		return u
	}
	copy(u[:], b) // core.UUID is already msb then lsb, big-endian, like Java's ByteBuffer
	return u
}

// timeToMillis returns t in epoch millis (int64), or nil (SQL NULL) for the zero time.
//
// Java: SqliteHelper.toEpochMilli
func timeToMillis(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixMilli()
}

// millisToTime reads epoch millis. NULL and values <= 0 are absent (zero time), as in Java.
//
// Java: SqliteHelper.fromEpochMilli
func millisToTime(v sql.NullInt64) time.Time {
	if !v.Valid || v.Int64 <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(v.Int64).UTC()
}

// dateToMillis returns the epoch day of d (its calendar date, read in UTC) times 86400000. The
// zero time is LocalDate.MIN, written as Java's overflowed long.
//
// Java: SqliteHelper.toEpochMilliFromLocalDate; MemoryClusterDao.addCluster (last_contact)
func dateToMillis(d time.Time) int64 {
	if d.IsZero() {
		return localDateMinEpochDay * millisPerDay
	}
	y, m, day := d.UTC().Date()
	epochDay := time.Date(y, m, day, 0, 0, 0, 0, time.UTC).Unix() / 86400
	return epochDay * millisPerDay
}

// millisToDate reads a date written by dateToMillis. Values <= 0 are absent (zero time, which is
// LocalDate.MIN for last_contact); others give 00:00 UTC of epoch day m / 86400000.
//
// Java: SqliteHelper.fromEpochMilliToLocalDate; MemoryClusterDao.buildClusterFromResultSet
func millisToDate(m int64) time.Time {
	if m <= 0 {
		return time.Time{}
	}
	return time.Unix(m/millisPerDay*86400, 0).UTC()
}

// toLong converts a value scanned into any. database/sql gives int64 for every SQLite INTEGER.
//
// Java: SqliteHelper.toLong
func toLong(v any) (sql.NullInt64, error) {
	switch x := v.(type) {
	case nil:
		return sql.NullInt64{}, nil
	case int64:
		return sql.NullInt64{Int64: x, Valid: true}, nil
	default:
		return sql.NullInt64{}, fmt.Errorf("cannot convert %T to Long", v)
	}
}

// boolToInt is the 0/1 INTEGER Java writes for a boolean.
func boolToInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// intToBool is Java's getInt(..) == 1.
func intToBool(v int64) bool { return v == 1 }

// jsonStrings writes items as a Jackson JSON array, in the order given. nil and empty give "[]".
//
// Java: SqliteHelper.toJson (Set<String>, List<String>)
func jsonStrings(items []string) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, s := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		writeJacksonString(&b, s)
	}
	b.WriteByte(']')
	return b.String()
}

// parseJSONStrings reads a JSON string array. NULL, "", "[]" and invalid JSON give nil; invalid
// JSON is logged at Warn.
//
// Java: SqliteHelper.fromJsonStringCollection
func parseJSONStrings(s sql.NullString) []string {
	var out []string
	if !parseJSON(s, &out) || len(out) == 0 {
		return nil
	}
	return out
}

// jsonStringMap writes m as a Jackson JSON object with sorted keys. nil and empty give "{}".
//
// Java: SqliteHelper.toJson (Map<String, String>)
func jsonStringMap(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		writeJacksonString(&b, k)
		b.WriteByte(':')
		writeJacksonString(&b, m[k])
	}
	b.WriteByte('}')
	return b.String()
}

// parseJSONStringMap reads a JSON object of strings. NULL, "", "{}" and invalid JSON give nil.
//
// Java: SqliteHelper.fromJsonStringMap
func parseJSONStringMap(s sql.NullString) map[string]string {
	var out map[string]string
	if !parseJSON(s, &out) || len(out) == 0 {
		return nil
	}
	return out
}

// jsonUUIDs writes ids as a JSON array of lower-case UUID strings, in order. nil and empty give "[]".
//
// Java: SqliteHelper.toJson (List<UUID>, run_history)
func jsonUUIDs(ids []core.UUID) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		b.WriteString(id.String())
		b.WriteByte('"')
	}
	b.WriteByte(']')
	return b.String()
}

// parseJSONUUIDs reads a JSON array of UUID strings. NULL, "", "[]", invalid JSON and any invalid
// UUID give nil.
//
// Java: SqliteHelper.fromJson (TypeReference<List<UUID>>)
func parseJSONUUIDs(s sql.NullString) []core.UUID {
	var strs []string
	if !parseJSON(s, &strs) || len(strs) == 0 {
		return nil
	}
	out := make([]core.UUID, len(strs))
	for i, str := range strs {
		u, err := core.ParseUUID(str)
		if err != nil {
			warnDeserialize(s.String, err)
			return nil
		}
		out[i] = u
	}
	return out
}

// parseJSON unmarshals a non-empty column into v. It returns false for NULL, "" and invalid JSON.
//
// Java: SqliteHelper.fromJson
func parseJSON(s sql.NullString, v any) bool {
	if !s.Valid || s.String == "" {
		return false
	}
	if err := json.Unmarshal([]byte(s.String), v); err != nil {
		warnDeserialize(s.String, err)
		return false
	}
	return true
}

func warnDeserialize(text string, err error) {
	logging.For(sqliteHelperLogger).Warn(fmt.Sprintf("Failed to deserialize JSON: %s", text), "error", err)
}

const upperHex = "0123456789ABCDEF"

// writeJacksonString writes s as a JSON string the way Jackson 2's default generator does: '"' and
// '\' escaped, \b \t \n \f \r short forms, other code points below 0x20 as \u00XX with upper-case
// hex, everything else (including '/', DEL, <>&, U+2028/U+2029 and non-ASCII) as raw UTF-8.
// Invalid UTF-8, which a Java string cannot hold, is written as U+FFFD.
func writeJacksonString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); {
		c := s[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(s[i:])
			b.WriteRune(r) // RuneError for invalid input
			i += size
			continue
		}
		switch c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\b':
			b.WriteString(`\b`)
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\f':
			b.WriteString(`\f`)
		case '\r':
			b.WriteString(`\r`)
		default:
			if c < 0x20 {
				b.WriteString(`\u00`)
				b.WriteByte(upperHex[c>>4])
				b.WriteByte(upperHex[c&0xF])
			} else {
				b.WriteByte(c)
			}
		}
		i++
	}
	b.WriteByte('"')
}

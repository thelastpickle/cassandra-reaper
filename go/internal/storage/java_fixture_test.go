package storage

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"maps"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// fixture is testdata/sqlitecompat/fixture.json, generated from Java (see its README).
type fixture struct {
	Schema      []schemaRow `json:"schema"`
	ForeignKeys struct {
		FreshConnection int `json:"fresh_connection"`
		AfterInitialize int `json:"after_initialize"`
	} `json:"foreign_keys"`
	UUIDs []struct {
		UUID string `json:"uuid"`
		Hex  string `json:"hex"`
	} `json:"uuids"`
	JSONStringSets []struct {
		Items []string `json:"items"`
		JSON  string   `json:"json"`
	} `json:"json_string_sets"`
	JSONStringMaps []struct {
		Entries [][2]string `json:"entries"`
		JSON    string      `json:"json"`
	} `json:"json_string_maps"`
	JSONUUIDLists []struct {
		Items []string `json:"items"`
		JSON  string   `json:"json"`
	} `json:"json_uuid_lists"`
	TimestampsRead []struct {
		Millis  int64 `json:"millis"`
		Present bool  `json:"present"`
	} `json:"timestamps_read"`
	LocalDatesWrite []struct {
		Date   string `json:"date"`
		Millis int64  `json:"millis"`
	} `json:"local_dates_write"`
	LocalDatesRead []struct {
		Millis int64  `json:"millis"`
		Date   string `json:"date"`
	} `json:"local_dates_read"`
}

type schemaRow struct {
	Type    string `json:"type"`
	Name    string `json:"name"`
	TblName string `json:"tbl_name"`
	SQL     string `json:"sql"`
}

func loadFixture(t *testing.T) fixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/sqlitecompat/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestMigrate_schemaMatchesJava(t *testing.T) {
	want := loadFixture(t).Schema
	d := openT(t, "")
	rows, err := d.SQL.Query("SELECT type, name, tbl_name, COALESCE(sql, '') FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []schemaRow
	for rows.Next() {
		var r schemaRow
		if err := rows.Scan(&r.Type, &r.Name, &r.TblName, &r.SQL); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("sqlite_master has %d rows, Java has %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("sqlite_master row %d:\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
}

func TestOpen_foreignKeysMatchJava(t *testing.T) {
	want := loadFixture(t).ForeignKeys.AfterInitialize
	d := openT(t, t.TempDir())
	var got int
	if err := d.SQL.QueryRow("PRAGMA foreign_keys").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("PRAGMA foreign_keys = %d, Java after initializeSchema = %d", got, want)
	}
}

func TestEncode_uuidsMatchJava(t *testing.T) {
	for _, c := range loadFixture(t).UUIDs {
		u, err := core.ParseUUID(c.UUID)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := uuidToBlob(u).([]byte)
		if got := hex.EncodeToString(b); got != c.Hex {
			t.Errorf("uuidToBlob(%s) = %s, Java %s", c.UUID, got, c.Hex)
		}
		if back := blobToUUID(b); back != u {
			t.Errorf("blobToUUID(uuidToBlob(%s)) = %v", c.UUID, back)
		}
	}
}

func TestEncode_jsonMatchesJava(t *testing.T) {
	f := loadFixture(t)
	for _, c := range f.JSONStringSets {
		if got := jsonStrings(c.Items); got != c.JSON {
			t.Errorf("jsonStrings(%q) =\n %s\nJava\n %s", c.Items, got, c.JSON)
		}
		if back := parseJSONStrings(valid(c.JSON)); !slices.Equal(back, c.Items) && (len(back) != 0 || len(c.Items) != 0) {
			t.Errorf("parseJSONStrings(%s) = %q, want %q", c.JSON, back, c.Items)
		}
	}
	for _, c := range f.JSONStringMaps {
		m := map[string]string{}
		for _, e := range c.Entries {
			m[e[0]] = e[1]
		}
		if got := jsonStringMap(m); got != c.JSON {
			t.Errorf("jsonStringMap(%q) =\n %s\nJava\n %s", c.Entries, got, c.JSON)
		}
		if back := parseJSONStringMap(valid(c.JSON)); !maps.Equal(back, m) {
			t.Errorf("parseJSONStringMap(%s) = %q, want %q", c.JSON, back, m)
		}
	}
	for _, c := range f.JSONUUIDLists {
		var ids []core.UUID
		for _, s := range c.Items {
			ids = append(ids, core.MustParseUUID(s))
		}
		if got := jsonUUIDs(ids); got != c.JSON {
			t.Errorf("jsonUUIDs(%v) = %s, Java %s", c.Items, got, c.JSON)
		}
		if back := parseJSONUUIDs(valid(c.JSON)); !slices.Equal(back, ids) {
			t.Errorf("parseJSONUUIDs(%s) = %v, want %v", c.JSON, back, ids)
		}
	}
}

func TestEncode_timestampsMatchJava(t *testing.T) {
	for _, c := range loadFixture(t).TimestampsRead {
		got := !millisToTime(sql.NullInt64{Int64: c.Millis, Valid: true}).IsZero()
		if got != c.Present {
			t.Errorf("millisToTime(%d) present = %v, Java %v", c.Millis, got, c.Present)
		}
	}
}

func javaDate(t *testing.T, s string) time.Time {
	t.Helper()
	if s == "MIN" {
		return time.Time{}
	}
	d, err := time.Parse("2006-01-02", s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func goDate(d time.Time) string {
	if d.IsZero() {
		return "MIN"
	}
	return d.Format("2006-01-02")
}

func TestEncode_localDatesMatchJava(t *testing.T) {
	f := loadFixture(t)
	for _, c := range f.LocalDatesWrite {
		if got := dateToMillis(javaDate(t, c.Date)); got != c.Millis {
			t.Errorf("dateToMillis(%s) = %d, Java %d", c.Date, got, c.Millis)
		}
	}
	for _, c := range f.LocalDatesRead {
		if got := goDate(millisToDate(c.Millis)); got != c.Date {
			t.Errorf("millisToDate(%d) = %s, Java %s", c.Millis, got, c.Date)
		}
	}
}

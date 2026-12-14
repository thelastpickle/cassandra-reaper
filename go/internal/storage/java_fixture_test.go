package storage

import (
	"encoding/json"
	"os"
	"testing"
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

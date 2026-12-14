package storage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// daoFixture is testdata/daocompat/fixture.json, generated from Java (see its README).
type daoFixture struct {
	Clusters []struct {
		Name        string   `json:"name"`
		Partitioner *string  `json:"partitioner"`
		SeedHosts   []string `json:"seed_hosts"`
		State       string   `json:"state"`
		LastContact string   `json:"last_contact"`
		JmxPort     int      `json:"jmx_port"`
		JmxUsername *string  `json:"jmx_username"`
		JmxPassword *string  `json:"jmx_password"`
	} `json:"clusters"`
	RepairUnits []struct {
		Case                string   `json:"case"`
		ID                  string   `json:"id"`
		ClusterName         string   `json:"cluster_name"`
		KeyspaceName        string   `json:"keyspace_name"`
		ColumnFamilies      []string `json:"column_families"`
		IncrementalRepair   bool     `json:"incremental_repair"`
		SubrangeIncremental bool     `json:"subrange_incremental"`
		Nodes               []string `json:"nodes"`
		Datacenters         []string `json:"datacenters"`
		BlacklistedTables   []string `json:"blacklisted_tables"`
		RepairThreadCount   int      `json:"repair_thread_count"`
		Timeout             int      `json:"timeout"`
	} `json:"repair_units"`
	ClusterRows    [][]rawCol `json:"cluster_rows"`
	RepairUnitRows [][]rawCol `json:"repair_unit_rows"`
}

// rawCol is one column of a dumped row: its SQLite typeof() and its value (text as a string,
// integer as a number, blob as lower-case hex, null as null).
type rawCol struct {
	Name  string          `json:"name"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
}

func loadDaoFixture(t *testing.T) daoFixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/daocompat/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f daoFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// sqlValue turns a dumped column into a value that SQLite stores with the same type.
func (c rawCol) sqlValue(t *testing.T) any {
	t.Helper()
	switch c.Type {
	case "null":
		return nil
	case "integer":
		var n int64
		if err := json.Unmarshal(c.Value, &n); err != nil {
			t.Fatal(err)
		}
		return n
	case "real":
		var f float64
		if err := json.Unmarshal(c.Value, &f); err != nil {
			t.Fatal(err)
		}
		return f
	case "blob":
		var s string
		if err := json.Unmarshal(c.Value, &s); err != nil {
			t.Fatal(err)
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	case "text":
		var s string
		if err := json.Unmarshal(c.Value, &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	t.Fatalf("unexpected column type %q", c.Type)
	return nil
}

// text is the column as "type:value", for comparisons.
func (c rawCol) text(t *testing.T) string {
	t.Helper()
	v := c.sqlValue(t)
	if b, ok := v.([]byte); ok {
		v = hex.EncodeToString(b)
	}
	return fmt.Sprintf("%s:%v", c.Type, v)
}

func colByName(row []rawCol, name string) rawCol {
	for _, c := range row {
		if c.Name == name {
			return c
		}
	}
	return rawCol{}
}

func insertRawRow(t *testing.T, db *DB, table string, row []rawCol) {
	t.Helper()
	names := make([]string, len(row))
	marks := make([]string, len(row))
	args := make([]any, len(row))
	for i, c := range row {
		names[i], marks[i], args[i] = c.Name, "?", c.sqlValue(t)
	}
	q := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table, strings.Join(names, ", "), strings.Join(marks, ", "))
	if _, err := db.SQL.Exec(q, args...); err != nil {
		t.Fatal(err)
	}
}

// readRawRow dumps the row the way DaoCompatFixture does, with the columns of like, in order.
func readRawRow(t *testing.T, db *DB, table string, like []rawCol, where string, args ...any) []rawCol {
	t.Helper()
	sel := make([]string, 0, 2*len(like))
	for _, c := range like {
		sel = append(sel, "typeof("+c.Name+")", c.Name)
	}
	dest := make([]any, 2*len(like))
	types := make([]string, len(like))
	vals := make([]any, len(like))
	for i := range like {
		dest[2*i], dest[2*i+1] = &types[i], &vals[i]
	}
	q := fmt.Sprintf("SELECT %s FROM %s WHERE %s", strings.Join(sel, ", "), table, where)
	if err := db.SQL.QueryRow(q, args...).Scan(dest...); err != nil {
		t.Fatal(err)
	}
	out := make([]rawCol, len(like))
	for i, c := range like {
		v := vals[i]
		if b, ok := v.([]byte); ok {
			if types[i] == "blob" {
				v = hex.EncodeToString(b)
			} else {
				v = string(b)
			}
		}
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = rawCol{Name: c.Name, Type: types[i], Value: raw}
	}
	return out
}

func loadJavaRows(t *testing.T, db *DB, f daoFixture) {
	t.Helper()
	for _, r := range f.ClusterRows {
		insertRawRow(t, db, "cluster", r)
	}
	for _, r := range f.RepairUnitRows {
		insertRawRow(t, db, "repair_unit", r)
	}
}

// javaLastContact is the date Java's mapRowToCluster reads back for a date written by addCluster.
func javaLastContact(t *testing.T, s string) time.Time {
	t.Helper()
	if s == "MIN" {
		return millisToDate(dateToMillis(time.Time{})) // the overflowed long reads as a real date in Java too
	}
	d, err := time.Parse(time.DateOnly, s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDaoFixture_javaRowsReadBack(t *testing.T) {
	f := loadDaoFixture(t)
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		loadJavaRows(t, db, f)
		clusters, _ := newClusterDAOT(db)
		for _, in := range f.Clusters {
			got, err := clusters.GetCluster(ctx, in.Name)
			if err != nil {
				t.Fatalf("%s: %v", in.Name, err)
			}
			want := core.Cluster{
				Name:        in.Name,
				SeedHosts:   sortedUnique(in.SeedHosts),
				LastContact: javaLastContact(t, in.LastContact),
			}
			if in.Partitioner != nil {
				want.Partitioner = *in.Partitioner
			}
			if want.State, err = core.ParseClusterState(in.State); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: got %+v, want %+v", in.Name, got, want)
			}
		}
		units := NewRepairUnitDAO(db)
		for _, in := range f.RepairUnits {
			id := core.MustParseUUID(in.ID)
			b := core.NewRepairUnitBuilder().
				WithClusterName(in.ClusterName).
				WithKeyspaceName(in.KeyspaceName).
				WithColumnFamilies(in.ColumnFamilies).
				WithIncrementalRepair(in.IncrementalRepair).
				WithSubrangeIncrementalRepair(in.SubrangeIncremental).
				WithNodes(in.Nodes).
				WithDatacenters(in.Datacenters).
				WithBlacklistedTables(in.BlacklistedTables).
				WithRepairThreadCount(in.RepairThreadCount).
				WithTimeout(in.Timeout)
			want, err := b.Build(id)
			if err != nil {
				t.Fatal(err)
			}
			got, err := units.GetRepairUnit(ctx, id)
			if err != nil {
				t.Fatalf("%s: %v", in.Case, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: got %+v, want %+v", in.Case, got, want)
			}
			found, ok, err := units.FindRepairUnit(ctx, b)
			if err != nil || !ok || found.ID != id {
				t.Errorf("%s: FindRepairUnit = %v, %v, %v; want %v", in.Case, found.ID, ok, err, id)
			}
			// Adding the same builder returns the Java unit instead of creating a duplicate.
			added, err := units.AddRepairUnit(ctx, b)
			if err != nil || added.ID != id {
				t.Errorf("%s: AddRepairUnit = %v, %v; want %v", in.Case, added.ID, err, id)
			}
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != len(f.RepairUnits) {
			t.Errorf("repair units = %d, want %d", n, len(f.RepairUnits))
		}
	})
}

// sameJSONSet reports whether two JSON string-array columns hold the same set.
func sameJSONSet(t *testing.T, a, b rawCol) bool {
	t.Helper()
	if a.Type != "text" || b.Type != "text" {
		return a.text(t) == b.text(t)
	}
	var x, y []string
	if err := json.Unmarshal([]byte(a.sqlValue(t).(string)), &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(b.sqlValue(t).(string)), &y); err != nil {
		t.Fatal(err)
	}
	return slices.Equal(sortedUnique(x), sortedUnique(y))
}

func TestDaoFixture_goWritesMatchJava(t *testing.T) {
	f := loadDaoFixture(t)
	javaCluster := func(name string) []rawCol {
		for _, r := range f.ClusterRows {
			if colByName(r, "name").sqlValue(t) == name {
				return r
			}
		}
		t.Fatalf("no Java row for %s", name)
		return nil
	}
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		clusters, _ := newClusterDAOT(db)
		for _, in := range f.Clusters {
			want := javaCluster(in.Name)
			if in.JmxUsername != nil {
				// Go cannot write credentials; it must keep Java's when it updates the row.
				insertRawRow(t, db, "cluster", want)
			}
			b := core.NewClusterBuilder().WithName(in.Name).WithSeedHosts(in.SeedHosts).
				WithLastContact(javaLastContactWrite(t, in.LastContact))
			if in.Partitioner != nil {
				b = b.WithPartitioner(*in.Partitioner)
			}
			st, err := core.ParseClusterState(in.State)
			if err != nil {
				t.Fatal(err)
			}
			c, err := b.WithState(st).Build()
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := clusters.AddCluster(ctx, c); err != nil || !ok {
				t.Fatalf("%s: AddCluster = %v, %v", in.Name, ok, err)
			}
			got := readRawRow(t, db, "cluster", want, "name = ?", in.Name)
			for i, w := range want {
				g := got[i]
				if w.Name == "seed_hosts" {
					if !sameJSONSet(t, g, w) {
						t.Errorf("%s.seed_hosts: Go %s, Java %s", in.Name, g.text(t), w.text(t))
					}
					if slices.IsSorted(in.SeedHosts) && g.text(t) != w.text(t) {
						t.Errorf("%s.seed_hosts text: Go %s, Java %s", in.Name, g.text(t), w.text(t))
					}
					continue
				}
				if g.text(t) != w.text(t) {
					t.Errorf("%s.%s: Go %s, Java %s", in.Name, w.Name, g.text(t), w.text(t))
				}
			}
		}

		units := NewRepairUnitDAO(db)
		for i, in := range f.RepairUnits {
			want := f.RepairUnitRows[i]
			u, err := units.AddRepairUnit(ctx, core.NewRepairUnitBuilder().
				WithClusterName(in.ClusterName).
				WithKeyspaceName(in.KeyspaceName).
				WithColumnFamilies(in.ColumnFamilies).
				WithIncrementalRepair(in.IncrementalRepair).
				WithSubrangeIncrementalRepair(in.SubrangeIncremental).
				WithNodes(in.Nodes).
				WithDatacenters(in.Datacenters).
				WithBlacklistedTables(in.BlacklistedTables).
				WithRepairThreadCount(in.RepairThreadCount).
				WithTimeout(in.Timeout))
			if err != nil {
				t.Fatal(err)
			}
			got := readRawRow(t, db, "repair_unit", want, "id = ?", uuidToBlob(u.ID))
			for j, w := range want {
				g := got[j]
				switch w.Name {
				case "id":
					if g.Type != "blob" || len(g.sqlValue(t).([]byte)) != 16 {
						t.Errorf("%s.id: Go %s", in.Case, g.text(t))
					}
				case "column_families", "nodes", "datacenters", "blacklisted_tables":
					if !sameJSONSet(t, g, w) {
						t.Errorf("%s.%s: Go %s, Java %s", in.Case, w.Name, g.text(t), w.text(t))
					}
				default:
					if g.text(t) != w.text(t) {
						t.Errorf("%s.%s: Go %s, Java %s", in.Case, w.Name, g.text(t), w.text(t))
					}
				}
			}
		}
	})
}

// javaLastContactWrite is the Go LastContact for a fixture input date: MIN is the zero time.
func javaLastContactWrite(t *testing.T, s string) time.Time {
	t.Helper()
	if s == "MIN" {
		return time.Time{}
	}
	return javaLastContact(t, s)
}

func TestDaoFixture_defaultPropertiesConstant(t *testing.T) {
	f := loadDaoFixture(t)
	for _, r := range f.ClusterRows {
		if colByName(r, "name").sqlValue(t) != "plain" {
			continue
		}
		if got := colByName(r, "properties").sqlValue(t); got != defaultClusterPropertiesJSON {
			t.Errorf("Java properties = %v, defaultClusterPropertiesJSON = %s", got, defaultClusterPropertiesJSON)
		}
		return
	}
	t.Fatal("no plain cluster row in the fixture")
}

package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func unitBuilder() core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().
		WithClusterName("c1").
		WithKeyspaceName("ks").
		WithColumnFamilies([]string{"t2", "t1"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithNodes([]string{"n1", "n2"}).
		WithDatacenters([]string{"dc1"}).
		WithBlacklistedTables([]string{"bt"}).
		WithRepairThreadCount(2).
		WithTimeout(30)
}

func mustAddUnit(t *testing.T, d *SQLRepairUnitDAO, b core.RepairUnitBuilder) core.RepairUnit {
	t.Helper()
	u, err := d.AddRepairUnit(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func countRows(t *testing.T, db *DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.SQL.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRepairUnitDAO_addAndGet(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		for _, b := range []core.RepairUnitBuilder{
			unitBuilder(),
			unitBuilder().WithKeyspaceName("ks2").WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true).
				WithRepairThreadCount(4).WithTimeout(60),
			core.NewRepairUnitBuilder().WithClusterName("c1").WithKeyspaceName("empty").
				WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).
				WithRepairThreadCount(0).WithTimeout(0),
		} {
			added := mustAddUnit(t, d, b)
			if added.ID.IsZero() {
				t.Fatal("zero id")
			}
			want, err := b.Build(added.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(added, want) {
				t.Errorf("added = %+v, want %+v", added, want)
			}
			got, err := d.GetRepairUnit(ctx, added.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got = %+v, want %+v", got, want)
			}
		}
		var cf, nodes, dcs, bl string
		if err := db.SQL.QueryRow("SELECT column_families, nodes, datacenters, blacklisted_tables FROM repair_unit WHERE keyspace_name = 'empty'").
			Scan(&cf, &nodes, &dcs, &bl); err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{cf, nodes, dcs, bl} {
			if s != "[]" {
				t.Errorf("empty set stored as %q, want []", s)
			}
		}
		if err := db.SQL.QueryRow("SELECT column_families, nodes FROM repair_unit WHERE keyspace_name = 'ks'").Scan(&cf, &nodes); err != nil {
			t.Fatal(err)
		}
		if cf != `["t1","t2"]` || nodes != `["n1","n2"]` {
			t.Errorf("stored sets = %s %s", cf, nodes)
		}
	})
}

func TestRepairUnitDAO_addReturnsExisting(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d := NewRepairUnitDAO(db)
		a := mustAddUnit(t, d, unitBuilder())
		b := mustAddUnit(t, d, unitBuilder().WithColumnFamilies([]string{"t1", "t2", "t1"}))
		if a.ID != b.ID {
			t.Errorf("ids differ: %v %v", a.ID, b.ID)
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 1 {
			t.Errorf("rows = %d, want 1", n)
		}
	})
}

func TestRepairUnitDAO_addCreatesNewWhenFlagsDiffer(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		a := mustAddUnit(t, d, unitBuilder())
		b := mustAddUnit(t, d, unitBuilder().WithIncrementalRepair(true))
		if a.ID == b.ID {
			t.Fatal("same id for different incremental flag")
		}
		c := mustAddUnit(t, d, unitBuilder().WithSubrangeIncrementalRepair(true))
		if c.ID == a.ID || c.ID == b.ID {
			t.Fatal("same id for different subrange flag")
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 3 {
			t.Errorf("rows = %d, want 3", n)
		}
		found, ok, err := d.FindRepairUnit(ctx, unitBuilder().WithIncrementalRepair(true))
		if err != nil || !ok {
			t.Fatalf("find: %v %v", ok, err)
		}
		if found.ID != a.ID {
			t.Errorf("find returned %v, want first by rowid %v", found.ID, a.ID)
		}
	})
}

func TestRepairUnitDAO_findMatchingRules(t *testing.T) {
	cases := []struct {
		name  string
		b     core.RepairUnitBuilder
		match bool
	}{
		{"same", unitBuilder(), true},
		{"sets reordered", unitBuilder().WithColumnFamilies([]string{"t1", "t2"}).WithNodes([]string{"n2", "n1"}), true},
		{"sets with duplicates", func() core.RepairUnitBuilder {
			b := unitBuilder()
			b.ColumnFamilies = []string{"t2", "t1", "t2"} // bypass the builder's dedup
			b.Nodes = []string{"n2", "n1", "n1"}
			return b
		}(), true},
		{"other column families", unitBuilder().WithColumnFamilies([]string{"t1"}), false},
		{"other nodes", unitBuilder().WithNodes([]string{"n1"}), false},
		{"other datacenters", unitBuilder().WithDatacenters([]string{"dc2"}), false},
		{"other keyspace", unitBuilder().WithKeyspaceName("ks2"), false},
		{"other cluster", unitBuilder().WithClusterName("c2"), false},
		{"other blacklisted tables", unitBuilder().WithBlacklistedTables([]string{"x"}), true},
		{"other thread count", unitBuilder().WithRepairThreadCount(7), true},
		{"other timeout", unitBuilder().WithTimeout(99), true},
		{"other incremental flags", unitBuilder().WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true), true},
	}
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		stored := mustAddUnit(t, d, unitBuilder())
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, ok, err := d.FindRepairUnit(ctx, tc.b)
				if err != nil {
					t.Fatal(err)
				}
				if ok != tc.match {
					t.Fatalf("found = %v, want %v", ok, tc.match)
				}
				if ok && got.ID != stored.ID {
					t.Errorf("found %v, want %v", got.ID, stored.ID)
				}
			})
		}
	})
}

func TestRepairUnitDAO_findMatchesUnsortedJavaJSON(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		id := core.NewTimeUUID()
		if _, err := db.SQL.Exec(`INSERT INTO repair_unit (id, cluster_name, keyspace_name, column_families,
			incremental_repair, subrange_incremental, nodes, datacenters, blacklisted_tables, repair_thread_count, timeout)
			VALUES (?, 'c1', 'ks', '["b","a"]', 0, 0, '["n2","n1"]', '[]', '[]', 1, 30)`, uuidToBlob(id)); err != nil {
			t.Fatal(err)
		}
		b := unitBuilder().WithColumnFamilies([]string{"a", "b"}).WithNodes([]string{"n1", "n2"}).WithDatacenters(nil)
		got, ok, err := d.FindRepairUnit(ctx, b)
		if err != nil || !ok {
			t.Fatalf("find: %v %v", ok, err)
		}
		if got.ID != id || !reflect.DeepEqual(got.ColumnFamilies, []string{"a", "b"}) {
			t.Errorf("got %+v", got)
		}
		added := mustAddUnit(t, d, b)
		if added.ID != id {
			t.Errorf("AddRepairUnit created %v instead of returning %v", added.ID, id)
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 1 {
			t.Errorf("rows = %d, want 1", n)
		}
	})
}

func TestRepairUnitDAO_getMissing(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		id := core.MustParseUUID("00000000-0000-0000-0000-000000000042")
		_, err := NewRepairUnitDAO(db).GetRepairUnit(context.Background(), id)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		if err.Error() != "No repair unit found with id: 00000000-0000-0000-0000-000000000042" {
			t.Errorf("message = %q", err.Error())
		}
		var nf NotFoundError
		if !errors.As(err, &nf) {
			t.Errorf("err is not a NotFoundError")
		}
	})
}

// UpdateRepairUnit runs Java's INSERT OR REPLACE on a unit that runs, schedules and segments
// reference, with foreign_keys on. SQLite deletes and re-inserts the parent row within one
// statement; the foreign keys are checked at the end of the statement, so it succeeds and the
// children stay. Java runs the same statement and gets the same result.
func TestRepairUnitDAO_updateWithReferencingRows(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		u := mustAddUnit(t, d, unitBuilder())
		runID, schedID, segID := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
		for _, q := range []struct {
			sql  string
			args []any
		}{
			{`INSERT INTO repair_run (id, cluster_name, repair_unit_id, state, intensity, segment_count, repair_parallelism, adaptive_schedule)
				VALUES (?, 'c1', ?, 'RUNNING', 0.5, 10, 'PARALLEL', 0)`, []any{uuidToBlob(runID), uuidToBlob(u.ID)}},
			{`INSERT INTO repair_schedule (id, repair_unit_id, state, intensity, repair_parallelism, adaptive)
				VALUES (?, ?, 'ACTIVE', 0.5, 'PARALLEL', 0)`, []any{uuidToBlob(schedID), uuidToBlob(u.ID)}},
			{`INSERT INTO repair_segment (id, run_id, repair_unit_id, state) VALUES (?, ?, ?, 'NOT_STARTED')`,
				[]any{uuidToBlob(segID), uuidToBlob(runID), uuidToBlob(u.ID)}},
		} {
			if _, err := db.SQL.Exec(q.sql, q.args...); err != nil {
				t.Fatal(err)
			}
		}
		updated := u
		updated.Timeout = 99
		if err := d.UpdateRepairUnit(ctx, updated); err != nil {
			t.Fatalf("UpdateRepairUnit: %v", err)
		}
		got, err := d.GetRepairUnit(ctx, u.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, updated) {
			t.Errorf("got %+v, want %+v", got, updated)
		}
		for _, table := range []string{"repair_run", "repair_schedule", "repair_segment"} {
			if n := countRows(t, db, "SELECT count(*) FROM "+table+" WHERE repair_unit_id = ?", uuidToBlob(u.ID)); n != 1 {
				t.Errorf("%s rows = %d, want 1", table, n)
			}
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 1 {
			t.Errorf("units = %d, want 1", n)
		}
	})
}

func TestRepairUnitDAO_forClusterAndDelete(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d := NewRepairUnitDAO(db)
		a := mustAddUnit(t, d, unitBuilder())
		b := mustAddUnit(t, d, unitBuilder().WithKeyspaceName("ks2"))
		mustAddUnit(t, d, unitBuilder().WithClusterName("c2"))
		units, err := d.GetRepairUnitsForCluster(ctx, "c1")
		if err != nil {
			t.Fatal(err)
		}
		if len(units) != 2 || units[0].ID != a.ID || units[1].ID != b.ID {
			t.Fatalf("units = %+v", units)
		}
		if err := d.DeleteRepairUnit(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := d.GetRepairUnit(ctx, a.ID); !errors.Is(err, ErrNotFound) {
			t.Errorf("after delete err = %v", err)
		}
		units, err = d.GetRepairUnitsForCluster(ctx, "c1")
		if err != nil || len(units) != 1 || units[0].ID != b.ID {
			t.Errorf("after delete units = %+v, %v", units, err)
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 2 {
			t.Errorf("rows = %d, want 2", n)
		}
	})
}

// NULL repair_thread_count and timeout read as 0, as JDBC getInt does.
func TestRepairUnitDAO_nullIntsReadAsZero(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		id := core.NewTimeUUID()
		if _, err := db.SQL.Exec(`INSERT INTO repair_unit (id, cluster_name, keyspace_name, incremental_repair, subrange_incremental)
			VALUES (?, 'c1', 'ks', 1, 0)`, uuidToBlob(id)); err != nil {
			t.Fatal(err)
		}
		got, err := NewRepairUnitDAO(db).GetRepairUnit(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if got.RepairThreadCount != 0 || got.Timeout != 0 || !got.IncrementalRepair || got.ColumnFamilies != nil {
			t.Errorf("got %+v", got)
		}
	})
}

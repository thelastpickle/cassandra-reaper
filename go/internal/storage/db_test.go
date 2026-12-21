package storage

import (
	"context"
	"database/sql/driver"
	"os"
	"path/filepath"
	"testing"
)

func openT(t *testing.T, dir string) *DB {
	t.Helper()
	d, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func TestOpen_inMemoryIsPrivate(t *testing.T) {
	a := openT(t, "")
	b := openT(t, "")
	if a.Path != "" || b.Path != "" {
		t.Errorf("in-memory Path = %q, %q; want empty", a.Path, b.Path)
	}
	if _, err := a.SQL.Exec("INSERT INTO cluster (name) VALUES ('c1')"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.SQL.QueryRow("SELECT count(*) FROM cluster").Scan(&n); err != nil || n != 1 {
		t.Fatalf("count through a = %d, %v; want 1", n, err)
	}
	if err := b.SQL.QueryRow("SELECT count(*) FROM cluster").Scan(&n); err != nil || n != 0 {
		t.Errorf("count through b = %d, %v; want 0 (databases must be private)", n, err)
	}
}

func TestOpen_createsDirectoryAndFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	d := openT(t, dir)
	if !filepath.IsAbs(d.Path) || filepath.Base(d.Path) != "reaper.db" {
		t.Errorf("Path = %q, want an absolute path ending in reaper.db", d.Path)
	}
	if _, err := os.Stat(filepath.Join(dir, "reaper.db")); err != nil {
		t.Errorf("reaper.db not created: %v", err)
	}
}

func TestOpen_existingDatabaseIsNoOp(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	first := versionRows(t, d.SQL)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2 := openT(t, dir)
	again := versionRows(t, d2.SQL)
	if len(first) != 1 || len(again) != 1 || again[0] != first[0] {
		t.Errorf("schema_version after reopen = %v, want %v unchanged", again, first)
	}
}

func TestOpen_emptyFileCreatesSchema(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "reaper.db"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	d := openT(t, dir)
	v, err := currentVersion(context.Background(), d.SQL)
	if err != nil || v != 1 {
		t.Errorf("currentVersion = %d, %v; want 1", v, err)
	}
}

func TestOpen_foreignKeysEnforced(t *testing.T) {
	ctx := context.Background()
	d := openT(t, t.TempDir())
	var fk int
	if err := d.SQL.QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("PRAGMA foreign_keys = %d, %v; want 1", fk, err)
	}
	unit, run, seg := []byte("uuuuuuuuuuuuuuuu"), []byte("rrrrrrrrrrrrrrrr"), []byte("ssssssssssssssss")
	if _, err := d.SQL.Exec(`INSERT INTO repair_segment (id, run_id, repair_unit_id, state) VALUES (?, ?, ?, 'NOT_STARTED')`,
		seg, []byte("xxxxxxxxxxxxxxxx"), unit); err == nil {
		t.Error("inserting a segment with an unknown run_id succeeded, want a foreign key error")
	}
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.SQL.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(`INSERT INTO repair_unit (id, cluster_name, keyspace_name, incremental_repair, subrange_incremental) VALUES (?, 'c', 'k', 0, 0)`, unit)
	mustExec(`INSERT INTO repair_run (id, cluster_name, repair_unit_id, state, intensity, segment_count, repair_parallelism, adaptive_schedule)
		VALUES (?, 'c', ?, 'RUNNING', 0.5, 1, 'PARALLEL', 0)`, run, unit)
	mustExec(`INSERT INTO repair_segment (id, run_id, repair_unit_id, state) VALUES (?, ?, ?, 'NOT_STARTED')`, seg, run, unit)
	mustExec(`DELETE FROM repair_run WHERE id = ?`, run)
	var n int
	if err := d.SQL.QueryRow("SELECT count(*) FROM repair_segment").Scan(&n); err != nil || n != 0 {
		t.Errorf("segments after deleting their run = %d, %v; want 0 (cascade)", n, err)
	}

	// Discard the single pooled connection (ErrBadConn from Raw closes it) and check that the
	// replacement connection has foreign keys on too.
	conn, err := d.SQL.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
	if s := d.SQL.Stats(); s.OpenConnections != 0 {
		t.Fatalf("open connections after discard = %d, want 0", s.OpenConnections)
	}
	conn, err = d.SQL.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() //nolint:errcheck // only read from
	if err := conn.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&fk); err != nil || fk != 1 {
		t.Errorf("PRAGMA foreign_keys on a new connection = %d, %v; want 1", fk, err)
	}
}

// Java opens "jdbc:sqlite:" + path, a plain path. URI characters in the directory must not
// change which file is opened.
func TestOpen_pathWithURICharacters(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a #b %41 c")
	openT(t, dir)
	if _, err := os.Stat(filepath.Join(dir, "reaper.db")); err != nil {
		t.Errorf("reaper.db not created in %q: %v", dir, err)
	}
}

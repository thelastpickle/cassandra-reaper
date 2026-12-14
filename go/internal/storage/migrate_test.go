package storage

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"
)

const (
	javaMigrationsDir = "../../../src/server/src/main/resources/db/sqlite"
	javaMigrationMgr  = "../../../src/server/src/main/java/io/cassandrareaper/storage/sqlite/SqliteMigrationManager.java"
)

func embeddedMigrationNames(t *testing.T) []string {
	t.Helper()
	names, err := fs.Glob(migrationsFS, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for i, n := range names {
		names[i] = filepath.Base(n)
	}
	slices.Sort(names)
	return names
}

func TestMigrations_matchJavaCopy(t *testing.T) {
	javaPaths, err := filepath.Glob(filepath.Join(javaMigrationsDir, "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	var javaNames []string
	for _, p := range javaPaths {
		javaNames = append(javaNames, filepath.Base(p))
	}
	slices.Sort(javaNames)
	goNames := embeddedMigrationNames(t)
	const fix = "re-copy them: cp src/server/src/main/resources/db/sqlite/*.sql go/internal/storage/migrations/"
	if !slices.Equal(goNames, javaNames) {
		t.Fatalf("embedded migrations %v differ from Java's %v; %s", goNames, javaNames, fix)
	}
	for _, n := range goNames {
		want, err := os.ReadFile(filepath.Join(javaMigrationsDir, n))
		if err != nil {
			t.Fatal(err)
		}
		got, err := migrationsFS.ReadFile("migrations/" + n)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("migrations/%s differs from the Java original; %s", n, fix)
		}
	}
}

func TestLatestVersion_matchesFilesAndJava(t *testing.T) {
	var want []string
	for v := 1; v <= LatestVersion; v++ {
		want = append(want, fmt.Sprintf("%03d_init_schema.sql", v))
	}
	if got := embeddedMigrationNames(t); !slices.Equal(got, want) {
		t.Errorf("embedded migrations = %v, want %v (contiguous up to LatestVersion=%d)", got, want, LatestVersion)
	}
	src, err := os.ReadFile(javaMigrationMgr)
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`LATEST_VERSION = (\d+);`).FindSubmatch(src)
	if m == nil {
		t.Fatal("LATEST_VERSION not found in SqliteMigrationManager.java")
	}
	javaLatest, _ := strconv.Atoi(string(m[1]))
	if javaLatest != LatestVersion {
		t.Errorf("LatestVersion = %d, Java LATEST_VERSION = %d", LatestVersion, javaLatest)
	}
}

func TestSplitStatements(t *testing.T) {
	in := "-- c\nCREATE TABLE a (x INT, -- inline\n y INT);\n\n-- only comment\n;CREATE INDEX i ON a(x);\n"
	want := []string{"CREATE TABLE a (x INT, -- inline\n y INT)", "CREATE INDEX i ON a(x)"}
	if got := splitStatements(in); !slices.Equal(got, want) {
		t.Errorf("splitStatements = %q, want %q", got, want)
	}
}

// rawMemDB opens a private in-memory database without migrating it.
func rawMemDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", memoryDSN)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type versionRow struct {
	version   int
	appliedAt int64
}

func versionRows(t *testing.T, db *sql.DB) []versionRow {
	t.Helper()
	rows, err := db.Query("SELECT version, applied_at FROM schema_version ORDER BY version")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []versionRow
	for rows.Next() {
		var r versionRow
		if err := rows.Scan(&r.version, &r.appliedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func tableNames(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

var schemaTables = []string{"cluster", "diag_event_subscription", "repair_run", "repair_schedule", "repair_segment", "repair_unit", "schema_version"}

func TestMigrate_freshThenNoOp(t *testing.T) {
	ctx := context.Background()
	db := rawMemDB(t)
	before := time.Now()
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	after := time.Now()
	if got := tableNames(t, db); !slices.Equal(got, schemaTables) {
		t.Errorf("tables = %v, want %v", got, schemaTables)
	}
	rows := versionRows(t, db)
	if len(rows) != 1 || rows[0].version != 1 {
		t.Fatalf("schema_version rows = %v, want one row for version 1", rows)
	}
	if rows[0].appliedAt < before.UnixMilli() || rows[0].appliedAt > after.UnixMilli() {
		t.Errorf("applied_at = %d, want within [%d, %d]", rows[0].appliedAt, before.UnixMilli(), after.UnixMilli())
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if again := versionRows(t, db); !slices.Equal(again, rows) {
		t.Errorf("second Migrate changed schema_version: %v, want %v", again, rows)
	}
}

func TestMigrate_upgradesFromLowerVersion(t *testing.T) {
	ctx := context.Background()
	db := rawMemDB(t)
	if _, err := db.Exec("CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO schema_version (version, applied_at) VALUES (0, 1)"); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	rows := versionRows(t, db)
	n := 0
	for _, r := range rows {
		if r.version == 1 {
			n++
		}
	}
	if n != 1 {
		t.Errorf("version 1 recorded %d times, want 1 (rows %v)", n, rows)
	}
	v, err := currentVersion(ctx, db)
	if err != nil || v != 1 {
		t.Errorf("currentVersion = %d, %v; want 1", v, err)
	}
}

func TestMigrate_missingMigrationFile(t *testing.T) {
	err := runMigration(context.Background(), rawMemDB(t), LatestVersion+1)
	want := fmt.Sprintf("Migration file not found: /db/sqlite/%03d_init_schema.sql", LatestVersion+1)
	if err == nil || err.Error() != want {
		t.Errorf("err = %v, want %q", err, want)
	}
}

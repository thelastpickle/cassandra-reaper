package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// validEnviron is the smallest environment the startup guards and auth.New accept, with
// ports 0 so the servers bind wherever they can.
func validEnviron(t *testing.T) []string {
	return []string{
		"REAPER_HTTP_MANAGEMENT_ENABLE=true",
		"REAPER_MEMORY_STORAGE_DIRECTORY=" + t.TempDir(),
		"REAPER_AUTH_ENABLED=false",
		"REAPER_SERVER_APP_PORT=0",
		"REAPER_SERVER_ADMIN_PORT=0",
		"REAPER_SERVER_APP_BIND_HOST=127.0.0.1",
		"REAPER_SERVER_ADMIN_BIND_HOST=127.0.0.1",
	}
}

func TestRun_version(t *testing.T) {
	old := version
	version = "1.2.3"
	t.Cleanup(func() { version = old })
	for _, arg := range []string{"--version", "version"} {
		var out, errOut bytes.Buffer
		if code := run(context.Background(), []string{arg}, nil, &out, &errOut); code != 0 {
			t.Fatalf("%s: exit code = %d, want 0", arg, code)
		}
		if got, want := out.String(), "reaper 1.2.3\n"; got != want {
			t.Errorf("%s: stdout = %q, want %q", arg, got, want)
		}
	}
}

func TestRun_unknownCommandPrintsUsage(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"bash", "-c", "true"}, nil, &out, &errOut); code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if got := errOut.String(); !strings.Contains(got, `unknown command "bash"`) || !strings.Contains(got, "Usage:") {
		t.Errorf("stderr = %q, want the usage", got)
	}
	if out.Len() != 0 {
		t.Errorf("stdout = %q, want nothing", out.String())
	}
}

func TestRun_refusesJMX(t *testing.T) {
	for _, args := range [][]string{nil, {"cassandra-reaper"}, {"schema-migration"}} {
		var out, errOut bytes.Buffer
		if code := run(context.Background(), args, nil, &out, &errOut); code != 1 {
			t.Fatalf("%v: exit code = %d, want 1", args, code)
		}
		if got := errOut.String(); !strings.HasPrefix(got, "reaper: REAPER_HTTP_MANAGEMENT_ENABLE:") || !strings.HasSuffix(got, "\n") {
			t.Errorf("%v: stderr = %q, want the JMX refusal", args, got)
		}
	}
}

func TestRun_schemaMigrationCreatesDatabase(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "storage") // not there yet: created as Java does
	env := []string{"REAPER_HTTP_MANAGEMENT_ENABLE=true", "REAPER_MEMORY_STORAGE_DIRECTORY=" + dir}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration"}, env, &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q", code, errOut.String())
	}
	path := filepath.Join(dir, "reaper.db")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("reaper.db: %v", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close() //nolint:errcheck // only read from
	var v int
	if err := db.QueryRow("SELECT MAX(version) FROM schema_version").Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v != 1 {
		t.Errorf("schema version = %d, want 1", v)
	}
	if !strings.Contains(out.String(), "SQLite connection closed") {
		t.Errorf("log = %q, want the storage closed", out.String())
	}
}

func TestRun_schemaMigrationFailsOnUnwritableDir(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env := []string{"REAPER_HTTP_MANAGEMENT_ENABLE=true", "REAPER_MEMORY_STORAGE_DIRECTORY=" + filepath.Join(file, "sub")}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration"}, env, &out, &errOut); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
}

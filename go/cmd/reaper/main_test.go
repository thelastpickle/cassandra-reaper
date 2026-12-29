package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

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

// configFile writes a configuration file Go starts on (ports 0 on 127.0.0.1, storage in a new
// directory, no access control) with extra appended, and returns its path.
func configFile(t *testing.T, extra string) string {
	t.Helper()
	dir := t.TempDir()
	content := `segmentCountPerNode: 64
repairParallelism: DATACENTER_AWARE
repairIntensity: 0.9
scheduleDaysBetween: 7
repairRunThreadCount: 15
hangingRepairTimeoutMins: 30
storageType: memory
persistenceStoragePath: ` + filepath.Join(dir, "storage") + `
incrementalRepair: false
datacenterAvailability: ALL
httpManagement:
  enabled: true
server:
  type: default
  applicationConnectors:
    - type: http
      port: 0
      bindHost: 127.0.0.1
  adminConnectors:
    - type: http
      port: 0
      bindHost: 127.0.0.1
` + extra
	path := filepath.Join(dir, "reaper.yml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The commands with and without a file (Task 1's captures: javacli).
func TestRun_fileCommands(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.yml")
	for _, c := range []struct {
		name   string
		args   []string
		code   int
		stderr string // a line stderr starts with
	}{
		// Java: Dropwizard runs on its defaults and fails (NPE), exit 1.
		{"server without a file", []string{"server"}, 1, "reaper: server needs a configuration file\nUsage:"},
		// Java: argparse's "unrecognized arguments: 'other.yml'", exit 1.
		{"server, two files", []string{"server", "a.yml", "b.yml"}, 1, "reaper: unrecognized arguments: 'b.yml'\nUsage:"},
		{"schema-migration, two files", []string{"schema-migration", "a.yml", "b.yml"}, 1, "reaper: unrecognized arguments: 'b.yml'\nUsage:"},
		// Java: entrypoint.sh ignores what follows cassandra-reaper; the server starts (here it
		// reaches the configuration, refused for JMX with no environment).
		{"cassandra-reaper with an argument", []string{"cassandra-reaper", "x"}, 1, "reaper: REAPER_HTTP_MANAGEMENT_ENABLE:"},
		// Java: java.io.FileNotFoundException: File <path> not found.
		{"server, missing file", []string{"server", missing}, 1, "reaper: File " + missing + " not found\n"},
		{"schema-migration, missing file", []string{"schema-migration", missing}, 1, "reaper: File " + missing + " not found\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(context.Background(), c.args, nil, &out, &errOut); code != c.code {
				t.Fatalf("exit code = %d, want %d; stderr %q", code, c.code, errOut.String())
			}
			if !strings.HasPrefix(errOut.String(), c.stderr) {
				t.Errorf("stderr = %q, want it to start with %q", errOut.String(), c.stderr)
			}
			if out.Len() != 0 {
				t.Errorf("stdout = %q, want nothing", out.String())
			}
		})
	}
}

func TestRun_usageListsFileCommands(t *testing.T) {
	for _, want := range []string{"reaper server <file>", "reaper schema-migration [<file>]", "reaper [cassandra-reaper]"} {
		if !strings.Contains(usage, want) {
			t.Errorf("usage lacks %q:\n%s", want, usage)
		}
	}
}

func TestRun_schemaMigrationFromFile(t *testing.T) {
	path := configFile(t, "")
	var out, errOut bytes.Buffer
	// REAPER_* variables do not count with a file.
	env := []string{"REAPER_MEMORY_STORAGE_DIRECTORY=" + t.TempDir(), "REAPER_STORAGE_TYPE=cassandra"}
	if code := run(context.Background(), []string{"schema-migration", path}, env, &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q; log %s", code, errOut.String(), out.String())
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(path), "storage", "reaper.db")); err != nil {
		t.Errorf("reaper.db: %v", err)
	}
	if !strings.Contains(out.String(), "Reading configuration from "+path) {
		t.Errorf("log lacks the file: %s", out.String())
	}
}

// A refused file prints Dropwizard's header (javacli/one-violation) and exits 1.
// The default appender's timeZone is UTC, whatever the host's zone (Java: AbstractAppenderFactory),
// and timeZone: system is the host's, although startup sets time.Local to UTC.
func TestStartup_logTimeZone(t *testing.T) {
	kolkata, err := time.LoadLocation("Asia/Kolkata") // never within an hour of UTC
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, appender string
		zone           *time.Location
	}{
		{"default", "{type: console}", time.UTC},
		{"UTC", "{type: console, timeZone: UTC}", time.UTC},
		{"system", "{type: console, timeZone: system}", kolkata},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := configFile(t, "logging:\n  appenders: ["+c.appender+"]\n")
			cmd := exec.Command(os.Args[0], "-test.run=^TestStartup_logTimeZoneChild$")
			cmd.Env = append(os.Environ(), "REAPER_TEST_LOG_ZONE_CONFIG="+path)
			before := time.Now()
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			m := regexp.MustCompile(`\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d{3}\] io\.cassandrareaper\.ReaperApplication: reaper dev`).FindSubmatch(out)
			if m == nil {
				t.Fatalf("no startup line: %s", out)
			}
			at, err := time.ParseInLocation(time.DateTime, string(m[1]), c.zone)
			if err != nil {
				t.Fatal(err)
			}
			if d := at.Sub(before); d < -2*time.Second || d > time.Minute {
				t.Errorf("logged %s, not the time in %v (%v off)", m[1], c.zone, d)
			}
		})
	}
}

// TestStartup_logTimeZoneChild is TestStartup_logTimeZone's process: the host's zone is read
// once per process, before the first command sets time.Local to UTC.
func TestStartup_logTimeZoneChild(t *testing.T) {
	path := os.Getenv("REAPER_TEST_LOG_ZONE_CONFIG")
	if path == "" {
		t.Skip("run by TestStartup_logTimeZone")
	}
	kolkata, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	time.Local = kolkata
	if code := run(context.Background(), []string{"schema-migration", path}, nil, os.Stdout, os.Stderr); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
}

func TestRun_serverRefusedFile(t *testing.T) {
	path := configFile(t, "")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(b), "repairRunThreadCount: 15\n", "", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"server", path}, nil, &out, &errOut); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if want := "reaper: " + path + " has an error:\n  * repairRunThreadCount must not be null\n"; errOut.String() != want {
		t.Errorf("stderr = %q, want %q", errOut.String(), want)
	}
}

// Cassandra storage passes the configuration's validation and is refused at startup until it
// is wired: by the server in file mode, and in Docker mode, which decodes no cassandra block yet
// (CAS-04). schema-migration runs on it in file mode (TestRun_schemaMigrationCassandra).
func TestRun_cassandraStorageNotWired(t *testing.T) {
	path := configFile(t, `cassandra:
  type: basic
  sessionKeyspaceName: reaper_db
  contactPoints: [{host: 127.0.0.1, port: 9042}]
  loadBalancingPolicy: {type: default, localDataCenter: dc1}
`)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(b), "storageType: memory", "storageType: Cassandra", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	const message = `storage type "Cassandra" is not wired yet in Go Reaper: use memory (SQLite) storage until a release supports Cassandra storage.`
	for _, cmd := range []string{"server"} {
		var out, errOut bytes.Buffer
		if code := run(context.Background(), []string{cmd, path}, nil, &out, &errOut); code != 1 {
			t.Fatalf("%s: exit code = %d, want 1; stderr %q", cmd, code, errOut.String())
		}
		if want := "reaper: storageType: " + message + "\n"; errOut.String() != want {
			t.Errorf("%s: stderr = %q, want %q", cmd, errOut.String(), want)
		}
	}
	env := []string{"REAPER_STORAGE_TYPE=cassandra", "REAPER_HTTP_MANAGEMENT_ENABLE=true"}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration"}, env, &out, &errOut); code != 1 {
		t.Fatalf("Docker mode: exit code = %d, want 1; stderr %q", code, errOut.String())
	}
	if want := "reaper: REAPER_STORAGE_TYPE: " + strings.Replace(message, `"Cassandra"`, `"cassandra"`, 1) + "\n"; errOut.String() != want {
		t.Errorf("Docker mode: stderr = %q, want %q", errOut.String(), want)
	}
}

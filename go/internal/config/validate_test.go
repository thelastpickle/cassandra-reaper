package config

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// validEnv is the smallest environment Validate accepts: management enabled and an empty
// temporary storage directory. extra overrides or adds variables.
func validEnv(t *testing.T, extra map[string]string) map[string]string {
	t.Helper()
	env := map[string]string{
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
	}
	for k, v := range extra {
		env[k] = v
	}
	return env
}

func mustTouch(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
}

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestValidate_refusals(t *testing.T) {
	eclipseDir := t.TempDir()
	mustMkdir(t, filepath.Join(eclipseDir, "channel_0"))
	cases := []struct {
		name    string
		env     map[string]string
		wantVar string
		phrase  string
	}{
		{"unknown storage", map[string]string{"REAPER_STORAGE_TYPE": "postgres"}, "REAPER_STORAGE_TYPE", "supports memory (SQLite) and cassandra storage"},
		{"management disabled", map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "false"}, "REAPER_HTTP_MANAGEMENT_ENABLE", "JMX is not supported"},
		{"management unset", map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": ""}, "REAPER_HTTP_MANAGEMENT_ENABLE", "JMX is not supported"},
		{"EACH", map[string]string{"REAPER_DATACENTER_AVAILABILITY": "EACH"}, "REAPER_DATACENTER_AVAILABILITY", "Cassandra backend storage is the only one"},
		{"SIDECAR", map[string]string{"REAPER_DATACENTER_AVAILABILITY": "SIDECAR"}, "REAPER_DATACENTER_AVAILABILITY", "Cassandra backend storage is the only one"},
		{"no storage directory", map[string]string{"REAPER_MEMORY_STORAGE_DIRECTORY": ""}, "REAPER_MEMORY_STORAGE_DIRECTORY", "required for memory storage type"},
		{"MEMORY upper case", map[string]string{"REAPER_STORAGE_TYPE": "MEMORY"}, "REAPER_MEMORY_STORAGE_DIRECTORY", "required for memory storage type"},
		{"EclipseStore data", map[string]string{"REAPER_MEMORY_STORAGE_DIRECTORY": eclipseDir}, "REAPER_MEMORY_STORAGE_DIRECTORY", "Java Reaper 4.2.0"},
		{"truststores dir missing", map[string]string{"REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR": filepath.Join(eclipseDir, "nope")}, "REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR", "does not exist"},
		{"first check wins", map[string]string{"REAPER_STORAGE_TYPE": "postgres", "REAPER_HTTP_MANAGEMENT_ENABLE": "false"}, "REAPER_STORAGE_TYPE", "supports memory (SQLite) and cassandra storage"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := mustLoad(t, validEnv(t, tc.env))
			err := Validate(c)
			var se *StartupError
			if !errors.As(err, &se) {
				t.Fatalf("Validate = %v, want *StartupError", err)
			}
			if se.Var != tc.wantVar {
				t.Errorf("Var = %q, want %q", se.Var, tc.wantVar)
			}
			if !strings.Contains(se.Message, tc.phrase) {
				t.Errorf("Message = %q, want it to contain %q", se.Message, tc.phrase)
			}
			if strings.Contains(se.Message, "\n") {
				t.Errorf("Message has a newline: %q", se.Message)
			}
			if got, want := err.Error(), se.Var+": "+se.Message; got != want {
				t.Errorf("Error() = %q, want %q", got, want)
			}
		})
	}
}

func TestValidate_messages(t *testing.T) {
	c, _ := mustLoad(t, validEnv(t, map[string]string{"REAPER_STORAGE_TYPE": "postgres"}))
	if got, want := Validate(c).Error(), `REAPER_STORAGE_TYPE: storage type "postgres" is not supported: Go Reaper supports memory (SQLite) and cassandra storage. Set REAPER_STORAGE_TYPE=memory (or sqlite) and point REAPER_MEMORY_STORAGE_DIRECTORY at a persistent volume, or set REAPER_STORAGE_TYPE=cassandra.`; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	c, _ = mustLoad(t, validEnv(t, map[string]string{"REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR": "/no/such/dir"}))
	if got, want := Validate(c).Error(), "REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR: HttpManagement truststores directory is configured as /no/such/dir but it does not exist"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestValidate_accepts(t *testing.T) {
	cases := []map[string]string{
		{"REAPER_DATACENTER_AVAILABILITY": "ALL"},
		{"REAPER_DATACENTER_AVAILABILITY": "LOCAL"},
		{"REAPER_STORAGE_TYPE": "memory"},
		{"REAPER_STORAGE_TYPE": "sqlite"},
		{"REAPER_STORAGE_TYPE": "SQLite"},
		{"REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR": os.TempDir()},
	}
	for _, extra := range cases {
		c, _ := mustLoad(t, validEnv(t, extra))
		if err := Validate(c); err != nil {
			t.Errorf("%v: Validate = %v, want nil", extra, err)
		}
	}
}

func TestValidate_storageDir(t *testing.T) {
	cases := []struct {
		name   string
		setup  func(t *testing.T, base string) string // returns the storage directory
		refuse bool
	}{
		{"missing", func(t *testing.T, base string) string { return filepath.Join(base, "absent") }, false},
		{"empty", func(t *testing.T, base string) string { return base }, false},
		{"channel_0 file", func(t *testing.T, base string) string {
			mustTouch(t, filepath.Join(base, "channel_0"))
			return base
		}, true},
		{"channel_0 directory", func(t *testing.T, base string) string {
			mustMkdir(t, filepath.Join(base, "channel_0"))
			return base
		}, true},
		{"channel_0 and reaper.db", func(t *testing.T, base string) string {
			mustMkdir(t, filepath.Join(base, "channel_0"))
			mustTouch(t, filepath.Join(base, "reaper.db"))
			return base
		}, false},
		{"backup only", func(t *testing.T, base string) string {
			mustMkdir(t, filepath.Join(base, "eclipsestore.backup", "channel_0"))
			return base
		}, false},
		{"path is a regular file", func(t *testing.T, base string) string {
			p := filepath.Join(base, "file")
			mustTouch(t, p)
			return p
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.setup(t, t.TempDir())
			before := listTree(t, dir)
			c, _ := mustLoad(t, validEnv(t, map[string]string{"REAPER_MEMORY_STORAGE_DIRECTORY": dir}))
			err := Validate(c)
			if tc.refuse {
				var se *StartupError
				if !errors.As(err, &se) || !strings.Contains(se.Message, dir+" holds EclipseStore data") {
					t.Errorf("Validate = %v, want EclipseStore refusal naming %s", err, dir)
				}
			} else if err != nil {
				t.Errorf("Validate = %v, want nil", err)
			}
			if after := listTree(t, dir); !reflect.DeepEqual(before, after) {
				t.Errorf("Validate changed %s: %v -> %v", dir, before, after)
			}
		})
	}
}

// listTree returns every path under dir, or nil if dir does not exist.
func listTree(t *testing.T, dir string) []string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		paths = append(paths, p)
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func TestIgnoredVarWarnings(t *testing.T) {
	memory, _ := mustLoad(t, validEnv(t, nil))
	cassandra, _ := mustLoad(t, validEnv(t, map[string]string{"REAPER_STORAGE_TYPE": "cassandra"}))
	warns := []struct {
		name, value, reason string
	}{
		{"REAPER_CASS_KEYSPACE", "other", "Cassandra storage is not supported"},
		{"REAPER_CASS_SOMETHING_NEW", "x", "Cassandra storage is not supported"},
		{"REAPER_JMX_PORTS", "{a: 7199}", "JMX is not supported"},
		{"REAPER_DB_URL", "jdbc:x", "external database storage is not supported"},
		{"REAPER_METRICS_ENABLED", "true", "Dropwizard metrics reporters are not supported; use the Prometheus endpoint"},
		{"REAPER_HEAP_SIZE", "1G", "there is no JVM"},
		{"JAVA_OPTS", "-Xss1m", "there is no JVM"},
		{"REAPER_TMP_DIRECTORY", "/tmp", "there is no JVM"},
		// CFG-15: REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT applies now (decided change 1), so
		// it left this table; JMX_ADDRESS_TRANSLATOR_* joined it (decided change 3).
		{"JMX_ADDRESS_TRANSLATOR_TYPE", "ec2MultiRegion", "JMX is not supported"},
		{"JMX_ADDRESS_TRANSLATOR_MAPPING", "a:b", "JMX is not supported"},
		{"REAPER_SKIP_SCHEMA_MIGRATION", "true", "schema migrations always run on SQLite"},
		{"REAPER_REPAIR_RUN_THREADS", "4", "Go runs one goroutine per repair and segment runner; concurrency is limited by REAPER_MAX_PARALLEL_REPAIRS and one segment per node"},
	}
	for _, tc := range warns {
		got := IgnoredVarWarnings([]string{tc.name + "=" + tc.value}, memory)
		want := []Warning{{Var: tc.name, Message: tc.name + " is set but ignored by Go Reaper (" + tc.reason + ")"}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s=%s: got %v, want %v", tc.name, tc.value, got, want)
		}
	}

	quiet := []struct {
		name    string
		environ []string
		cfg     *Config
	}{
		{"CASS at default", []string{"REAPER_CASS_KEYSPACE=reaper_db"}, memory},
		{"JMX at default", []string{"REAPER_JMX_PORTS={}"}, memory},
		{"METRICS at default", []string{"REAPER_METRICS_FREQUENCY=1 minute"}, memory},
		{"TMP at default", []string{"REAPER_TMP_DIRECTORY=/var/tmp/cassandra-reaper"}, memory},
		{"RUN_THREADS at default", []string{"REAPER_REPAIR_RUN_THREADS=15"}, memory},
		{"empty with no default", []string{"REAPER_HEAP_SIZE=", "REAPER_CASS_LOCAL_DC="}, memory},
		{"CASS with cassandra storage", []string{"REAPER_CASS_KEYSPACE=other"}, cassandra},
		{"SKIP_SCHEMA_MIGRATION with cassandra storage", []string{"REAPER_SKIP_SCHEMA_MIGRATION=true"}, cassandra},
		{"supported variable", []string{"REAPER_SEGMENT_COUNT_PER_NODE=10"}, memory},
		{"log format applies", []string{"REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT=%msg"}, memory},
		{"JMX translator empty", []string{"JMX_ADDRESS_TRANSLATOR_TYPE="}, memory},
		{"unrelated variable", []string{"PATH=/bin", "REAPER_MGMT_API_METRICS_PORT=9001"}, memory},
		{"no equals sign", []string{"REAPER_HEAP_SIZE"}, memory},
	}
	for _, tc := range quiet {
		if got := IgnoredVarWarnings(tc.environ, tc.cfg); len(got) != 0 {
			t.Errorf("%s: got %v, want none", tc.name, got)
		}
	}

	got := IgnoredVarWarnings([]string{"REAPER_JMX_PORTS={x}", "JAVA_OPTS=-x", "REAPER_CASS_LOCAL_DC=dc1"}, memory)
	var names []string
	for _, w := range got {
		names = append(names, w.Var)
	}
	if want := []string{"JAVA_OPTS", "REAPER_CASS_LOCAL_DC", "REAPER_JMX_PORTS"}; !reflect.DeepEqual(names, want) {
		t.Errorf("order = %v, want %v", names, want)
	}
}

func TestIgnoredVarWarnings_noSecrets(t *testing.T) {
	c, _ := mustLoad(t, validEnv(t, nil))
	got := IgnoredVarWarnings([]string{"REAPER_JMX_AUTH_PASSWORD=s3cret"}, c)
	if len(got) != 1 || got[0].Var != "REAPER_JMX_AUTH_PASSWORD" {
		t.Fatalf("got %v, want one warning for REAPER_JMX_AUTH_PASSWORD", got)
	}
	var buf bytes.Buffer
	h, _, err := logging.NewHandler(c.Logging, &buf, &buf)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(h)
	for _, w := range got {
		log.Warn(w.Message, "var", w.Var)
	}
	if strings.Contains(buf.String(), "s3cret") {
		t.Errorf("log contains the secret: %s", buf.String())
	}
}

func TestImageDefault(t *testing.T) {
	for name, want := range map[string]string{
		"REAPER_CASS_KEYSPACE":     "reaper_db",
		"REAPER_TMP_DIRECTORY":     "/var/tmp/cassandra-reaper",
		"REAPER_HEAP_SIZE":         "",
		"REAPER_CASS_UNKNOWN_NAME": "",
	} {
		if got := ImageDefault(name); got != want {
			t.Errorf("ImageDefault(%q) = %q, want %q", name, got, want)
		}
	}
}

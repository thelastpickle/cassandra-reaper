package config

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// javaCLIDir holds the Java captures of the file-mode commands (cmd/reaper/testdata/javacli).
const javaCLIDir = "../../cmd/reaper/testdata/javacli"

// javaExceptionPrefix is the exception class Java prints before the message.
var javaExceptionPrefix = regexp.MustCompile(`^[\w.$]+(Exception|Error): `)

// javaMessage is the message of capture c's exception: its first line without the class, and
// the lines up to the blank line or the stack trace, without Jackson's unstable "Did you mean"
// list (CFG-05 note).
func javaMessage(t *testing.T, c string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaCLIAbs, c+".out"))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for i, l := range strings.Split(string(b), "\n") {
		if i == 0 {
			l = javaExceptionPrefix.ReplaceAllString(l, "")
		}
		if l == "" || strings.HasPrefix(l, "\tat ") || strings.HasPrefix(l, "    Did you mean?:") {
			break
		}
		lines = append(lines, l)
	}
	return strings.Join(lines, "\n")
}

// inCaptureDir changes into a new directory holding capture c's file, as capture.sh runs Java
// with relative names, and returns the file's name.
func inCaptureDir(t *testing.T, c string) string {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	name := c + ".yml"
	b, err := os.ReadFile(filepath.Join(javaCLIAbs, name))
	if err == nil {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return name
}

// javaCLIAbs is javaCLIDir made absolute, for tests that change the working directory.
var javaCLIAbs = func() string {
	abs, err := filepath.Abs(javaCLIDir)
	if err != nil {
		panic(err)
	}
	return abs
}()

// FromFile's errors print as the Java captures print the exception's message.
func TestFromFile_javaErrors(t *testing.T) {
	for _, c := range []struct{ name, path string }{
		{"missing-file", "nope.yml"},
		{"directory", "dir"},
		{"empty-file", ""},
		{"empty-file-check", ""},
		{"comment-only", ""},
		{"unknown-key", ""},
		{"one-violation", ""},
		{"two-violations", ""},
		{"undefined-var", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := inCaptureDir(t, c.name)
			if c.path != "" {
				path = c.path
			}
			if err := os.Mkdir("dir", 0o700); err != nil {
				t.Fatal(err)
			}
			_, _, err := FromFile(path, emptyEnv)
			var fe *FileError
			if !errors.As(err, &fe) || fe.File != path {
				t.Fatalf("got %T %v, want a *FileError for %s", err, err, path)
			}
			if got, want := err.Error(), javaMessage(t, c.name); got != want {
				t.Errorf("got\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// Malformed YAML: Java prints SnakeYAML's text, Go yaml.v3's (deviation); both under the
// header, at line 42.
func TestFromFile_badYAML(t *testing.T) {
	path := inCaptureDir(t, "bad-yaml")
	_, _, err := FromFile(path, emptyEnv)
	java := javaMessage(t, "bad-yaml")
	header := "bad-yaml.yml has an error:\n  * "
	if !strings.HasPrefix(java, header+"Malformed YAML at line: 42") {
		t.Fatalf("capture changed: %s", java)
	}
	if err == nil || !strings.HasPrefix(err.Error(), header+"malformed YAML: ") || !strings.Contains(err.Error(), "line 42") {
		t.Errorf("got %v", err)
	}
}

// Files Java starts on load: a default in ${…}, a BOM, the valid base.
func TestFromFile_loads(t *testing.T) {
	for _, c := range []string{"valid", "bom", "default-var", "migration-valid"} {
		t.Run(c, func(t *testing.T) {
			path := inCaptureDir(t, c)
			cfg, warnings, err := FromFile(path, emptyEnv)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.PersistenceStoragePath != "db" || cfg.RepairRunThreadCount != 15 || !cfg.HTTPManagement.Enabled {
				t.Errorf("cfg = %+v", cfg)
			}
			if c == "default-var" && cfg.AccessControl.JWTSecret != "MySecretKeyForJWTWhichMustBeLongEnoughForHS256AlgorithmDefault" {
				t.Errorf("secret: the default was not taken")
			}
			for _, w := range warnings {
				if strings.Contains(w.Var, "REAPER_") || strings.Contains(w.Message, "REAPER_") {
					t.Errorf("warning names a variable: %+v", w)
				}
			}
		})
	}
}

// validFile is the capture's valid file with old replaced by new.
func validFile(t *testing.T, old, new string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaCLIAbs, "valid.yml"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if old != "" {
		if !strings.Contains(s, old) {
			t.Fatalf("valid.yml lacks %q", old)
		}
		s = strings.Replace(s, old, new, 1)
	}
	return s
}

// writeFile writes content to a file in a new working directory and returns its relative name.
func writeFile(t *testing.T, content string) string {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.WriteFile("reaper.yml", []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return "reaper.yml"
}

// Validate's refusals in file mode name YAML paths and file keys, never a REAPER_* variable.
func TestFromFile_validateNamesPaths(t *testing.T) {
	for _, c := range []struct {
		name, old, new, path, message string
		setup                         func(t *testing.T)
	}{
		{name: "storage", old: "storageType: memory", new: "storageType: cassandra\ncassandra:\n  contactPoints: [x]", path: "storageType",
			message: `storage type "cassandra" is not supported: Go Reaper supports only local SQLite storage. Set storageType: memory and persistenceStoragePath to a persistent directory.`},
		{name: "jmx", old: "  enabled: true\nlogging", new: "  enabled: false\nlogging", path: "httpManagement.enabled",
			message: "JMX is not supported by Go Reaper. Enable the Management API with httpManagement.enabled: true."},
		{name: "each", old: "datacenterAvailability: ALL", new: "datacenterAvailability: EACH", path: "datacenterAvailability",
			message: "datacenter availability EACH needs several Reaper instances, which Go Reaper does not support. Use ALL or LOCAL."},
		{name: "no directory", old: "persistenceStoragePath: db\n", new: "", path: "persistenceStoragePath",
			message: `no storage directory is configured; Java refuses this too ("persistenceStoragePath is required for memory storage type"). Set persistenceStoragePath to a persistent directory.`},
		{name: "eclipsestore", old: "", path: "persistenceStoragePath",
			message: "db holds EclipseStore data and no reaper.db. Go Reaper cannot read EclipseStore. Start Java Reaper 4.2.0 or later once on this volume: it converts the data to SQLite (reaper.db). Then switch to Go Reaper.",
			setup: func(t *testing.T) {
				if err := os.MkdirAll("db/channel_0", 0o700); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "truststores", old: "  enabled: true\nlogging", new: "  enabled: true\n  truststoresDir: nope\nlogging", path: "httpManagement.truststoresDir",
			message: "HttpManagement truststores directory is configured as nope but it does not exist"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := writeFile(t, validFile(t, c.old, c.new))
			if c.setup != nil {
				c.setup(t)
			}
			_, _, err := FromFile(path, emptyEnv)
			var se *StartupError
			if !errors.As(err, &se) {
				t.Fatalf("got %T %v, want a *StartupError", err, err)
			}
			if se.Var != c.path || se.Message != c.message {
				t.Errorf("got %q: %q\nwant %q: %q", se.Var, se.Message, c.path, c.message)
			}
			if want := "reaper.yml has an error:\n  * " + c.path + ": " + c.message; err.Error() != want {
				t.Errorf("got\n%s\nwant\n%s", err, want)
			}
		})
	}
}

// Review Focus 1: a relative file and a relative persistenceStoragePath are relative to the
// working directory, not to the file's directory.
func TestFromFile_relativePaths(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Mkdir("conf", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("conf/reaper.yml", []byte(validFile(t, "persistenceStoragePath: db", "persistenceStoragePath: data")), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := FromFile("conf/reaper.yml", emptyEnv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PersistenceStoragePath != "data" {
		t.Errorf("persistenceStoragePath = %q, want data", cfg.PersistenceStoragePath)
	}
}

// Substitution looks variables up in env, and the second pass runs, as in Docker mode.
func TestFromFile_substitutes(t *testing.T) {
	path := writeFile(t, validFile(t, "repairRunThreadCount: 15", "repairRunThreadCount: ${THREADS}"))
	cfg, _, err := FromFile(path, mapEnv(map[string]string{"THREADS": "${N}", "N": "7"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RepairRunThreadCount != 7 {
		t.Errorf("repairRunThreadCount = %d, want 7", cfg.RepairRunThreadCount)
	}
}

// A read error other than a missing file is the JDK's "<path> (<reason>)".
func TestFromFile_unreadable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any file")
	}
	path := writeFile(t, validFile(t, "", ""))
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	_, _, err := FromFile(path, emptyEnv)
	if err == nil || err.Error() != "reaper.yml (Permission denied)" {
		t.Errorf("got %v", err)
	}
}

// Review Focus 4: REAPER_* variables count only through ${…}; no ignored-variable warning.
func TestStartup_fileIgnoresReaperVars(t *testing.T) {
	path := writeFile(t, validFile(t, "", ""))
	var buf bytes.Buffer
	cfg, _, _, closer, err := Startup(StartupOptions{File: path},
		[]string{"REAPER_STORAGE_TYPE=cassandra", "REAPER_JMX_AUTH_PASSWORD=x", "REAPER_REPAIR_INTENSITY=0.1"}, &buf)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, closer)
	if cfg.StorageType != "memory" || cfg.RepairIntensity != 0.9 {
		t.Errorf("a REAPER_* variable took effect: %+v", cfg)
	}
	for _, name := range []string{"REAPER_STORAGE_TYPE", "REAPER_JMX_AUTH_PASSWORD", "REAPER_REPAIR_INTENSITY"} {
		if strings.Contains(buf.String(), name) {
			t.Errorf("log names %s:\n%s", name, buf.String())
		}
	}
	// The file's own warnings name its paths.
	if !strings.Contains(buf.String(), "jmxConnectionTimeoutInSeconds is set but ignored by Go Reaper") {
		t.Errorf("the file's warning is missing:\n%s", buf.String())
	}
}

func TestStartup_fileLogsReading(t *testing.T) {
	path := writeFile(t, validFile(t, "", ""))
	var buf bytes.Buffer
	_, _, _, closer, err := Startup(StartupOptions{File: path}, nil, &buf)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, closer)
	lines := strings.Split(buf.String(), "\n")
	if want := "INFO  io.cassandrareaper.ReaperApplication: Reading configuration from reaper.yml"; lines[0] != want {
		t.Errorf("first line %q, want %q", lines[0], want)
	}
}

// Review Focus 2: a substituted value never shows, in an error or in the log.
func TestStartup_fileNeverPrintsValues(t *testing.T) {
	const secret = "s3cr3t-v4lue"
	for _, c := range []struct{ name, old, new string }{
		{"loads", `secret: "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"`, `secret: "${SECRET_X}"`},
		{"invalid key", "repairRunThreadCount: 15", "repairRunThreadCount: 15\n${SECRET_X}: 1"},
		{"invalid value", "repairRunThreadCount: 15", "repairRunThreadCount: ${SECRET_X}"},
		{"bad yaml", "repairRunThreadCount: 15", "repairRunThreadCount: [${SECRET_X}"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := writeFile(t, validFile(t, c.old, c.new))
			var buf bytes.Buffer
			_, _, _, closer, err := Startup(StartupOptions{File: path}, []string{"SECRET_X=" + secret}, &buf)
			if closer != nil {
				closeAtEnd(t, closer)
			}
			if c.name == "loads" && err != nil {
				t.Fatal(err)
			}
			if c.name != "loads" && err == nil {
				t.Fatal("loaded")
			}
			if strings.Contains(buf.String(), secret) || (err != nil && strings.Contains(err.Error(), secret)) {
				t.Errorf("the value shows: %v\n%s", err, buf.String())
			}
		})
	}
}

// Without a file Startup is Docker mode: IgnoredVarWarnings still runs.
func TestStartup_dockerStillWarnsIgnored(t *testing.T) {
	env := map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "true", "REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"REAPER_HEAP_SIZE": "2G"}
	var buf bytes.Buffer
	if _, _, _, _, err := Startup(StartupOptions{}, environOf(env), &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "REAPER_HEAP_SIZE is set but ignored") || strings.Contains(buf.String(), "Reading configuration") {
		t.Errorf("log:\n%s", buf.String())
	}
}

// The system zone given is the one a %d without a zone prints in, in both modes.
func TestStartup_systemZone(t *testing.T) {
	zone := time.FixedZone("X", 5*3600)
	path := writeFile(t, validFile(t, `logFormat: "%-5level %logger: %msg%n"`, `logFormat: "%d{Z} %msg%n"`))
	var buf bytes.Buffer
	_, _, _, closer, err := Startup(StartupOptions{File: path, SystemZone: zone}, nil, &buf)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, closer)
	if !strings.HasPrefix(buf.String(), "+0500 Reading configuration") {
		t.Errorf("log:\n%s", buf.String())
	}
}

// hide replaces whole words only, the longest value first; an empty value is never recorded.
func TestSubstituted_hide(t *testing.T) {
	var s substituted
	lookup := s.record(mapEnv(map[string]string{"A": "ab", "B": "ab cd", "E": ""}))
	for _, n := range []string{"A", "B", "E", "U"} {
		lookup(n)
	}
	if len(s) != 2 {
		t.Fatalf("recorded %v", s)
	}
	if got, want := s.hide(`ab cd "ab" abd 1ab ab_x ab`), `${B} "${A}" abd 1ab ${A}_x ${A}`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// closeAtEnd closes c when the test ends.
func closeAtEnd(t *testing.T, c io.Closer) {
	t.Helper()
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
}

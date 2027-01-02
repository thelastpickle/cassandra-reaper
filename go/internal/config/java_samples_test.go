package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// javaSamplesDir holds byte copies of every YAML under master's src/packaging/resource
// (packaging/) and src/server/src/test/resources (test/), with Java's `check` output beside
// each (<name>.check, written by capture.sh; see its README).
const javaSamplesDir = "testdata/java-samples"

// javaSampleEnv is the fixed environment of the samples' ${…}, the captures' too. Substitution
// also runs in comments, so every variable without a default is set, commented-out ones
// included (CFG-16 note); REAPER_AUTH_ENABLED, JWT_SECRET and JWT_TOKEN_EXPIRATION are unset,
// so their defaults apply.
var javaSampleEnv = map[string]string{
	"REAPER_AUTH_USER":          "admin",
	"REAPER_AUTH_PASSWORD":      "admin-pw",
	"REAPER_READ_USER":          "reader",
	"REAPER_READ_USER_PASSWORD": "reader-pw",
}

// javaSampleSecrets are the environment's values no outcome may print.
var javaSampleSecrets = []string{"admin-pw", "reader-pw"}

// Reasons Go may refuse a file Java's check accepts (ledger, "Decisions"; plan's Global
// Constraints), by the path validateFile names.
var javaSampleReasons = map[string]string{
	"storageType":            "a storage type other than memory, sqlite and cassandra (Java's InitializeStorage refuses it at startup)",
	"httpManagement.enabled": "JMX is not supported: httpManagement.enabled is false (RGO-03)",
	"datacenterAvailability": "EACH and SIDECAR need Cassandra storage (ReaperApplication.run's preconditions, which check does not run)",
	"persistenceStoragePath": "persistenceStoragePath missing or empty: Java's InitializeStorage refuses it at startup, which check does not run",
}

// javaSamplePatch makes the setting a refusal names acceptable, so that the next refusal shows:
// every reason a file is refused for, not only the first.
var javaSamplePatch = map[string]func(t *testing.T, cfg *Config){
	"storageType":            func(_ *testing.T, cfg *Config) { cfg.StorageType = "memory" },
	"httpManagement.enabled": func(_ *testing.T, cfg *Config) { cfg.HTTPManagement.Enabled = true },
	"datacenterAvailability": func(_ *testing.T, cfg *Config) { cfg.DatacenterAvailability = DatacenterAvailabilityAll },
	"persistenceStoragePath": func(t *testing.T, cfg *Config) { cfg.PersistenceStoragePath = t.TempDir() },
}

// sampleRead is a sample's key Config fields, as the read layer gives them.
type sampleRead struct {
	StorageType, PersistenceStoragePath string
	HTTPManagement                      bool
	Datacenter                          DatacenterAvailability
	App, Admin                          []string // "<type> <port> <bindHost>"
	AccessControl                       bool
	Users                               []string // "<name> <roles...>", never the password
	Appenders                           []string // "[<logger>: ]<type> <threshold>[ <currentLogFilename>]"
}

// javaSample is one sample's expected outcomes.
type javaSample struct {
	file      string      // under javaSamplesDir
	javaCheck string      // "ok", or the message Java's check prints (without "Did you mean")
	read      *sampleRead // the read layer's outcome; nil when it refuses
	readErr   string      // the read layer's error, when read is nil
	warnings  []string    // "<path>: <message prefix>", in order
	refused   []string    // the paths validateFile refuses, each once patched (javaSamplePatch)
}

var (
	jmxWarnings = []string{
		"jmxConnectionTimeoutInSeconds: jmxConnectionTimeoutInSeconds is set but ignored by Go Reaper (JMX",
		"jmxPorts: jmxPorts is set but ignored by Go Reaper (JMX",
		"jmxCredentials: jmxCredentials is set but ignored by Go Reaper (JMX",
		"cryptograph: cryptograph is set but ignored by Go Reaper (JMX",
	}
	reporterWarning = "metrics.reporters: metrics.reporters is set but ignored"
	// CAS-03: Cassandra storage decodes the cassandra block; Java replaces these two keys.
	sessionNameWarning = "cassandra.sessionName: cassandra.sessionName is set but ignored by Go Reaper (Java Reaper names its sessions itself"
	retryWarning       = "cassandra.retryPolicy: cassandra.retryPolicy is set but ignored by Go Reaper (customization of cassandra's retry policy"
	cassandraWarnings  = []string{sessionNameWarning, retryWarning}
)

// Key fields shared by several samples.
var (
	packagedUsers     = []string{"admin operator"} // the read-only user is commented out
	packagedAppenders = []string{"console WARN", "file TRACE /var/log/cassandra-reaper/reaper.log"}
	queryLogAppender  = "com.datastax.driver.core.QueryLogger.NORMAL: file TRACE /var/log/cassandra-reaper/query-logger.log"
	loopbackHTTP      = func(port int) []string { return []string{fmt.Sprintf("http %d 127.0.0.1", port)} }
	anyHost           = func(port int) []string { return []string{fmt.Sprintf("http %d 0.0.0.0", port)} }
	consoleOnly       = []string{"console TRACE"}          // ALL prints as TRACE: no record is below it
	cassandraJMX      = []string{"httpManagement.enabled"} // CAS-03: Cassandra storage needs no storage directory, allows EACH and SIDECAR
	memoryJMX         = []string{"httpManagement.enabled", "persistenceStoragePath"}
)

// testSample is a src/server/src/test/resources sample's read: loopback connectors, no
// access control, a console appender.
func testSample(storage string, http bool, dc DatacenterAvailability, app, admin int) *sampleRead {
	return &sampleRead{
		StorageType: storage, HTTPManagement: http, Datacenter: dc,
		App: loopbackHTTP(app), Admin: loopbackHTTP(admin), Appenders: consoleOnly,
	}
}

var javaSamples = []javaSample{
	{
		file: "packaging/cassandra-reaper-cassandra-sidecar.yaml", javaCheck: "ok",
		read: &sampleRead{
			StorageType: "cassandra", Datacenter: DatacenterAvailabilitySidecar,
			App: anyHost(8080), Admin: anyHost(8081), AccessControl: true, Users: packagedUsers,
			Appenders: append(slices.Clone(packagedAppenders), queryLogAppender),
		},
		warnings: cassandraWarnings,
		refused:  cassandraJMX,
	},
	{
		file: "packaging/cassandra-reaper-cassandra-ssl.yaml", javaCheck: "ok",
		read: &sampleRead{
			StorageType: "cassandra", Datacenter: DatacenterAvailabilityAll,
			App: anyHost(8080), Admin: anyHost(8082), AccessControl: true, Users: packagedUsers,
			Appenders: append(slices.Clone(packagedAppenders), queryLogAppender),
		},
		warnings: cassandraWarnings,
		refused:  cassandraJMX,
	},
	{
		// Java and Go refuse alike: jwt has no tokenExpirationTime.
		file:      "packaging/cassandra-reaper-cassandra.yaml",
		javaCheck: "cassandra-reaper-cassandra.yaml has an error:\n  * Unrecognized field at: accessControl.jwt.tokenExpirationTime",
		readErr:   "accessControl.jwt.tokenExpirationTime: Unrecognized field",
	},
	{
		file: "packaging/cassandra-reaper-memory.yaml", javaCheck: "ok",
		read: &sampleRead{
			StorageType: "memory", Datacenter: DatacenterAvailabilityAll,
			App: anyHost(8080), Admin: anyHost(8081), AccessControl: true, Users: packagedUsers, Appenders: packagedAppenders,
		},
		refused: memoryJMX,
	},
	{
		file: "packaging/cassandra-reaper.yaml", javaCheck: "ok",
		read: &sampleRead{
			StorageType: "memory", Datacenter: DatacenterAvailabilityAll,
			App: anyHost(8080), Admin: anyHost(8081), AccessControl: true, Users: packagedUsers, Appenders: packagedAppenders,
		},
		warnings: []string{"activateQueryLogger: activateQueryLogger is set but ignored by Go Reaper (the storage is not Cassandra"},
		refused:  memoryJMX,
	},
	{
		// No accessControl block: disabled, in Java too.
		file: "test/cassandra-reaper-access-control-enabled-at.yaml", javaCheck: "ok",
		read:    testSample("memory", false, DatacenterAvailabilityLocal, 8083, 8084),
		refused: memoryJMX,
	},
	{
		file: "test/cassandra-reaper-at.yaml", javaCheck: "ok",
		read:     testSample("memory", false, DatacenterAvailabilityLocal, 8083, 8084),
		warnings: []string{reporterWarning},
		refused:  memoryJMX,
	},
	{
		file: "test/cassandra-reaper-cassandra-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilityLocal, 8083, 8084),
		warnings: []string{sessionNameWarning},
		refused:  cassandraJMX,
	},
	{
		file: "test/cassandra-reaper-http-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", true, DatacenterAvailabilityLocal, 8083, 8084),
		warnings: append([]string{sessionNameWarning}, jmxWarnings...),
		refused:  nil, // CAS-03: Go loads it; cmd/reaper refuses Cassandra storage until it is wired
	},
	{
		// Plain HTTP connectors despite the name; a log file under /tmp/log.
		file: "test/cassandra-reaper-https-at.yaml", javaCheck: "ok",
		read: func() *sampleRead {
			r := testSample("cassandra", true, DatacenterAvailabilityLocal, 8083, 8084)
			r.Appenders = []string{"console TRACE", "file TRACE /tmp/log/reaper.log"}
			return r
		}(),
		warnings: append([]string{sessionNameWarning}, jmxWarnings...),
		refused:  nil, // CAS-03: Go loads it; cmd/reaper refuses Cassandra storage until it is wired
	},
	{
		file: "test/cassandra-reaper-metrics-test.yaml", javaCheck: "ok",
		read:     testSample("memory", false, DatacenterAvailabilityLocal, 8083, 8084),
		warnings: []string{reporterWarning},
		refused:  memoryJMX,
	},
	{
		file: "test/cassandra-reaper.yaml", javaCheck: "ok",
		read:     testSample("memory", false, DatacenterAvailabilityAll, 8083, 8084),
		warnings: []string{reporterWarning},
		refused:  memoryJMX,
	},
	{
		file: "test/reaper-cassandra-each1-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilityEach, 8083, 8084),
		warnings: append(slices.Clone(cassandraWarnings), reporterWarning),
		refused:  cassandraJMX,
	},
	{
		file: "test/reaper-cassandra-each2-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilityEach, 8085, 8086),
		warnings: append(slices.Clone(cassandraWarnings), reporterWarning),
		refused:  cassandraJMX,
	},
	{
		file: "test/reaper-cassandra-sidecar1-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilitySidecar, 8083, 8084),
		warnings: []string{sessionNameWarning, reporterWarning},
		refused:  cassandraJMX,
	},
	{
		file: "test/reaper-cassandra-sidecar2-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilitySidecar, 8085, 8086),
		warnings: []string{sessionNameWarning, reporterWarning},
		refused:  cassandraJMX,
	},
	{
		// Java and Go refuse alike: the key ccassandra (cassandra misspelt).
		file:      "test/reaper-cassandra-sidecar3-at.yaml",
		javaCheck: "reaper-cassandra-sidecar3-at.yaml has an error:\n  * Unrecognized field at: ccassandra",
		readErr:   "ccassandra: Unrecognized field",
	},
	{
		file: "test/reaper-cassandra-sidecar4-at.yaml", javaCheck: "ok",
		read:     testSample("cassandra", false, DatacenterAvailabilitySidecar, 8089, 8090),
		warnings: append(slices.Clone(cassandraWarnings), reporterWarning),
		refused:  cassandraJMX,
	},
}

// readJavaCheck is the outcome of Java's check in capture file name: "ok" when it exited 0,
// else its message lines (the "has an error" header and its items, without "Did you mean").
func readJavaCheck(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaSamplesAbs, name))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	exit := ""
	for _, l := range lines {
		if strings.HasPrefix(l, "exit ") {
			exit = l
		}
	}
	if exit == "exit 0" {
		return "ok"
	}
	var msg []string
	for _, l := range lines {
		if msg == nil && !strings.HasSuffix(l, " has an error:") && !strings.HasSuffix(l, " has the following errors:") {
			continue
		}
		if l == "" || strings.HasPrefix(l, "    Did you mean?:") || strings.HasPrefix(l, "\tat ") {
			break
		}
		msg = append(msg, l)
	}
	if msg == nil {
		t.Fatalf("%s: %s and no message", name, exit)
	}
	return strings.Join(msg, "\n")
}

// readSample runs the read layer (DecodeSource, Substitute, yamldoc.Parse, FromYAML) on a sample.
func readSample(t *testing.T, file string) (*Config, []Warning, error) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaSamplesAbs, file))
	if err != nil {
		t.Fatal(err)
	}
	src, err := Substitute(DecodeSource(b), envOf(javaSampleEnv))
	if err != nil {
		return nil, nil, err
	}
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		return nil, nil, err
	}
	return FromYAML(root)
}

// appenderLine is "[<logger>: ]<type> <threshold>[ <currentLogFilename>]".
func appenderLine(prefix string, a logging.Appender) string {
	s := prefix + a.Type + " " + levelName(a.Threshold)
	if a.File != nil {
		s += " " + a.File.CurrentLogFilename
	}
	return s
}

// summarize is cfg's key fields (sampleRead).
func summarize(cfg *Config) *sampleRead {
	connectors := func(cs []Connector) []string {
		var out []string
		for _, c := range cs {
			out = append(out, fmt.Sprintf("%s %d %s", c.Type, c.Port, c.BindHost))
		}
		return out
	}
	r := &sampleRead{
		StorageType: cfg.StorageType, PersistenceStoragePath: cfg.PersistenceStoragePath,
		HTTPManagement: cfg.HTTPManagement.Enabled, Datacenter: cfg.DatacenterAvailability,
		App: connectors(cfg.Server.ApplicationConnectors), Admin: connectors(cfg.Server.AdminConnectors),
		AccessControl: cfg.AccessControl.Enabled,
	}
	for _, u := range cfg.AccessControl.Users {
		r.Users = append(r.Users, strings.Join(append([]string{u.Username}, u.Roles...), " "))
	}
	for _, a := range cfg.Logging.Appenders {
		r.Appenders = append(r.Appenders, appenderLine("", a))
	}
	for _, l := range cfg.Logging.Loggers {
		for _, a := range l.Appenders {
			r.Appenders = append(r.Appenders, appenderLine(l.Name+": ", a))
		}
	}
	return r
}

// validateAll is every refusal of validateFile on cfg: the first, then the next once the
// setting it names is patched, and so on.
func validateAll(t *testing.T, cfg *Config) []string {
	t.Helper()
	var paths []string
	for range len(javaSamplePatch) + 1 {
		err := validateFile(cfg)
		if err == nil {
			return paths
		}
		var se *StartupError
		if !errors.As(err, &se) {
			t.Fatalf("validateFile: %T %v, want a *StartupError", err, err)
		}
		reason, ok := javaSampleReasons[se.Var]
		if !ok {
			t.Fatalf("finding: validateFile refuses at %s, which no ledger reason covers: %v", se.Var, err)
		}
		t.Logf("refused at %s: %s", se.Var, reason)
		paths = append(paths, se.Var)
		javaSamplePatch[se.Var](t, cfg)
	}
	t.Fatalf("validateFile still refuses after %v", paths)
	return nil
}

func TestJavaSamples(t *testing.T) {
	for _, s := range javaSamples {
		t.Run(s.file, func(t *testing.T) {
			java := readJavaCheck(t, strings.TrimSuffix(s.file, ".yaml")+".check")
			if java != s.javaCheck {
				t.Fatalf("Java's check: capture says\n%s\ntable says\n%s", java, s.javaCheck)
			}
			cfg, warnings, err := readSample(t, s.file)
			var got []string
			for _, w := range warnings {
				got = append(got, w.Var+": "+w.Message)
			}
			if len(got) != len(s.warnings) {
				t.Errorf("warnings:\n%s\nwant prefixes:\n%s", strings.Join(got, "\n"), strings.Join(s.warnings, "\n"))
			} else {
				for i := range got {
					if !strings.HasPrefix(got[i], s.warnings[i]) {
						t.Errorf("warning %d: got %q, want prefix %q", i, got[i], s.warnings[i])
					}
				}
			}
			if s.read == nil {
				if err == nil || err.Error() != s.readErr {
					t.Fatalf("read: got %v, want %s (Java: %s)", err, s.readErr, java)
				}
				if java == "ok" {
					t.Errorf("finding: Go's read refuses (%v) where Java's check passes", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("read: %v (Java: %s)", err, java)
			}
			if java != "ok" {
				t.Errorf("finding: Go reads a file Java's check refuses:\n%s", java)
			}
			if got := summarize(cfg); !reflect.DeepEqual(got, s.read) {
				t.Errorf("read:\n got %+v\nwant %+v", got, s.read)
			}
			if got := validateAll(t, cfg); !slices.Equal(got, s.refused) {
				t.Errorf("validateFile refuses at %v, want %v", got, s.refused)
			}
			if slices.Contains(s.refused, "storageType") && (isSQLiteStorage(s.read.StorageType) || isCassandraStorage(s.read.StorageType)) {
				t.Errorf("storageType %q refused: Go supports it", s.read.StorageType)
			}
		})
	}
}

// FromFile, the whole chain from the directory Java's check ran in (relative names): a file
// Java refuses prints Java's message; any other is refused at its first validation refusal.
func TestJavaSamples_fromFile(t *testing.T) {
	for _, s := range javaSamples {
		t.Run(s.file, func(t *testing.T) {
			name := inSampleDir(t, s.file)
			_, _, err := FromFile(name, envOf(javaSampleEnv))
			var fe *FileError
			if len(s.refused) > 0 && !errors.As(err, &fe) {
				t.Fatalf("got %T %v, want a *FileError", err, err)
			}
			if s.read == nil {
				if err.Error() != s.javaCheck {
					t.Errorf("got\n%s\nwant Java's\n%s", err, s.javaCheck)
				}
				return
			}
			if len(s.refused) == 0 {
				if err != nil {
					t.Errorf("got %v, want no refusal", err)
				}
				return
			}
			var se *StartupError
			if !errors.As(err, &se) || se.Var != s.refused[0] {
				t.Errorf("got %v, want a refusal at %v", err, s.refused)
			}
		})
	}
}

// inSampleDir changes into a new directory holding a copy of the sample, and returns its name.
func inSampleDir(t *testing.T, file string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaSamplesAbs, file))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	name := filepath.Base(file)
	if err := os.WriteFile(name, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// The table covers every copied sample and nothing else; every sample has its capture, every
// reason its patch.
func TestJavaSamples_everyFileCovered(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(javaSamplesDir, "*", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var onDisk, inTable []string
	for _, f := range files {
		rel, _ := filepath.Rel(javaSamplesDir, f)
		onDisk = append(onDisk, filepath.ToSlash(rel))
		if _, err := os.Stat(strings.TrimSuffix(f, ".yaml") + ".check"); err != nil {
			t.Errorf("%s has no capture: %v", rel, err)
		}
	}
	for _, s := range javaSamples {
		inTable = append(inTable, s.file)
	}
	slices.Sort(onDisk)
	slices.Sort(inTable)
	if !slices.Equal(onDisk, inTable) {
		t.Errorf("samples on disk:\n%s\nin the table:\n%s", strings.Join(onDisk, "\n"), strings.Join(inTable, "\n"))
	}
	for path := range javaSampleReasons {
		if javaSamplePatch[path] == nil {
			t.Errorf("reason %s has no patch", path)
		}
	}
	if len(javaSamplePatch) != len(javaSampleReasons) {
		t.Errorf("%d patches for %d reasons", len(javaSamplePatch), len(javaSampleReasons))
	}
	if len(onDisk) != 18 {
		t.Errorf("%d samples, want master's 18 (5 packaged, 13 test resources)", len(onDisk))
	}
}

// No outcome prints a value of the environment: FromFile's errors, the read layer's errors
// and warnings.
func TestJavaSamples_noSecretInOutcomes(t *testing.T) {
	for _, s := range javaSamples {
		t.Run(s.file, func(t *testing.T) {
			var texts []string
			_, warnings, err := readSample(t, s.file)
			if err != nil {
				texts = append(texts, err.Error())
			}
			for _, w := range warnings {
				texts = append(texts, w.Var+": "+w.Message)
			}
			name := inSampleDir(t, s.file)
			if _, warnings, err := FromFile(name, envOf(javaSampleEnv)); err != nil {
				texts = append(texts, err.Error())
			} else {
				for _, w := range warnings {
					texts = append(texts, w.Var+": "+w.Message)
				}
			}
			for _, text := range texts {
				for _, secret := range javaSampleSecrets {
					if strings.Contains(text, secret) {
						t.Errorf("an outcome prints %q:\n%s", secret, text)
					}
				}
			}
		})
	}
}

// The read layer touches no file: nothing appears in the working directory, and no log file a
// sample names (nor its directory) is created or changed.
func TestJavaSamples_readLeavesNoFile(t *testing.T) {
	for _, s := range javaSamples {
		t.Run(s.file, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			b, err := os.ReadFile(filepath.Join(javaSamplesAbs, s.file))
			if err != nil {
				t.Fatal(err)
			}
			var paths []string
			for _, l := range strings.Split(string(b), "\n") {
				for _, key := range []string{"currentLogFilename:", "archivedLogFilenamePattern:"} {
					if _, v, ok := strings.Cut(l, key); ok {
						p := strings.TrimSpace(v)
						paths = append(paths, p, filepath.Dir(p))
					}
				}
			}
			before := statAll(paths)
			_, _, _ = readSample(t, s.file)
			if after := statAll(paths); !reflect.DeepEqual(before, after) {
				t.Errorf("files changed:\nbefore %v\nafter  %v", before, after)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
				t.Errorf("working directory holds %v (%v)", entries, err)
			}
		})
	}
}

// statAll is each path's size and modification time, or "absent".
func statAll(paths []string) map[string]string {
	out := map[string]string{}
	for _, p := range paths {
		fi, err := os.Stat(p)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			out[p] = "absent"
		case err != nil:
			out[p] = err.Error()
		default:
			out[p] = fmt.Sprint(fi.Size(), " ", fi.ModTime().Format(time.RFC3339Nano))
		}
	}
	return out
}

// javaSamplesAbs is javaSamplesDir made absolute, for tests that change the working directory.
var javaSamplesAbs = func() string {
	abs, err := filepath.Abs(javaSamplesDir)
	if err != nil {
		panic(err)
	}
	return abs
}()

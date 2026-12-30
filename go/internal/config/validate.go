package config

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

// StartupError is a configuration Go Reaper refuses to start on. Message is one paragraph:
// what is wrong, then what to do.
type StartupError struct{ Var, Message string }

func (e *StartupError) Error() string { return e.Var + ": " + e.Message }

// dbFileName is the SQLite file storage.Open keeps in the storage directory (RGO-07).
const dbFileName = "reaper.db"

// eclipseStorePrefix marks EclipseStore data (EclipseStoreToSqliteMigration.hasEclipseStoreData).
const eclipseStorePrefix = "channel_"

// Validate refuses configurations Go Reaper cannot serve faithfully. The first failing check
// wins; the error is a *StartupError naming the REAPER_* variable to change (Docker mode). It
// reads the storage directory but never writes to it.
func Validate(cfg *Config) error { return validate(cfg, envNames) }

// validateFile is Validate in file mode: its errors name YAML paths and file keys.
func validateFile(cfg *Config) error { return validate(cfg, fileNames) }

// validateNames are what Validate's refusals name in one mode: where each check's setting is
// (a variable or a YAML path), and the end of the messages that say what to set.
type validateNames struct {
	storageType, httpManagement, datacenter, storageDir, truststores string
	storageHint, jmxHint, dirHint                                    string
}

var envNames = validateNames{
	storageType: envStorageType, httpManagement: envHTTPManagementEnable, datacenter: envDatacenterAvailability,
	storageDir: envMemoryStorageDirectory, truststores: envHTTPManagementTruststoresDir,
	storageHint: "Set REAPER_STORAGE_TYPE=memory (or sqlite) and point REAPER_MEMORY_STORAGE_DIRECTORY at a persistent volume, " +
		"or set REAPER_STORAGE_TYPE=cassandra.",
	jmxHint: "REAPER_HTTP_MANAGEMENT_ENABLE=true (k8ssandra-operator: set spec.reaper.httpManagement.enabled).",
	dirHint: "Set REAPER_STORAGE_TYPE=memory " +
		"(lower case: the image writes the directory only then) and REAPER_MEMORY_STORAGE_DIRECTORY to a persistent directory.",
}

var fileNames = validateNames{
	storageType: "storageType", httpManagement: "httpManagement.enabled", datacenter: "datacenterAvailability",
	storageDir: "persistenceStoragePath", truststores: "httpManagement.truststoresDir",
	storageHint: "Set storageType: memory and persistenceStoragePath to a persistent directory, or storageType: cassandra.",
	jmxHint:     "httpManagement.enabled: true.",
	dirHint:     "Set persistenceStoragePath to a persistent directory.",
}

func validate(cfg *Config, n validateNames) error {
	cassandra := isCassandraStorage(cfg.StorageType)
	if !cassandra && !isSQLiteStorage(cfg.StorageType) {
		// Java: InitializeStorage.initializeStorageBackend ("invalid storage type: ...")
		return &StartupError{n.storageType, fmt.Sprintf("storage type %q is not supported: Go Reaper supports memory (SQLite) "+
			"and cassandra storage. ", cfg.StorageType) + n.storageHint}
	}
	if !cfg.HTTPManagement.Enabled {
		return &StartupError{n.httpManagement, "JMX is not supported by Go Reaper. Enable the Management API with " + n.jmxHint}
	}
	switch dc := cfg.DatacenterAvailability; dc {
	case DatacenterAvailabilityEach, DatacenterAvailabilitySidecar:
		if !cassandra {
			// Java: ReaperApplication.run's preconditions (testdata/yaml/cassandra-dc-*-memory.log)
			return &StartupError{n.datacenter, fmt.Sprintf("Cassandra backend storage is the only one allowing %s "+
				"datacenter availability modes.", dc)}
		}
	}
	if !cassandra {
		if err := validateSQLite(cfg, n); err != nil {
			return err
		}
	}
	// Java parity: ReaperApplication.checkConfiguration.
	if td := cfg.HTTPManagement.TruststoresDir; td != "" {
		if _, err := os.Stat(td); err != nil {
			return &StartupError{n.truststores,
				"HttpManagement truststores directory is configured as " + td + " but it does not exist"}
		}
	}
	return nil
}

// validateSQLite refuses SQLite storage without a usable storage directory.
func validateSQLite(cfg *Config, n validateNames) error {
	// Java parity: InitializeStorage refuses memory storage without persistenceStoragePath.
	dir := cfg.PersistenceStoragePath
	if dir == "" {
		return &StartupError{n.storageDir, `no storage directory is configured; Java refuses this too ` +
			`("persistenceStoragePath is required for memory storage type"). ` + n.dirHint}
	}
	if hasEclipseStoreOnly(dir) {
		return &StartupError{n.storageDir, dir + " holds EclipseStore data and no reaper.db. Go Reaper cannot read " +
			"EclipseStore. Start Java Reaper 4.2.0 or later once on this volume: it converts the data to SQLite (reaper.db). " +
			"Then switch to Go Reaper."}
	}
	return nil
}

func isSQLiteStorage(storageType string) bool {
	return strings.EqualFold(storageType, "memory") || strings.EqualFold(storageType, "sqlite")
}

// hasEclipseStoreOnly reports whether dir holds a channel_* entry and no reaper.db. A directory
// that can't be listed (missing, not a directory, unreadable) reports false: a missing one is a
// fresh install, and storage.Open reports the others.
func hasEclipseStoreOnly(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	eclipse := false
	for _, e := range entries {
		if e.Name() == dbFileName {
			return false
		}
		if strings.HasPrefix(e.Name(), eclipseStorePrefix) {
			eclipse = true
		}
	}
	return eclipse
}

// ignoredReasons gives, per IgnoredVars entry name, why Go Reaper ignores it.
var ignoredReasons = map[string]string{
	"REAPER_CASS_":                 "Cassandra storage is not supported",
	"REAPER_JMX_":                  "JMX is not supported",
	"JMX_ADDRESS_TRANSLATOR_":      "JMX is not supported",
	"REAPER_DB_":                   "external database storage is not supported",
	"REAPER_METRICS_":              "Dropwizard metrics reporters are not supported; use the Prometheus endpoint",
	"REAPER_HEAP_SIZE":             "there is no JVM",
	"JAVA_OPTS":                    "there is no JVM",
	"REAPER_TMP_DIRECTORY":         "there is no JVM",
	"REAPER_SKIP_SCHEMA_MIGRATION": "schema migrations always run on SQLite",
	"REAPER_REPAIR_RUN_THREADS":    "Go runs one goroutine per repair and segment runner; concurrency is limited by REAPER_MAX_PARALLEL_REPAIRS and one segment per node",
}

// IgnoredVarWarnings returns one Warning, in name order, for each variable in environ
// ("NAME=value" entries) that Go Reaper ignores and that differs from its image default.
// REAPER_CASS_* and REAPER_SKIP_SCHEMA_MIGRATION are skipped when cfg's storage is not SQLite:
// Cassandra storage reads them, and Validate refuses other storage types.
// Values never appear in the messages: they may hold passwords.
func IgnoredVarWarnings(environ []string, cfg *Config) []Warning {
	env := environMap(environ)
	names := make([]string, 0, len(env))
	for n := range env {
		names = append(names, n)
	}
	sort.Strings(names)
	var out []Warning
	for _, name := range names {
		spec, ok := ignoredSpec(name)
		if !ok {
			continue
		}
		if readByCassandra(name, cfg) {
			continue
		}
		if env[name] == ImageDefault(name) {
			continue
		}
		if name == "JAVA_OPTS" && cfg.Cassandra != nil && cfg.Cassandra.SSL { // its javax.net.ssl flags are read
			if _, flags := ParseJavaOpts(env[name]); len(flags) > 0 {
				out = append(out, Warning{Var: name, Message: fmt.Sprintf("JAVA_OPTS holds flags Go Reaper ignores (%s): %s",
					ignoredReasons[name], strings.Join(flags, ", "))})
			}
			continue
		}
		out = append(out, Warning{Var: name, Message: fmt.Sprintf("%s is set but ignored by Go Reaper (%s)", name, ignoredReasons[spec.Name])})
	}
	return out
}

// readByCassandra reports whether name is an IgnoredVars variable that cfg's storage reads:
// Cassandra storage does, and Validate refuses the types that are neither it nor SQLite.
func readByCassandra(name string, cfg *Config) bool {
	return (strings.HasPrefix(name, "REAPER_CASS_") || name == "REAPER_SKIP_SCHEMA_MIGRATION") && !isSQLiteStorage(cfg.StorageType)
}

// environMap turns "NAME=value" entries into a map. Entries without "=" are skipped; for a
// repeated name the first entry wins, as in os.Getenv.
func environMap(environ []string) map[string]string {
	m := make(map[string]string, len(environ))
	for _, kv := range environ {
		name, value, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if _, seen := m[name]; !seen {
			m[name] = value
		}
	}
	return m
}

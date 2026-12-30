package config

import (
	"log/slog"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

func envOf(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

// defaultConfig is the ticket's default column written out in full: Docker mode's Config for an
// empty environment.
func defaultConfig() *Config {
	return &Config{
		SegmentCountPerNode:                    64,
		RepairThreadCount:                      1,  // CFG-05: getter fallback, not in the image's YAML
		ClusterTimeoutInDays:                   7,  // CFG-05: getter fallback, not in the image's YAML
		RepairRunThreadCount:                   15, // CFG-05: REAPER_REPAIR_RUN_THREADS, read and ignored
		RepairParallelism:                      core.RepairParallelismDatacenterAware,
		RepairIntensity:                        0.9,
		MaxPendingCompactions:                  20,
		ScheduleDaysBetween:                    7,
		HangingRepairTimeoutMins:               30,
		StorageType:                            "memory",
		EnableCrossOrigin:                      true,
		IncrementalRepair:                      false,
		SubrangeIncrementalRepair:              false,
		BlacklistTwcsTables:                    false,
		EnableDynamicSeedList:                  true,
		RepairManagerSchedulingIntervalSeconds: 30,
		UseAddressTranslator:                   false,
		MaxParallelRepairs:                     2,
		ScheduleRetryOnError:                   false,
		ScheduleRetryDelay:                     time.Hour,
		PurgeRecordsAfterInDays:                30,
		NumberOfRunsToKeepPerUnit:              50,
		PercentRepairedCheckIntervalMinutes:    30,
		DatacenterAvailability:                 DatacenterAvailabilityAll,
		PersistenceStoragePath:                 "/var/lib/cassandra-reaper/storage",
		EnableConcurrentMigrations:             true, // CAS-03: getter default (absent_all), not in the image's YAML
		AutoScheduling: AutoScheduling{
			Enabled:                    false,
			InitialDelayPeriod:         15 * time.Second,
			PeriodBetweenPolls:         10 * time.Minute,
			TimeBeforeFirstSchedule:    5 * time.Minute,
			ScheduleSpreadPeriod:       6 * time.Hour,
			Adaptive:                   true,
			Incremental:                false,
			PercentUnrepairedThreshold: 10,
			ExcludedKeyspaces:          []string{},
			ExcludedClusters:           []string{},
		},
		HTTPManagement: HTTPManagement{
			Enabled:            false,
			ManagementAPIPort:  8080,
			MgmtAPIMetricsPort: 9000,
			MetricsTLSEnabled:  false,
		},
		AccessControl: AccessControl{
			Enabled:        true,
			SessionTimeout: 10 * time.Minute,
			JWTSecret:      "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm",
			Users:          []User{{Username: "", Password: "", Roles: []string{"operator"}}},
		},
		Server: Server{
			ApplicationConnectors: []Connector{{Type: "http", Port: 8080, BindHost: "0.0.0.0"}},
			AdminConnectors:       []Connector{{Type: "http", Port: 8081, BindHost: "0.0.0.0"}},
			ShutdownGracePeriod:   30 * time.Second,
		},
		// CFG-15 (decided change 1): the image's console pattern, no longer Go's text format.
		Logging: logging.Config{
			Level: slog.LevelInfo,
			Appenders: []logging.Appender{{Type: "console", Threshold: slog.LevelInfo, LogFormat: imagePattern,
				TimeZone: time.UTC, Target: "stdout"}},
		},
	}
}

// REAPER_REPAIR_RUN_THREADS is ignored (concurrency-caps decision): its value is never used.
// CFG-15 (option A): an invalid value is refused, as Java's image refuses it (Jackson binds
// repairRunThreadCount to an int; master jar: "Incorrect type of value at: repairRunThreadCount").
// Load loaded it.
func TestLoad_repairRunThreadsIgnored(t *testing.T) {
	_, _, err := FromImage(envOf(map[string]string{"REAPER_REPAIR_RUN_THREADS": "x"}))
	if !namesVar(err, "REAPER_REPAIR_RUN_THREADS") {
		t.Errorf("err = %v, want one naming REAPER_REPAIR_RUN_THREADS", err)
	}
	c, _ := mustLoad(t, map[string]string{"REAPER_REPAIR_RUN_THREADS": "7"})
	want := defaultConfig()
	want.RepairRunThreadCount = 7
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got\n%+v\nwant defaults with 7", c)
	}
}

// mustLoad is FromImage, Docker mode's pipeline since CFG-15 (Load was deleted then).
func mustLoad(t *testing.T, env map[string]string) (*Config, []Warning) {
	t.Helper()
	c, w, err := FromImage(envOf(env))
	if err != nil {
		t.Fatalf("FromImage(%v): %v", env, err)
	}
	return c, w
}

func TestLoad_defaults(t *testing.T) {
	c, w := mustLoad(t, nil)
	if want := defaultConfig(); !reflect.DeepEqual(c, want) {
		t.Errorf("FromImage(empty) =\n%+v\nwant\n%+v", c, want)
	}
	if len(w) != 0 {
		t.Errorf("warnings = %v, want none", w)
	}
}

func TestLoad_imageEnvironment(t *testing.T) {
	c, w := mustLoad(t, dockerfileEnv(t))
	if want := defaultConfig(); !reflect.DeepEqual(c, want) {
		t.Errorf("FromImage(image env) =\n%+v\nwant\n%+v", c, want)
	}
	if len(w) != 0 {
		t.Errorf("warnings = %v, want none", w)
	}
}

func TestLoad_eachVariable(t *testing.T) {
	valid := []struct {
		name, value string
		mutate      func(*Config)
	}{
		{"REAPER_SEGMENT_COUNT_PER_NODE", "16", func(c *Config) { c.SegmentCountPerNode = 16 }},
		{"REAPER_REPAIR_PARALELLISM", "PARALLEL", func(c *Config) { c.RepairParallelism = core.RepairParallelismParallel }},
		{"REAPER_REPAIR_PARALELLISM", "SEQUENTIAL", func(c *Config) { c.RepairParallelism = core.RepairParallelismSequential }},
		{"REAPER_REPAIR_INTENSITY", "0.0001", func(c *Config) { c.RepairIntensity = 0.0001 }},
		{"REAPER_REPAIR_INTENSITY", "1", func(c *Config) { c.RepairIntensity = 1 }},
		{"REAPER_MAX_PENDING_COMPACTIONS", "5", func(c *Config) { c.MaxPendingCompactions = 5 }},
		{"REAPER_SCHEDULE_DAYS_BETWEEN", "1", func(c *Config) { c.ScheduleDaysBetween = 1 }},
		{"REAPER_HANGING_REPAIR_TIMEOUT_MINS", "90", func(c *Config) { c.HangingRepairTimeoutMins = 90 }},
		{"REAPER_STORAGE_TYPE", "SQLite", func(c *Config) { c.StorageType = "SQLite" }}, // Go-only alias (RGO-03) keeps the directory
		{"REAPER_ENABLE_CROSS_ORIGIN", "false", func(c *Config) { c.EnableCrossOrigin = false }},
		{"REAPER_ENABLE_CROSS_ORIGIN", "TRUE", func(c *Config) { c.EnableCrossOrigin = true }},
		{"REAPER_ENABLE_CROSS_ORIGIN", "yes", func(c *Config) { c.EnableCrossOrigin = true }}, // CFG-15: Java reads YAML 1.1's yes as true
		{"REAPER_INCREMENTAL_REPAIR", "true", func(c *Config) { c.IncrementalRepair = true }},
		{"REAPER_SUBRANGE_INCREMENTAL", "True", func(c *Config) { c.SubrangeIncrementalRepair = true }},
		{"REAPER_BLACKLIST_TWCS", "true", func(c *Config) { c.BlacklistTwcsTables = true }},
		{"REAPER_ENABLE_DYNAMIC_SEED_LIST", "false", func(c *Config) { c.EnableDynamicSeedList = false }},
		{"REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS", "10", func(c *Config) { c.RepairManagerSchedulingIntervalSeconds = 10 }},
		{"REAPER_USE_ADDRESS_TRANSLATOR", "true", func(c *Config) { c.UseAddressTranslator = true }},
		{"REAPER_MAX_PARALLEL_REPAIRS", "8", func(c *Config) { c.MaxParallelRepairs = 8 }},
		{"REAPER_SCHEDULE_RETRY_ON_ERROR", "true", func(c *Config) { c.ScheduleRetryOnError = true }},
		{"REAPER_SCHEDULE_RETRY_DELAY", "PT30M", func(c *Config) { c.ScheduleRetryDelay = 30 * time.Minute }},
		{"REAPER_PURGE_RECORDS_AFTER_IN_DAYS", "0", func(c *Config) { c.PurgeRecordsAfterInDays = 0 }},
		{"REAPER_DATACENTER_AVAILABILITY", "LOCAL", func(c *Config) { c.DatacenterAvailability = DatacenterAvailabilityLocal }},
		{"REAPER_DATACENTER_AVAILABILITY", "EACH", func(c *Config) { c.DatacenterAvailability = DatacenterAvailabilityEach }},
		{"REAPER_DATACENTER_AVAILABILITY", "SIDECAR", func(c *Config) { c.DatacenterAvailability = DatacenterAvailabilitySidecar }},
		{"REAPER_MEMORY_STORAGE_DIRECTORY", "/data", func(c *Config) { c.PersistenceStoragePath = "/data" }},
		{"REAPER_AUTO_SCHEDULING_ENABLED", "true", func(c *Config) { c.AutoScheduling.Enabled = true }},
		{"REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD", "PT1M", func(c *Config) { c.AutoScheduling.InitialDelayPeriod = time.Minute }},
		{"REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS", "PT1H", func(c *Config) { c.AutoScheduling.PeriodBetweenPolls = time.Hour }},
		{"REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE", "P1D", func(c *Config) { c.AutoScheduling.TimeBeforeFirstSchedule = 24 * time.Hour }},
		{"REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD", "PT0S", func(c *Config) { c.AutoScheduling.ScheduleSpreadPeriod = 0 }},
		{"REAPER_AUTO_SCHEDULING_ADAPTIVE", "false", func(c *Config) { c.AutoScheduling.Adaptive = false }},
		{"REAPER_AUTO_SCHEDULING_INCREMENTAL", "true", func(c *Config) { c.AutoScheduling.Incremental = true }},
		{"REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD", "25", func(c *Config) { c.AutoScheduling.PercentUnrepairedThreshold = 25 }},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES", "[ks1, ks2]", func(c *Config) { c.AutoScheduling.ExcludedKeyspaces = []string{"ks1", "ks2"} }},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS", `["c1"]`, func(c *Config) { c.AutoScheduling.ExcludedClusters = []string{"c1"} }},
		{"REAPER_HTTP_MANAGEMENT_ENABLE", "true", func(c *Config) { c.HTTPManagement.Enabled = true }},
		{"REAPER_HTTP_MANAGEMENT_PORT", "8443", func(c *Config) { c.HTTPManagement.ManagementAPIPort = 8443 }},
		{"REAPER_MGMT_API_METRICS_PORT", "9100", func(c *Config) { c.HTTPManagement.MgmtAPIMetricsPort = 9100 }},
		{"REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH", "/ks", func(c *Config) { c.HTTPManagement.Keystore = "/ks" }},
		{"REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH", "/ts", func(c *Config) { c.HTTPManagement.Truststore = "/ts" }},
		{"REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR", "/tsd", func(c *Config) { c.HTTPManagement.TruststoresDir = "/tsd" }},
		{"REAPER_MGMT_API_METRICS_TLS", "true", func(c *Config) { c.HTTPManagement.MetricsTLSEnabled = true }},
		{"REAPER_AUTH_ENABLED", "false", func(c *Config) { c.AccessControl.Enabled = false }},
		{"JWT_SECRET", "s3cret", func(c *Config) { c.AccessControl.JWTSecret = "s3cret" }},
		{"REAPER_AUTH_USER", "admin", func(c *Config) { c.AccessControl.Users[0].Username = "admin" }},
		{"REAPER_AUTH_PASSWORD", "pw", func(c *Config) { c.AccessControl.Users[0].Password = "pw" }},
		{"REAPER_SERVER_APP_PORT", "9080", func(c *Config) { c.Server.ApplicationConnectors[0].Port = 9080 }},
		{"REAPER_SERVER_APP_BIND_HOST", "127.0.0.1", func(c *Config) { c.Server.ApplicationConnectors[0].BindHost = "127.0.0.1" }},
		{"REAPER_SERVER_ADMIN_PORT", "9081", func(c *Config) { c.Server.AdminConnectors[0].Port = 9081 }},
		{"REAPER_LOGGING_ROOT_LEVEL", "DEBUG", func(c *Config) { c.Logging.Level = slog.LevelDebug }},
		{"REAPER_LOGGING_ROOT_LEVEL", "info", func(c *Config) { c.Logging.Level = slog.LevelInfo }},
		{"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD", "WARN", func(c *Config) { c.Logging.Appenders[0].Threshold = slog.LevelWarn }},
		{"REAPER_SEGMENT_COUNT_PER_NODE", " 64 ", func(*Config) {}},
		// CFG-15 (option A): values Load refused that Java's image reads (YAML 1.1 booleans, fuzzy
		// enums, numbers Jackson coerces, durations past Go's range, unknown log levels).
		{"REAPER_REPAIR_PARALELLISM", "datacenter_aware", func(*Config) {}},
		{"REAPER_REPAIR_PARALELLISM", "DC_PARALLEL", func(*Config) {}},
		{"REAPER_MAX_PENDING_COMPACTIONS", "1.5", func(c *Config) { c.MaxPendingCompactions = 1 }},
		{"REAPER_SCHEDULE_DAYS_BETWEEN", "0x7", func(*Config) {}},
		{"REAPER_INCREMENTAL_REPAIR", "yes", func(c *Config) { c.IncrementalRepair = true }},
		{"REAPER_SUBRANGE_INCREMENTAL", "1", func(c *Config) { c.SubrangeIncrementalRepair = true }},
		{"REAPER_BLACKLIST_TWCS", "on", func(c *Config) { c.BlacklistTwcsTables = true }},
		{"REAPER_ENABLE_DYNAMIC_SEED_LIST", "no", func(c *Config) { c.EnableDynamicSeedList = false }},
		{"REAPER_SCHEDULE_RETRY_ON_ERROR", "0", func(*Config) {}},
		{"REAPER_DATACENTER_AVAILABILITY", "each", func(c *Config) { c.DatacenterAvailability = DatacenterAvailabilityEach }},
		{"REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD", "PT9999999999H", func(c *Config) { c.AutoScheduling.ScheduleSpreadPeriod = math.MaxInt64 }},
		{"REAPER_AUTO_SCHEDULING_INCREMENTAL", "2", func(c *Config) { c.AutoScheduling.Incremental = true }},
		{"REAPER_HTTP_MANAGEMENT_ENABLE", "1", func(c *Config) { c.HTTPManagement.Enabled = true }},
		{"REAPER_MGMT_API_METRICS_PORT", "9000.0", func(*Config) {}},
		{"REAPER_AUTH_ENABLED", "off", func(c *Config) { c.AccessControl.Enabled = false }},
		{"REAPER_LOGGING_ROOT_LEVEL", "VERBOSE", func(*Config) {}},               // logback: an unknown level is INFO
		{"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD", "FINE", func(*Config) {}}, // the same
	}
	for _, v := range valid {
		t.Run(v.name+"="+v.value, func(t *testing.T) {
			c, _ := mustLoad(t, map[string]string{v.name: v.value})
			want := defaultConfig()
			v.mutate(want)
			if !reflect.DeepEqual(c, want) {
				t.Errorf("got\n%+v\nwant\n%+v", c, want)
			}
		})
	}

	malformed := []struct{ name, value string }{
		{"REAPER_SEGMENT_COUNT_PER_NODE", "lots"},
		{"REAPER_REPAIR_INTENSITY", "0"},
		{"REAPER_REPAIR_INTENSITY", "1.1"},
		{"REAPER_REPAIR_INTENSITY", "-0.5"},
		{"REAPER_REPAIR_INTENSITY", "high"},
		{"REAPER_HANGING_REPAIR_TIMEOUT_MINS", "30m"},
		{"REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS", "30s"},
		{"REAPER_USE_ADDRESS_TRANSLATOR", "y"},
		{"REAPER_MAX_PARALLEL_REPAIRS", "two"},
		{"REAPER_SCHEDULE_RETRY_DELAY", "1h"},
		{"REAPER_PURGE_RECORDS_AFTER_IN_DAYS", "30d"},
		{"REAPER_AUTO_SCHEDULING_ENABLED", "enabled"},
		{"REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD", "15s"},
		{"REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS", "PT"},
		{"REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE", "P1W"},
		{"REAPER_AUTO_SCHEDULING_ADAPTIVE", "maybe"},
		{"REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD", "10%"},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES", "ks1"},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS", "[c1"},
		{"REAPER_HTTP_MANAGEMENT_PORT", "http"},
		{"REAPER_MGMT_API_METRICS_TLS", "tls"},
		{"REAPER_SERVER_APP_PORT", "80a"},
		{"REAPER_SERVER_ADMIN_PORT", ":8081"},
		{"REAPER_LOGGING_LOGGERS", "io.cassandrareaper=DEBUG"},
		// CFG-15 (option A): pasted unquoted, :: makes the rendered YAML invalid, as in Java.
		{"REAPER_SERVER_ADMIN_BIND_HOST", "::"},
	}
	for _, m := range malformed {
		t.Run("malformed/"+m.name+"="+m.value, func(t *testing.T) {
			_, _, err := FromImage(envOf(map[string]string{m.name: m.value}))
			if !namesVar(err, m.name) {
				t.Errorf("err = %v, want one starting with %q", err, m.name+": ")
			}
		})
	}
}

// namesVar reports whether err starts with name, the variable it comes from: "name: ...", or,
// since CFG-15, a Bean Validation violation as Dropwizard lists it ("  * name must ...", Java's
// repairIntensity bounds, null and empty checks).
func namesVar(err error, name string) bool {
	return err != nil && (strings.HasPrefix(err.Error(), name+": ") || strings.HasPrefix(err.Error(), "  * "+name+" "))
}

func TestLoad_firstErrorInTableOrder(t *testing.T) {
	_, _, err := FromImage(envOf(map[string]string{
		"REAPER_LOGGING_ROOT_LEVEL":     "nope",
		"REAPER_SEGMENT_COUNT_PER_NODE": "nope",
	}))
	if err == nil || !strings.HasPrefix(err.Error(), "REAPER_SEGMENT_COUNT_PER_NODE: ") {
		t.Errorf("err = %v, want the first variable of the table", err)
	}
	// CFG-15: an unknown root level now loads (INFO, as logback reads it), so the case above has
	// one invalid variable left. Two invalid ones: the first in the rendered document fails, as
	// Jackson stops there (the template's order is the table's for these).
	_, _, err = FromImage(envOf(map[string]string{
		"REAPER_SERVER_APP_PORT":             "nope",
		"REAPER_HANGING_REPAIR_TIMEOUT_MINS": "nope",
	}))
	if err == nil || !strings.HasPrefix(err.Error(), "REAPER_HANGING_REPAIR_TIMEOUT_MINS: ") {
		t.Errorf("err = %v, want the first variable of the document", err)
	}
}

func TestLoad_emptyValues(t *testing.T) {
	// Set to "": YAML null, which Java reads as the getter's fallback, a primitive's 0 or false, a
	// null duration (0), or a string kept as "". CFG-15 (option A): Load gave the image default
	// for several of them; Java's image gives what null gives.
	fallbacks := []struct {
		name   string
		mutate func(*Config)
	}{
		{"REAPER_AUTO_SCHEDULING_ADAPTIVE", func(c *Config) { c.AutoScheduling.Adaptive = false }},
		{"REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD", func(c *Config) { c.AutoScheduling.PercentUnrepairedThreshold = -1 }},
		{"REAPER_ENABLE_CROSS_ORIGIN", func(c *Config) { c.EnableCrossOrigin = false }},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES", func(*Config) {}},
		{"REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS", func(*Config) {}},
		{"REAPER_SEGMENT_COUNT_PER_NODE", func(c *Config) { c.SegmentCountPerNode = 0 }},
		{"REAPER_MAX_PENDING_COMPACTIONS", func(c *Config) { c.MaxPendingCompactions = 0 }},
		{"REAPER_SCHEDULE_DAYS_BETWEEN", func(c *Config) { c.ScheduleDaysBetween = 0 }},
		{"REAPER_SUBRANGE_INCREMENTAL", func(*Config) {}},
		{"REAPER_BLACKLIST_TWCS", func(*Config) {}},
		{"REAPER_ENABLE_DYNAMIC_SEED_LIST", func(c *Config) { c.EnableDynamicSeedList = false }},
		{"REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS", func(c *Config) { c.RepairManagerSchedulingIntervalSeconds = 0 }},
		{"REAPER_USE_ADDRESS_TRANSLATOR", func(*Config) {}},
		{"REAPER_MAX_PARALLEL_REPAIRS", func(c *Config) { c.MaxParallelRepairs = 0 }},
		{"REAPER_SCHEDULE_RETRY_ON_ERROR", func(*Config) {}},
		{"REAPER_SCHEDULE_RETRY_DELAY", func(*Config) {}},
		{"REAPER_PURGE_RECORDS_AFTER_IN_DAYS", func(*Config) {}},
		{"REAPER_DATACENTER_AVAILABILITY", func(*Config) {}},
		{"REAPER_MEMORY_STORAGE_DIRECTORY", func(c *Config) { c.PersistenceStoragePath = "" }},
		{"REAPER_AUTO_SCHEDULING_INCREMENTAL", func(*Config) {}},
		{"REAPER_HTTP_MANAGEMENT_ENABLE", func(*Config) {}},
		{"REAPER_HTTP_MANAGEMENT_PORT", func(*Config) {}},
		{"REAPER_MGMT_API_METRICS_PORT", func(c *Config) { c.HTTPManagement.MgmtAPIMetricsPort = 0 }},
		{"REAPER_MGMT_API_METRICS_TLS", func(*Config) {}},
		{"JWT_SECRET", func(c *Config) { c.AccessControl.JWTSecret = "" }},
		{"REAPER_SERVER_APP_BIND_HOST", func(c *Config) { c.Server.ApplicationConnectors[0].BindHost = "" }},
		{"REAPER_SERVER_ADMIN_BIND_HOST", func(c *Config) { c.Server.AdminConnectors[0].BindHost = "" }},
		{"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD", func(*Config) {}}, // CFG-15: Dropwizard's toLevel(null) is INFO; Load gave ALL
		// CFG-15 (option A): required values Load refused when empty, which Java loads.
		{"REAPER_HANGING_REPAIR_TIMEOUT_MINS", func(c *Config) { c.HangingRepairTimeoutMins = 0 }},
		{"REAPER_INCREMENTAL_REPAIR", func(*Config) {}},
		{"REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD", func(c *Config) { c.AutoScheduling.InitialDelayPeriod = 0 }},
		{"REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS", func(c *Config) { c.AutoScheduling.PeriodBetweenPolls = 0 }},
		{"REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE", func(c *Config) { c.AutoScheduling.TimeBeforeFirstSchedule = 0 }},
		{"REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD", func(c *Config) { c.AutoScheduling.ScheduleSpreadPeriod = 0 }},
		{"REAPER_SERVER_APP_PORT", func(c *Config) { c.Server.ApplicationConnectors[0].Port = 0 }},
		{"REAPER_SERVER_ADMIN_PORT", func(c *Config) { c.Server.AdminConnectors[0].Port = 0 }},
	}
	for _, f := range fallbacks {
		t.Run(f.name, func(t *testing.T) {
			c, _ := mustLoad(t, map[string]string{f.name: ""})
			want := defaultConfig()
			f.mutate(want)
			if !reflect.DeepEqual(c, want) {
				t.Errorf("got\n%+v\nwant\n%+v", c, want)
			}
		})
	}

	// Refused as Java's image refuses them: Bean Validation (CFG-15: Java's messages, the
	// violation's path named after the variable), or a null Java fails to start with (CFG-15:
	// Load gave the image default for the last four).
	required := map[string]string{
		"REAPER_REPAIR_PARALELLISM":      "  * REAPER_REPAIR_PARALELLISM must not be null",
		"REAPER_REPAIR_INTENSITY":        "  * REAPER_REPAIR_INTENSITY must be greater than 0",
		"REAPER_STORAGE_TYPE":            "  * REAPER_STORAGE_TYPE may not be empty",
		"REAPER_LOGGING_ROOT_LEVEL":      "  * REAPER_LOGGING_ROOT_LEVEL must not be null",
		"REAPER_AUTO_SCHEDULING_ENABLED": "REAPER_AUTO_SCHEDULING_ENABLED: is null: Java Reaper fails to start with it (NullPointerException). Set it to true or false.",
		"REAPER_AUTH_ENABLED":            "REAPER_AUTH_ENABLED: is null: Java Reaper fails to start with it (NullPointerException). Set it to true or false.",
		"REAPER_LOGGING_LOGGERS":         "REAPER_LOGGING_LOGGERS: logging.loggers: cannot bind null",
	}
	for name, want := range required {
		t.Run("required/"+name, func(t *testing.T) {
			_, _, err := FromImage(envOf(map[string]string{name: ""}))
			if err == nil || err.Error() != want {
				t.Errorf("err = %v, want %q", err, want)
			}
		})
	}
}

func TestLoad_users(t *testing.T) {
	operator := User{Username: "admin", Password: "apw", Roles: []string{"operator"}}
	reader := User{Username: "ro", Password: "rpw", Roles: []string{"user"}}
	cases := []struct {
		name string
		env  map[string]string
		want []User
	}{
		{"both read vars", map[string]string{"REAPER_AUTH_USER": "admin", "REAPER_AUTH_PASSWORD": "apw", "REAPER_READ_USER": "ro", "REAPER_READ_USER_PASSWORD": "rpw"}, []User{operator, reader}},
		{"read user only", map[string]string{"REAPER_AUTH_USER": "admin", "REAPER_AUTH_PASSWORD": "apw", "REAPER_READ_USER": "ro"}, []User{operator}},
		{"read password only", map[string]string{"REAPER_AUTH_USER": "admin", "REAPER_AUTH_PASSWORD": "apw", "REAPER_READ_USER_PASSWORD": "rpw"}, []User{operator}},
		{"neither", map[string]string{"REAPER_AUTH_USER": "admin", "REAPER_AUTH_PASSWORD": "apw"}, []User{operator}},
		{"quoted values keep spaces", map[string]string{"REAPER_AUTH_USER": " a ", "REAPER_AUTH_PASSWORD": " p "}, []User{{Username: " a ", Password: " p ", Roles: []string{"operator"}}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, _ := mustLoad(t, c.env)
			if !reflect.DeepEqual(cfg.AccessControl.Users, c.want) {
				t.Errorf("Users = %+v, want %+v", cfg.AccessControl.Users, c.want)
			}
			if cfg.AccessControl.SessionTimeout != 10*time.Minute {
				t.Errorf("SessionTimeout = %v", cfg.AccessControl.SessionTimeout)
			}
		})
	}
}

// imageHTTPS is the https application connector configure-server.sh writes. CFG-15 (decided
// change 2): it is read as a file's would be, with Dropwizard's defaults (JKS stores, the
// excluded protocols), no longer through GoTLSDefaults.
func imageHTTPS(keystore, truststore string, clientAuth, disableSNI bool) Connector {
	return Connector{Type: "https", Port: 8080, BindHost: "0.0.0.0", HTTPS: &HTTPSConnector{
		KeyStorePath: keystore, KeyStorePassword: "changeit", KeyStoreType: "JKS",
		TrustStorePath: truststore, TrustStorePassword: "changeit", TrustStoreType: "JKS",
		NeedClientAuth: clientAuth, DisableSNIHostCheck: disableSNI,
		ExcludedProtocols: []string{"SSL.*", "TLSv1", `TLSv1\.1`},
	}}
}

func TestLoad_serverTLS(t *testing.T) {
	plain := []Connector{{Type: "http", Port: 8080, BindHost: "0.0.0.0"}}
	c, w := mustLoad(t, nil)
	if !reflect.DeepEqual(c.Server.ApplicationConnectors, plain) || len(w) != 0 {
		t.Errorf("unset: connectors = %+v, warnings %v", c.Server.ApplicationConnectors, w)
	}

	full := map[string]string{
		"REAPER_SERVER_TLS_ENABLE":          "true",
		"REAPER_SERVER_TLS_KEYSTORE_PATH":   "/etc/encryption/server/keystore.jks",
		"REAPER_SERVER_TLS_TRUSTSTORE_PATH": "/etc/encryption/server/truststore.jks",
		"REAPER_SERVER_TLS_CLIENT_AUTH":     "true",
		"REAPER_SERVER_TLS_DISABLE_SNI":     "TRUE",
	}
	c, w = mustLoad(t, full)
	want := []Connector{imageHTTPS("/etc/encryption/server/keystore.jks", "/etc/encryption/server/truststore.jks", true, true)}
	if !reflect.DeepEqual(c.Server.ApplicationConnectors, want) || len(w) != 0 {
		t.Errorf("true: connectors = %+v, warnings %v", c.Server.ApplicationConnectors, w)
	}
	if adm := c.Server.AdminConnectors; len(adm) != 1 || adm[0].Type != "http" || adm[0].HTTPS != nil {
		t.Errorf("admin connectors = %+v, want one http connector", adm)
	}

	// CFG-15 (option A): without a key store, Java's image refuses the https connector.
	_, _, err := FromImage(envOf(map[string]string{"REAPER_SERVER_TLS_ENABLE": "false"}))
	if err == nil || err.Error() != "  * keyStorePath should not be null" {
		t.Errorf("false, no key store: err = %v", err)
	}
	c, w = mustLoad(t, map[string]string{"REAPER_SERVER_TLS_ENABLE": "false", "REAPER_SERVER_TLS_KEYSTORE_PATH": "/ks"})
	want = []Connector{imageHTTPS("/ks", "", false, false)}
	if !reflect.DeepEqual(c.Server.ApplicationConnectors, want) {
		t.Errorf("false: connectors = %+v, want https (any non-empty value enables it)", c.Server.ApplicationConnectors)
	}
	if len(w) != 1 || w[0].Var != "REAPER_SERVER_TLS_ENABLE" {
		t.Errorf("false: warnings = %v, want one on REAPER_SERVER_TLS_ENABLE", w)
	}

	c, w = mustLoad(t, map[string]string{"REAPER_SERVER_TLS_ENABLE": "", "REAPER_SERVER_TLS_CLIENT_AUTH": "garbage"})
	if !reflect.DeepEqual(c.Server.ApplicationConnectors, plain) || len(w) != 0 {
		t.Errorf("empty: connectors = %+v, warnings %v; the https connector is not written", c.Server.ApplicationConnectors, w)
	}

	// CFG-15: with a key store, which Java's image requires.
	c, _ = mustLoad(t, map[string]string{"REAPER_SERVER_TLS_ENABLE": "true", "REAPER_SERVER_TLS_KEYSTORE_PATH": "/ks",
		"REAPER_SERVER_TLS_CLIENT_AUTH": "", "REAPER_SERVER_TLS_DISABLE_SNI": ""})
	if h := c.Server.ApplicationConnectors[0].HTTPS; h.NeedClientAuth || h.DisableSNIHostCheck {
		t.Errorf("empty flags: %+v, want false", h)
	}

	for _, name := range []string{"REAPER_SERVER_TLS_CLIENT_AUTH", "REAPER_SERVER_TLS_DISABLE_SNI"} {
		_, _, err := FromImage(envOf(map[string]string{"REAPER_SERVER_TLS_ENABLE": "true", name: "sometimes"}))
		if err == nil || !strings.HasPrefix(err.Error(), name+": ") {
			t.Errorf("%s malformed: err = %v", name, err)
		}
	}
}

// TestLoad_operatorEnvironment uses what k8ssandra-operator's pkg/reaper/deployment.go sets
// for a local-storage, HTTP-management, auto-scheduling, server-TLS Reaper.
func TestLoad_operatorEnvironment(t *testing.T) {
	env := map[string]string{
		"REAPER_STORAGE_TYPE":                                 "memory",
		"REAPER_ENABLE_DYNAMIC_SEED_LIST":                     "false",
		"REAPER_DATACENTER_AVAILABILITY":                      "ALL",
		"REAPER_SKIP_SCHEMA_MIGRATION":                        "true",
		"REAPER_HTTP_MANAGEMENT_ENABLE":                       "true",
		"REAPER_HTTP_MANAGEMENT_PORT":                         "8080",
		"REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH":                "/etc/encryption/mgmt/keystore.jks",
		"REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH":              "/etc/encryption/mgmt/truststore.jks",
		"REAPER_AUTO_SCHEDULING_ENABLED":                      "true",
		"REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD":         "PT15S",
		"REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS":         "PT10M",
		"REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE":   "PT5M",
		"REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD":       "PT6H",
		"REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD": "10",
		"REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS":            "[a, b]",
		"REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES":           "[a, b]",
		"REAPER_AUTH_ENABLED":                                 "true",
		"REAPER_AUTH_USER":                                    "reaper-ui",
		"REAPER_AUTH_PASSWORD":                                "secret",
		"REAPER_SERVER_TLS_ENABLE":                            "true",
		"REAPER_SERVER_TLS_KEYSTORE_PATH":                     "/etc/encryption/server/keystore.jks",
		"REAPER_SERVER_TLS_TRUSTSTORE_PATH":                   "/etc/encryption/server/truststore.jks",
		"REAPER_SERVER_TLS_CLIENT_AUTH":                       "true",
		"REAPER_SERVER_TLS_DISABLE_SNI":                       "true",
		"JAVA_OPTS":                                           "-Xmx512m",
		"REAPER_HEAP_SIZE":                                    "512M",
	}
	c, w := mustLoad(t, env)
	if len(w) != 0 {
		t.Errorf("warnings = %v, want none", w)
	}
	want := defaultConfig()
	want.EnableDynamicSeedList = false
	want.HTTPManagement.Enabled = true
	want.HTTPManagement.Keystore = "/etc/encryption/mgmt/keystore.jks"
	want.HTTPManagement.Truststore = "/etc/encryption/mgmt/truststore.jks"
	want.AutoScheduling.Enabled = true
	want.AutoScheduling.ExcludedClusters = []string{"a", "b"}
	want.AutoScheduling.ExcludedKeyspaces = []string{"a", "b"}
	want.AccessControl.Users = []User{{Username: "reaper-ui", Password: "secret", Roles: []string{"operator"}}}
	want.Server.ApplicationConnectors = []Connector{imageHTTPS("/etc/encryption/server/keystore.jks", "/etc/encryption/server/truststore.jks", true, true)}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got\n%+v\nwant\n%+v", c, want)
	}
}

// RepairRunThreadCount mirrors REAPER_REPAIR_RUN_THREADS. CFG-15 (option A): as Java's image
// reads it, an empty value is 0 and an unreadable one is refused (Load kept 15 for both).
func TestLoad_repairRunThreadCount(t *testing.T) {
	for v, want := range map[string]int{"4": 4, " 7 ": 7, "": 0} {
		cfg, _, err := FromImage(envOf(map[string]string{"REAPER_REPAIR_RUN_THREADS": v}))
		if err != nil || cfg.RepairRunThreadCount != want {
			t.Errorf("REAPER_REPAIR_RUN_THREADS=%q: %v, want %d", v, err, want)
		}
	}
	if _, _, err := FromImage(envOf(map[string]string{"REAPER_REPAIR_RUN_THREADS": "abc"})); !namesVar(err, "REAPER_REPAIR_RUN_THREADS") {
		t.Errorf(`REAPER_REPAIR_RUN_THREADS="abc": err = %v`, err)
	}
}

// Java: DatacenterAvailability.isInCollocatedMode
func TestDatacenterAvailability_IsInCollocatedMode(t *testing.T) {
	for a, want := range map[DatacenterAvailability]bool{
		DatacenterAvailabilityAll: false, DatacenterAvailabilityLocal: true,
		DatacenterAvailabilityEach: true, DatacenterAvailabilitySidecar: true,
	} {
		if got := a.IsInCollocatedMode(); got != want {
			t.Errorf("%s: %v, want %v", a, got, want)
		}
	}
}

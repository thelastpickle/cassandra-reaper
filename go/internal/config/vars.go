package config

import "strings"

// VarSpec names one environment variable, or a family of them, and its image default.
type VarSpec struct {
	Name    string // exact name, or a prefix ending in "_" when Prefix is true
	Prefix  bool
	Default string // image default as the Dockerfile/YAML gives it, unquoted; "" if none
}

// Variable names the image template reads, with REAPER_SERVER_TLS_ENABLE, which the scripts test.
const (
	envSegmentCountPerNode            = "REAPER_SEGMENT_COUNT_PER_NODE"
	envRepairParallelism              = "REAPER_REPAIR_PARALELLISM" // sic: the image's spelling
	envRepairIntensity                = "REAPER_REPAIR_INTENSITY"
	envMaxPendingCompactions          = "REAPER_MAX_PENDING_COMPACTIONS"
	envScheduleDaysBetween            = "REAPER_SCHEDULE_DAYS_BETWEEN"
	envHangingRepairTimeoutMins       = "REAPER_HANGING_REPAIR_TIMEOUT_MINS"
	envStorageType                    = "REAPER_STORAGE_TYPE"
	envEnableCrossOrigin              = "REAPER_ENABLE_CROSS_ORIGIN"
	envIncrementalRepair              = "REAPER_INCREMENTAL_REPAIR"
	envSubrangeIncremental            = "REAPER_SUBRANGE_INCREMENTAL"
	envBlacklistTwcs                  = "REAPER_BLACKLIST_TWCS"
	envEnableDynamicSeedList          = "REAPER_ENABLE_DYNAMIC_SEED_LIST"
	envRepairManagerSchedulingSeconds = "REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS"
	envUseAddressTranslator           = "REAPER_USE_ADDRESS_TRANSLATOR"
	envMaxParallelRepairs             = "REAPER_MAX_PARALLEL_REPAIRS"
	envScheduleRetryOnError           = "REAPER_SCHEDULE_RETRY_ON_ERROR"
	envScheduleRetryDelay             = "REAPER_SCHEDULE_RETRY_DELAY"
	envPurgeRecordsAfterInDays        = "REAPER_PURGE_RECORDS_AFTER_IN_DAYS"
	envDatacenterAvailability         = "REAPER_DATACENTER_AVAILABILITY"
	envMemoryStorageDirectory         = "REAPER_MEMORY_STORAGE_DIRECTORY"

	envAutoSchedulingEnabled                 = "REAPER_AUTO_SCHEDULING_ENABLED"
	envAutoSchedulingInitialDelayPeriod      = "REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD"
	envAutoSchedulingPeriodBetweenPolls      = "REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS"
	envAutoSchedulingTimeBeforeFirstSchedule = "REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE"
	envAutoSchedulingScheduleSpreadPeriod    = "REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD"
	envAutoSchedulingAdaptive                = "REAPER_AUTO_SCHEDULING_ADAPTIVE"
	envAutoSchedulingIncremental             = "REAPER_AUTO_SCHEDULING_INCREMENTAL"
	envAutoSchedulingPercentUnrepaired       = "REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD"
	envAutoSchedulingExcludedKeyspaces       = "REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES"
	envAutoSchedulingExcludedClusters        = "REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS"

	envHTTPManagementEnable         = "REAPER_HTTP_MANAGEMENT_ENABLE"
	envHTTPManagementPort           = "REAPER_HTTP_MANAGEMENT_PORT"
	envMgmtAPIMetricsPort           = "REAPER_MGMT_API_METRICS_PORT"
	envHTTPManagementKeystorePath   = "REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH"
	envHTTPManagementTruststorePath = "REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH"
	envHTTPManagementTruststoresDir = "REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR"
	envMgmtAPIMetricsTLS            = "REAPER_MGMT_API_METRICS_TLS"

	envAuthEnabled      = "REAPER_AUTH_ENABLED"
	envJWTSecret        = "JWT_SECRET"
	envAuthUser         = "REAPER_AUTH_USER"
	envAuthPassword     = "REAPER_AUTH_PASSWORD" //nolint:gosec // G101: the name of an environment variable, not a credential
	envReadUser         = "REAPER_READ_USER"
	envReadUserPassword = "REAPER_READ_USER_PASSWORD"

	envServerAppPort           = "REAPER_SERVER_APP_PORT"
	envServerAppBindHost       = "REAPER_SERVER_APP_BIND_HOST"
	envServerAdminPort         = "REAPER_SERVER_ADMIN_PORT"
	envServerAdminBindHost     = "REAPER_SERVER_ADMIN_BIND_HOST"
	envServerTLSEnable         = "REAPER_SERVER_TLS_ENABLE"
	envServerTLSKeystorePath   = "REAPER_SERVER_TLS_KEYSTORE_PATH"
	envServerTLSTruststorePath = "REAPER_SERVER_TLS_TRUSTSTORE_PATH"
	envServerTLSClientAuth     = "REAPER_SERVER_TLS_CLIENT_AUTH"
	envServerTLSDisableSNI     = "REAPER_SERVER_TLS_DISABLE_SNI"

	envLoggingRootLevel        = "REAPER_LOGGING_ROOT_LEVEL"
	envLoggingLoggers          = "REAPER_LOGGING_LOGGERS"
	envLoggingConsoleThreshold = "REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD"
	envLoggingConsoleLogFormat = "REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT"
)

// imageLogFormat is the image default of REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT, quoted as
// the Dockerfile quotes it so that the template's plain ${...} pastes a YAML string.
const imageLogFormat = `"%-6level [%d] [%t] %logger{5} - %msg %n"`

// defaultJWTSecret is the ${JWT_SECRET:-...} default in cassandra-reaper.yml.
const defaultJWTSecret = "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"

// SupportedVars lists every variable Docker mode supports, about in the template's order, with
// the Java image's default (Dockerfile ENV block, or the ${VAR:-default} form in
// cassandra-reaper.yml). It is the defaults table behind IsKnownVar.
var SupportedVars = []VarSpec{
	{Name: envSegmentCountPerNode, Default: "64"},
	{Name: envRepairParallelism, Default: "DATACENTER_AWARE"},
	{Name: envRepairIntensity, Default: "0.9"},
	{Name: envMaxPendingCompactions, Default: "20"},
	{Name: envScheduleDaysBetween, Default: "7"},
	{Name: envHangingRepairTimeoutMins, Default: "30"},
	{Name: envStorageType, Default: "memory"},
	{Name: envEnableCrossOrigin, Default: "true"},
	{Name: envIncrementalRepair, Default: "false"},
	{Name: envSubrangeIncremental, Default: "false"},
	{Name: envBlacklistTwcs, Default: "false"},
	{Name: envEnableDynamicSeedList, Default: "true"},
	{Name: envRepairManagerSchedulingSeconds, Default: "30"},
	{Name: envUseAddressTranslator, Default: "false"},
	{Name: envMaxParallelRepairs, Default: "2"},
	{Name: envScheduleRetryOnError, Default: "false"},
	{Name: envScheduleRetryDelay, Default: "PT1H"},
	{Name: envPurgeRecordsAfterInDays, Default: "30"},
	{Name: envDatacenterAvailability, Default: "ALL"},
	{Name: envMemoryStorageDirectory, Default: "/var/lib/cassandra-reaper/storage"},

	{Name: envAutoSchedulingEnabled, Default: "false"},
	{Name: envAutoSchedulingInitialDelayPeriod, Default: "PT15S"},
	{Name: envAutoSchedulingPeriodBetweenPolls, Default: "PT10M"},
	{Name: envAutoSchedulingTimeBeforeFirstSchedule, Default: "PT5M"},
	{Name: envAutoSchedulingScheduleSpreadPeriod, Default: "PT6H"},
	{Name: envAutoSchedulingAdaptive, Default: "true"},
	{Name: envAutoSchedulingIncremental, Default: "false"},
	{Name: envAutoSchedulingPercentUnrepaired, Default: "10"},
	{Name: envAutoSchedulingExcludedKeyspaces, Default: "[]"},
	{Name: envAutoSchedulingExcludedClusters, Default: "[]"},

	{Name: envHTTPManagementEnable, Default: "false"},
	{Name: envHTTPManagementPort, Default: "8080"},
	{Name: envMgmtAPIMetricsPort, Default: "9000"},
	{Name: envHTTPManagementKeystorePath},
	{Name: envHTTPManagementTruststorePath},
	{Name: envHTTPManagementTruststoresDir},
	{Name: envMgmtAPIMetricsTLS, Default: "false"},

	{Name: envAuthEnabled, Default: "true"},
	{Name: envJWTSecret, Default: defaultJWTSecret},
	{Name: envAuthUser},
	{Name: envAuthPassword},
	{Name: envReadUser},
	{Name: envReadUserPassword},

	{Name: envServerAppPort, Default: "8080"},
	{Name: envServerAppBindHost, Default: "0.0.0.0"},
	{Name: envServerAdminPort, Default: "8081"},
	{Name: envServerAdminBindHost, Default: "0.0.0.0"},
	{Name: envServerTLSEnable},
	{Name: envServerTLSKeystorePath},
	{Name: envServerTLSTruststorePath},
	{Name: envServerTLSClientAuth},
	{Name: envServerTLSDisableSNI},

	{Name: envLoggingRootLevel, Default: "INFO"},
	{Name: envLoggingLoggers, Default: "{}"},
	{Name: envLoggingConsoleThreshold, Default: "INFO"},
	{Name: envLoggingConsoleLogFormat, Default: imageLogFormat},
}

// IgnoredVars lists the variables the Java image reads that Go accepts but does not use:
// Cassandra storage, JMX (the JMX address translator included: Docker mode never renders it),
// the JDBC remnants, Dropwizard metrics reporters, JVM settings and the repair run thread pool
// size.
// RGO-03 warns about them when they differ from Default.
var IgnoredVars = []VarSpec{
	{Name: "REAPER_CASS_", Prefix: true},
	{Name: "REAPER_JMX_", Prefix: true},
	{Name: "JMX_ADDRESS_TRANSLATOR_", Prefix: true},
	{Name: "REAPER_DB_", Prefix: true},
	{Name: "REAPER_METRICS_", Prefix: true},
	{Name: "REAPER_HEAP_SIZE"},
	{Name: "JAVA_OPTS"},
	{Name: "REAPER_TMP_DIRECTORY", Default: "/var/tmp/cassandra-reaper"},
	{Name: "REAPER_SKIP_SCHEMA_MIGRATION"},             // set by the operator; Java reads it only for Cassandra storage
	{Name: "REAPER_REPAIR_RUN_THREADS", Default: "15"}, // concurrency-caps decision, 2026-12-15
}

// IsKnownVar reports whether name is supported, or matched by an ignored name or prefix.
func IsKnownVar(name string) bool {
	for _, v := range SupportedVars {
		if v.Name == name {
			return true
		}
	}
	return ignoredVar(name)
}

func ignoredVar(name string) bool {
	_, ok := ignoredSpec(name)
	return ok
}

// ignoredSpec returns the IgnoredVars entry matching name.
func ignoredSpec(name string) (VarSpec, bool) {
	for _, v := range IgnoredVars {
		if v.Name == name || (v.Prefix && strings.HasPrefix(name, v.Name)) {
			return v, true
		}
	}
	return VarSpec{}, false
}

// IgnoredPrefixDefaults holds the Dockerfile ENV value of every variable under an ignored
// prefix. Names the Dockerfile does not set have no entry and default to "".
var IgnoredPrefixDefaults = map[string]string{
	"REAPER_JMX_CONNECTION_TIMEOUT_IN_SECONDS":           "20",
	"REAPER_JMX_PORTS":                                   "{}",
	"REAPER_JMX_AUTH_USERNAME":                           "",
	"REAPER_JMX_AUTH_PASSWORD":                           "",
	"REAPER_JMX_CREDENTIALS":                             "",
	"REAPER_CASS_ACTIVATE_QUERY_LOGGER":                  "false",
	"REAPER_CASS_CLUSTER_NAME":                           "clustername",
	"REAPER_CASS_CONTACT_POINTS":                         "",
	"REAPER_CASS_KEYSPACE":                               "reaper_db",
	"REAPER_CASS_LOCAL_DC":                               "",
	"REAPER_CASS_AUTH_ENABLED":                           "false",
	"REAPER_CASS_AUTH_USERNAME":                          "cassandra",
	"REAPER_CASS_AUTH_PASSWORD":                          "cassandra",
	"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED": "false",
	"REAPER_CASS_SCHEMA_AGREEMENT_INTERVAL":              "2000",
	"REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT":               "10",
	"REAPER_CASS_REQUEST_TIMEOUT":                        "10s",
	"REAPER_DB_URL":                                      "",
	"REAPER_DB_USERNAME":                                 "",
	"REAPER_DB_PASSWORD":                                 "",
	"REAPER_METRICS_ENABLED":                             "false",
	"REAPER_METRICS_FREQUENCY":                           "1 minute",
	"REAPER_METRICS_REPORTERS":                           "[]",
}

// ImageDefault returns the image default of an ignored variable: the exact entry's Default in
// IgnoredVars, else IgnoredPrefixDefaults, else "".
func ImageDefault(name string) string {
	for _, v := range IgnoredVars {
		if !v.Prefix && v.Name == name {
			return v.Default
		}
	}
	return IgnoredPrefixDefaults[name]
}

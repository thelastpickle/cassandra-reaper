package config

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// ImageTemplatePath is where the image ships the Docker-mode template, as the Java image does.
// A file mounted there replaces it.
const ImageTemplatePath = "/etc/cassandra-reaper/cassandra-reaper.yml"

// embeddedTemplate is the Java image's template (src/server/src/main/docker/cassandra-reaper.yml),
// with one added source comment. It is synced like the SQLite migrations.
//
//go:embed image/cassandra-reaper.yml
var embeddedTemplate []byte

// LoadImageTemplate returns the template at path, or the embedded copy when no file is there.
// Any other failure (permission, a directory) is an error naming the path, never a silent fall
// back to the embedded copy.
func LoadImageTemplate(path string) ([]byte, error) {
	b, err := os.ReadFile(path) //nolint:gosec // G304: the operator's template path (ImageTemplatePath in production)
	if errors.Is(err, fs.ErrNotExist) {
		return bytes.Clone(embeddedTemplate), nil
	}
	if err != nil {
		return nil, fmt.Errorf("config template: %w", err) // the *fs.PathError names the path
	}
	return b, nil
}

// ImageEnv layers the Java image's Dockerfile ENV block under env: a variable env sets, even to
// "", wins; otherwise a name in the block takes its value there; any other name is unset. The
// template's own ${X:-d} defaults (JWT_SECRET, REAPER_SCHEDULE_RETRY_*) are not in the block,
// so Substitute still sees them unset, as in Java.
func ImageEnv(env func(string) (string, bool)) func(string) (string, bool) {
	return func(name string) (string, bool) {
		if v, ok := env(name); ok {
			return v, true
		}
		v, ok := imageEnvDefaults[name]
		return v, ok
	}
}

// imageEnvDefaults is the Java image's Dockerfile ENV block (master 86623305), values unquoted.
// TestImageEnvDefaults_matchJavaDockerfile and _matchGoDockerfile keep it in step with both
// Dockerfiles.
var imageEnvDefaults = map[string]string{
	"REAPER_SEGMENT_COUNT_PER_NODE":                       "64",
	"REAPER_REPAIR_PARALELLISM":                           "DATACENTER_AWARE",
	"REAPER_REPAIR_INTENSITY":                             "0.9",
	"REAPER_MAX_PENDING_COMPACTIONS":                      "20",
	"REAPER_SCHEDULE_DAYS_BETWEEN":                        "7",
	"REAPER_REPAIR_RUN_THREADS":                           "15",
	"REAPER_HANGING_REPAIR_TIMEOUT_MINS":                  "30",
	"REAPER_STORAGE_TYPE":                                 "memory",
	"REAPER_ENABLE_CROSS_ORIGIN":                          "true",
	"REAPER_INCREMENTAL_REPAIR":                           "false",
	"REAPER_SUBRANGE_INCREMENTAL":                         "false",
	"REAPER_BLACKLIST_TWCS":                               "false",
	"REAPER_ENABLE_DYNAMIC_SEED_LIST":                     "true",
	"REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS":   "30",
	"REAPER_JMX_CONNECTION_TIMEOUT_IN_SECONDS":            "20",
	"REAPER_USE_ADDRESS_TRANSLATOR":                       "false",
	"REAPER_DATACENTER_AVAILABILITY":                      "ALL",
	"REAPER_AUTO_SCHEDULING_ENABLED":                      "false",
	"REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD":         "PT15S",
	"REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS":         "PT10M",
	"REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE":   "PT5M",
	"REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD":       "PT6H",
	"REAPER_AUTO_SCHEDULING_ADAPTIVE":                     "true",
	"REAPER_AUTO_SCHEDULING_INCREMENTAL":                  "false",
	"REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD": "10",
	"REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS":            "[]",
	"REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES":           "[]",
	"REAPER_JMX_PORTS":                                    "{}",
	"REAPER_JMX_AUTH_USERNAME":                            "",
	"REAPER_JMX_AUTH_PASSWORD":                            "",
	"REAPER_JMX_CREDENTIALS":                              "",
	"REAPER_LOGGING_ROOT_LEVEL":                           "INFO",
	"REAPER_LOGGING_LOGGERS":                              "{}",
	"REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT":         `"%-6level [%d] [%t] %logger{5} - %msg %n"`,
	"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD":          "INFO",
	"REAPER_SERVER_APP_PORT":                              "8080",
	"REAPER_SERVER_APP_BIND_HOST":                         "0.0.0.0",
	"REAPER_SERVER_ADMIN_PORT":                            "8081",
	"REAPER_SERVER_ADMIN_BIND_HOST":                       "0.0.0.0",
	"REAPER_CASS_ACTIVATE_QUERY_LOGGER":                   "false",
	"REAPER_CASS_CLUSTER_NAME":                            "clustername",
	"REAPER_CASS_CONTACT_POINTS":                          "",
	"REAPER_CASS_KEYSPACE":                                "reaper_db",
	"REAPER_CASS_LOCAL_DC":                                "",
	"REAPER_CASS_AUTH_ENABLED":                            "false",
	"REAPER_CASS_AUTH_USERNAME":                           "cassandra",
	"REAPER_CASS_AUTH_PASSWORD":                           "cassandra",
	"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED":  "false",
	"REAPER_CASS_SCHEMA_AGREEMENT_INTERVAL":               "2000",
	"REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT":                "10",
	"REAPER_CASS_REQUEST_TIMEOUT":                         "10s",
	"REAPER_DB_URL":                                       "",
	"REAPER_DB_USERNAME":                                  "",
	"REAPER_DB_PASSWORD":                                  "",
	"REAPER_METRICS_ENABLED":                              "false",
	"REAPER_METRICS_FREQUENCY":                            "1 minute",
	"REAPER_METRICS_REPORTERS":                            "[]",
	"REAPER_AUTH_ENABLED":                                 "true",
	"REAPER_AUTH_USER":                                    "",
	"REAPER_AUTH_PASSWORD":                                "",
	"REAPER_READ_USER":                                    "",
	"REAPER_READ_USER_PASSWORD":                           "",
	"JAVA_OPTS":                                           "",
	"REAPER_MAX_PARALLEL_REPAIRS":                         "2",
	"REAPER_MGMT_API_METRICS_PORT":                        "9000",
	"REAPER_HTTP_MANAGEMENT_PORT":                         "8080",
	"REAPER_HTTP_MANAGEMENT_ENABLE":                       "false",
	"REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH":                "",
	"REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH":              "",
	"REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR":              "",
	"REAPER_MGMT_API_METRICS_TLS":                         "false",
	"REAPER_TMP_DIRECTORY":                                "/var/tmp/cassandra-reaper",
	"REAPER_MEMORY_STORAGE_DIRECTORY":                     "/var/lib/cassandra-reaper/storage",
	"REAPER_PURGE_RECORDS_AFTER_IN_DAYS":                  "30",
}

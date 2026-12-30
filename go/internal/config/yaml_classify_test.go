package config

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// baseYAML is a file Java accepts and Go serves: SQLite storage, Management API on.
const baseYAML = "storageType: memory\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\nrepairIntensity: 0.9\n" +
	"repairParallelism: PARALLEL\nrepairRunThreadCount: 15\npersistenceStoragePath: /tmp/x\n"

const mgmtOn = "httpManagement: {enabled: true}\n"

func fromYAMLText(t *testing.T, src string) (*Config, []Warning, error) {
	t.Helper()
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	return FromYAML(root)
}

func w(path, reason string) Warning {
	return Warning{Var: path, Message: path + " is set but ignored by Go Reaper (" + reason + ")"}
}

const (
	wantJMX      = "JMX is not supported"
	wantSidecar  = "sidecar mode needs Cassandra storage"
	wantCass     = "the storage is not Cassandra"
	wantHTTP     = "diagnostic events are not supported"
	wantHCPool   = "Go has no health-check thread pool"
	wantTasks    = "Go serves no admin tasks"
	wantHealthNo = "the health block is disabled"
)

func TestFromYAML_classification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		yaml   string
		want   []Warning
		refuse string // the StartupError's Var
	}{
		{name: "jmxPorts", yaml: mgmtOn + "jmxPorts: {h: 7199}", want: []Warning{w("jmxPorts", wantJMX)}},
		{name: "jmxCredentials", yaml: mgmtOn + "jmxCredentials: {c: {username: u, password: p}}", want: []Warning{w("jmxCredentials", wantJMX)}},
		{name: "jmxAuth", yaml: mgmtOn + "jmxAuth: {username: u, password: p}", want: []Warning{w("jmxAuth", wantJMX)}},
		{name: "jmxConnectionTimeoutInSeconds", yaml: mgmtOn + "jmxConnectionTimeoutInSeconds: 5", want: []Warning{w("jmxConnectionTimeoutInSeconds", wantJMX)}},
		{name: "useAddressTranslator", yaml: mgmtOn + "useAddressTranslator: false", want: []Warning{w("useAddressTranslator", wantJMX)}},
		{name: "cryptograph", yaml: mgmtOn + "cryptograph: {type: symmetric, systemPropertySecret: S}", want: []Warning{w("cryptograph", wantJMX)}},
		{name: "jmx null is nothing", yaml: mgmtOn + "jmxPorts: ~\njmxAuth: ~\ncryptograph: ~\njmxAddressTranslator: ~\nuseAddressTranslator: ~"},
		{name: "jmx order is the file's", yaml: mgmtOn + "jmxAuth: {username: u}\njmxPorts: {h: 1}",
			want: []Warning{w("jmxAuth", wantJMX), w("jmxPorts", wantJMX)}},
		{name: "enforcedLocalNode", yaml: mgmtOn + "enforcedLocalNode: n", want: []Warning{w("enforcedLocalNode", wantSidecar)}},
		{name: "enforcedLocalClusterName", yaml: mgmtOn + "enforcedLocalClusterName: c", want: []Warning{w("enforcedLocalClusterName", wantSidecar)}},
		{name: "enforcedLocalDatacenter", yaml: mgmtOn + "enforcedLocalDatacenter: d", want: []Warning{w("enforcedLocalDatacenter", wantSidecar)}},
		{name: "cassandra", yaml: mgmtOn + "cassandra: {type: basic}", want: []Warning{w("cassandra", wantCass)}},
		{name: "activateQueryLogger", yaml: mgmtOn + "activateQueryLogger: true", want: []Warning{w("activateQueryLogger", wantCass)}},
		{name: "enableConcurrentMigrations", yaml: mgmtOn + "enableConcurrentMigrations: false", want: []Warning{w("enableConcurrentMigrations", wantCass)}},
		{name: "httpClientConfiguration", yaml: mgmtOn + "httpClientConfiguration: {timeout: 1s}", want: []Warning{w("httpClientConfiguration", wantHTTP)}},
		{name: "metrics frequency and empty reporters", yaml: mgmtOn + "metrics: {frequency: 30s, reporters: [], reportOnStop: true}"},
		{name: "metrics reporters", yaml: mgmtOn + "metrics: {reporters: [{type: log}]}", want: []Warning{w("metrics.reporters", ignoredReasons["REAPER_METRICS_"])}},
		{name: "repairRunThreadCount 15", yaml: mgmtOn},
		{name: "repairRunThreadCount 4", yaml: strings.Replace(baseYAML, "repairRunThreadCount: 15", "repairRunThreadCount: 4", 1) + mgmtOn,
			want: []Warning{w("repairRunThreadCount", ignoredReasons["REAPER_REPAIR_RUN_THREADS"])}},
		{name: "admin thread pool", yaml: mgmtOn + "admin: {healthChecks: {minThreads: 2, maxThreads: 3, workQueueSize: 4, servletEnabled: true}}",
			want: []Warning{w("admin.healthChecks.minThreads", wantHCPool), w("admin.healthChecks.maxThreads", wantHCPool), w("admin.healthChecks.workQueueSize", wantHCPool)}},
		{name: "admin tasks", yaml: mgmtOn + "admin: {tasks: {printStackTraceOnError: true}}", want: []Warning{w("admin.tasks.printStackTraceOnError", wantTasks)}},
		{name: "admin servlet off", yaml: mgmtOn + "admin: {healthChecks: {servletEnabled: false}}", refuse: "admin.healthChecks.servletEnabled"},
		{name: "admin servlet null", yaml: mgmtOn + "admin: {healthChecks: {servletEnabled: ~}}", refuse: "admin.healthChecks.servletEnabled"},
		{name: "health on", yaml: mgmtOn + "health: {}", refuse: "health"},
		{name: "health null", yaml: mgmtOn + "health: ~"},
		{name: "health off", yaml: mgmtOn + "health: {enabled: false, healthCheckUrlPaths: [/x]}", want: []Warning{w("health", wantHealthNo)}},
		{name: "health enabled null", yaml: mgmtOn + "health: {enabled: ~}", want: []Warning{w("health", wantHealthNo)}},
		{name: "accessControl.enabled null", yaml: mgmtOn + "accessControl: {enabled: ~}", refuse: "accessControl.enabled"},
		{name: "autoScheduling.enabled null", yaml: mgmtOn + "autoScheduling: {enabled: ~}", refuse: "autoScheduling.enabled"},
		{name: "autoScheduling without delays", yaml: mgmtOn + "autoScheduling: {enabled: true, periodBetweenPolls: PT1M, timeBeforeFirstSchedule: PT1M}",
			refuse: "autoScheduling.initialDelayPeriod"},
		{name: "autoScheduling without poll period", yaml: mgmtOn + "autoScheduling: {enabled: true, initialDelayPeriod: PT1M, timeBeforeFirstSchedule: PT1M}",
			refuse: "autoScheduling.periodBetweenPolls"},
		{name: "autoScheduling without first schedule", yaml: mgmtOn + "autoScheduling: {enabled: true, initialDelayPeriod: PT1M, periodBetweenPolls: PT1M}",
			refuse: "autoScheduling.timeBeforeFirstSchedule"},
		{name: "autoScheduling off without delays", yaml: mgmtOn + "autoScheduling: {enabled: false}"},
		{name: "autoScheduling complete", yaml: mgmtOn + "autoScheduling: {enabled: true, initialDelayPeriod: PT1M, periodBetweenPolls: PT1M, timeBeforeFirstSchedule: PT1M}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := tc.yaml
			if !strings.Contains(src, "storageType") {
				src = baseYAML + src
			}
			_, warnings, err := fromYAMLText(t, src)
			if tc.refuse != "" {
				var se *StartupError
				if !errors.As(err, &se) || se.Var != tc.refuse {
					t.Fatalf("FromYAML = %v, want a refusal of %s", err, tc.refuse)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(warnings, tc.want) {
				t.Errorf("warnings:\n got  %+v\n want %+v", warnings, tc.want)
			}
		})
	}
}

// With the Management API off, the JMX family is not warned about: Validate refuses JMX.
func TestFromYAML_jmxWithoutManagementAPI(t *testing.T) {
	cfg, warnings, err := fromYAMLText(t, baseYAML+"jmxPorts: {h: 1}\njmxAuth: {username: u}\nuseAddressTranslator: true\ncryptograph: {type: symmetric}")
	if err != nil || len(warnings) != 0 {
		t.Fatalf("FromYAML = %v, %v", warnings, err)
	}
	var se *StartupError
	if err := Validate(cfg); !errors.As(err, &se) || se.Var != envHTTPManagementEnable {
		t.Errorf("Validate = %v, want the JMX refusal", err)
	}
}

// With Cassandra storage, the Cassandra and sidecar keys are read, not warned about (CAS-03).
func TestFromYAML_cassandraKeysWithCassandraStorage(t *testing.T) {
	src := strings.Replace(baseYAML, "storageType: memory", "storageType: cassandra", 1) + mgmtOn +
		"cassandra: {type: basic, sessionKeyspaceName: ks, contactPoints: [{host: h, port: 9042}], " +
		"loadBalancingPolicy: {type: default, localDataCenter: dc1}}\nactivateQueryLogger: true\nenableConcurrentMigrations: true\n" +
		"enforcedLocalNode: n1\nenforcedLocalClusterName: c1\nenforcedLocalDatacenter: dc1"
	cfg, warnings, err := fromYAMLText(t, src)
	if err != nil || len(warnings) != 0 {
		t.Fatalf("FromYAML = %v, %v", warnings, err)
	}
	if err := Validate(cfg); err != nil {
		t.Errorf("Validate = %v", err)
	}
}

// No warning or refusal holds a value from the file: they may be passwords.
func TestFromYAML_warningsHoldNoValues(t *testing.T) {
	const secret = "s3cr3t-value"
	src := baseYAML + mgmtOn +
		"jmxPorts: {s3cr3t-value: 1}\njmxCredentials: {s3cr3t-value: {username: s3cr3t-value, password: s3cr3t-value}}\n" +
		"jmxAuth: {username: s3cr3t-value, password: s3cr3t-value}\njmxConnectionTimeoutInSeconds: 3\nuseAddressTranslator: true\n" +
		"cryptograph: {type: symmetric, salt: s3cr3t-value, systemPropertySecret: s3cr3t-value}\n" +
		"enforcedLocalNode: s3cr3t-value\nenforcedLocalClusterName: s3cr3t-value\nenforcedLocalDatacenter: s3cr3t-value\n" +
		"cassandra: {authProvider: {password: s3cr3t-value}}\nactivateQueryLogger: true\nenableConcurrentMigrations: true\n" +
		"httpClientConfiguration: {userAgent: s3cr3t-value, proxy: {host: h, auth: {username: s3cr3t-value, password: s3cr3t-value}}}\n" +
		"metrics: {reporters: [{type: graphite, host: s3cr3t-value, prefix: s3cr3t-value}]}\n" +
		"admin: {healthChecks: {minThreads: 2}, tasks: {printStackTraceOnError: true}}\n" +
		"health: {enabled: false, healthCheckUrlPaths: [s3cr3t-value]}\n"
	src = strings.Replace(src, "repairRunThreadCount: 15", "repairRunThreadCount: 4", 1)
	_, warnings, err := fromYAMLText(t, src)
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings) < 17 {
		t.Errorf("only %d warnings: %+v", len(warnings), warnings)
	}
	for _, wn := range warnings {
		if strings.Contains(wn.Var+wn.Message, secret) {
			t.Errorf("warning holds a value: %+v", wn)
		}
	}
	for _, refused := range []string{"health: {}", "admin: {healthChecks: {servletEnabled: false}}", "accessControl: {enabled: ~}"} {
		_, _, err := fromYAMLText(t, baseYAML+mgmtOn+"jmxAuth: {password: s3cr3t-value}\n"+refused)
		if err == nil || strings.Contains(err.Error(), secret) {
			t.Errorf("%s: %v", refused, err)
		}
	}
}

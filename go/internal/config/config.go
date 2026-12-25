package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// DatacenterAvailability mirrors ReaperApplicationConfiguration.DatacenterAvailability.
type DatacenterAvailability string

// DatacenterAvailability values. Load accepts all four; RGO-03 refuses EACH and SIDECAR.
const (
	DatacenterAvailabilityAll     DatacenterAvailability = "ALL"
	DatacenterAvailabilityLocal   DatacenterAvailability = "LOCAL"
	DatacenterAvailabilityEach    DatacenterAvailability = "EACH"
	DatacenterAvailabilitySidecar DatacenterAvailability = "SIDECAR"
)

// Config is what ReaperApplicationConfiguration holds once the Java image has turned the
// REAPER_* variables into cassandra-reaper.yml and Jackson has read it.
type Config struct {
	SegmentCount                           int                    // segmentCount (deprecated); getter default 0
	SegmentCountPerNode                    int                    // segmentCountPerNode
	RepairThreadCount                      int                    // repairThreadCount; getter default 1
	ClusterTimeoutInDays                   int                    // clusterTimeoutInDays; getter default 7
	RepairRunThreadCount                   int                    // repairRunThreadCount; required, value ignored (REAPER_REPAIR_RUN_THREADS)
	MaxPendingCompactions                  int                    // maxPendingCompactions
	ScheduleDaysBetween                    int                    // scheduleDaysBetween
	RepairParallelism                      core.RepairParallelism // repairParallelism
	RepairIntensity                        float64                // repairIntensity
	HangingRepairTimeoutMins               int                    // hangingRepairTimeoutMins
	StorageType                            string                 // storageType (validated by RGO-03)
	EnableCrossOrigin                      bool                   // enableCrossOrigin (a String in Java; isEnableCrossOrigin)
	IncrementalRepair                      bool                   // incrementalRepair
	SubrangeIncrementalRepair              bool                   // subrangeIncrementalRepair
	BlacklistTwcsTables                    bool                   // blacklistTwcsTables
	EnableDynamicSeedList                  bool                   // enableDynamicSeedList
	RepairManagerSchedulingIntervalSeconds int                    // repairManagerSchedulingIntervalSeconds
	UseAddressTranslator                   bool                   // useAddressTranslator
	MaxParallelRepairs                     int                    // maxParallelRepairs
	ScheduleRetryOnError                   bool                   // scheduleRetryOnError
	ScheduleRetryDelay                     time.Duration          // scheduleRetryDelay
	PurgeRecordsAfterInDays                int                    // purgeRecordsAfterInDays
	NumberOfRunsToKeepPerUnit              int                    // numberOfRunsToKeepPerUnit (no env var in the image: always 50)
	PercentRepairedCheckIntervalMinutes    int                    // percentRepairedCheckIntervalMinutes (no env var in the image: always 30)
	DatacenterAvailability                 DatacenterAvailability // datacenterAvailability
	PersistenceStoragePath                 string                 // persistenceStoragePath
	AutoScheduling                         AutoScheduling         // autoScheduling
	HTTPManagement                         HTTPManagement         // httpManagement
	AccessControl                          AccessControl          // accessControl
	Server                                 Server                 // server (Dropwizard)
	Logging                                logging.Config         // logging (Dropwizard)
	// LoggingEnvLoggers is REAPER_LOGGING_LOGGERS, parsed and then ignored with a warning: env mode
	// only, until CFG-15 renders it into logging.loggers. FromYAML leaves it empty.
	LoggingEnvLoggers []FlowEntry
}

// AutoScheduling mirrors ReaperApplicationConfiguration.AutoSchedulingConfiguration.
type AutoScheduling struct {
	Enabled                    bool          // enabled
	InitialDelayPeriod         time.Duration // initialDelayPeriod
	PeriodBetweenPolls         time.Duration // periodBetweenPolls
	TimeBeforeFirstSchedule    time.Duration // timeBeforeFirstSchedule
	ScheduleSpreadPeriod       time.Duration // scheduleSpreadPeriod
	Adaptive                   bool          // adaptive
	Incremental                bool          // incremental
	SubrangeIncrementalRepair  bool          // subrangeIncrementalRepair
	PercentUnrepairedThreshold int           // percentUnrepairedThreshold
	ExcludedKeyspaces          []string      // excludedKeyspaces; never nil
	ExcludedClusters           []string      // excludedClusters; never nil
}

// HTTPManagement mirrors ReaperApplicationConfiguration.HttpManagement.
type HTTPManagement struct {
	Enabled            bool   // enabled
	ManagementAPIPort  int    // managementApiPort
	MgmtAPIMetricsPort int    // mgmtApiMetricsPort
	Keystore           string // keystore
	Truststore         string // truststore
	TruststoresDir     string // truststoresDir
	MetricsTLSEnabled  bool   // metricsTLSEnabled
}

// User mirrors AccessControlConfiguration.UserConfiguration.
type User struct {
	Username string   // username
	Password string   // password
	Roles    []string // roles
}

// AccessControl mirrors ReaperApplicationConfiguration.AccessControlConfiguration.
type AccessControl struct {
	Enabled        bool          // enabled
	SessionTimeout time.Duration // sessionTimeout (PT10M, fixed in the image's YAML)
	JWTSecret      string        // jwt.secret
	Users          []User        // users
}

// Connector is one Dropwizard server connector (HttpConnectorFactory or HttpsConnectorFactory).
type Connector struct {
	Type     string          // type: "http" or "https" (FromYAML; Load leaves it "")
	Port     int             // port; 0 means any free port, as Dropwizard's @PortRange allows
	BindHost string          // bindHost; "" means all interfaces
	HTTPS    *HTTPSConnector // the HTTPS keys, non-nil when Type is "https"
}

// HTTPSConnector holds HttpsConnectorFactory's keys that Go Reaper serves. Store types are
// upper-cased; protocol and cipher-suite lists keep the JSSE names (Jetty patterns) as written,
// nil when absent. TLSVersions and CipherSuites resolve them as Jetty and Java 17 would.
type HTTPSConnector struct {
	KeyStorePath, KeyStorePassword, KeyStoreType        string // KeyStoreType: "JKS" or "PKCS12"
	TrustStorePath, TrustStorePassword, TrustStoreType  string
	CertAlias                                           string
	NeedClientAuth, WantClientAuth, DisableSNIHostCheck bool
	SupportedProtocols, SupportedCipherSuites           []string
	ExcludedProtocols, ExcludedCipherSuites             []string // Dropwizard's default excludes SSL.*, TLSv1, TLSv1.1; nil cipher excludes means Jetty's defaults

	// GoTLSDefaults serves crypto/tls's defaults with TLS 1.2 as the minimum, ignoring the
	// protocol and cipher-suite lists, and the stores as Docker mode always has (CFG-08). Set by
	// Load only, never by FromYAML; temporary, until CFG-15 decides whether Docker mode moves to
	// Java's suites.
	GoTLSDefaults bool
}

// serverTLSPassword is the key and trust store password configure-server.sh hard-codes.
const serverTLSPassword = "changeit"

// Server mirrors Dropwizard's server block (DefaultServerFactory).
type Server struct {
	ApplicationConnectors []Connector   // server.applicationConnectors; may be empty
	AdminConnectors       []Connector   // server.adminConnectors; may be empty
	ShutdownGracePeriod   time.Duration // server.shutdownGracePeriod
	// RequestLog is server.requestLog; the zero value (Load, appenders: []) writes nothing.
	RequestLog logging.RequestLogConfig
}

// Warning is a non-fatal remark about one variable.
type Warning struct{ Var, Message string }

var errEmpty = errors.New("must not be empty")

// Load reads the configuration from env, a lookup like os.LookupEnv.
//
// An unset variable takes the Java image's default. A variable set to "" behaves like the
// null YAML gives Jackson: the Java getter's fallback where there is one, an error where Java
// has none, and "" for strings. The first invalid value, in SupportedVars order, is returned
// as an error that starts with the variable's name.
func Load(env func(string) (string, bool)) (*Config, []Warning, error) {
	l := &loader{env: env}
	c := &Config{}

	c.SegmentCountPerNode = l.int(envSegmentCountPerNode, 64)
	// The image's YAML never sets segmentCount, repairThreadCount or clusterTimeoutInDays: their
	// getters answer their fallbacks. CFG-06 uses them.
	c.SegmentCount = 0
	c.RepairThreadCount = 1
	c.ClusterTimeoutInDays = 7
	c.RepairRunThreadCount = l.repairRunThreadCount()
	c.RepairParallelism = l.repairParallelism()
	c.RepairIntensity = l.repairIntensity()
	c.MaxPendingCompactions = l.int(envMaxPendingCompactions, 20)
	c.ScheduleDaysBetween = l.int(envScheduleDaysBetween, 7)
	c.HangingRepairTimeoutMins = l.requiredInt(envHangingRepairTimeoutMins)
	c.StorageType = l.requiredString(envStorageType)
	c.EnableCrossOrigin = strings.EqualFold(l.string(envEnableCrossOrigin), "true")
	c.IncrementalRepair = l.requiredBool(envIncrementalRepair)
	c.SubrangeIncrementalRepair = l.bool(envSubrangeIncremental, false)
	c.BlacklistTwcsTables = l.bool(envBlacklistTwcs, false)
	c.EnableDynamicSeedList = l.bool(envEnableDynamicSeedList, true)
	c.RepairManagerSchedulingIntervalSeconds = l.int(envRepairManagerSchedulingSeconds, 30)
	c.UseAddressTranslator = l.bool(envUseAddressTranslator, false)
	c.MaxParallelRepairs = l.int(envMaxParallelRepairs, 2)
	c.ScheduleRetryOnError = l.bool(envScheduleRetryOnError, false)
	c.ScheduleRetryDelay = l.duration(envScheduleRetryDelay, time.Hour)
	c.PurgeRecordsAfterInDays = l.int(envPurgeRecordsAfterInDays, 30)
	// The Java image's YAML never sets numberOfRunsToKeepPerUnit and no REAPER_* variable maps to
	// it, so getNumberOfRunsToKeepPerUnit() always answers its fallback, 50.
	c.NumberOfRunsToKeepPerUnit = 50
	// The Java image's YAML never sets percentRepairedCheckIntervalMinutes and no REAPER_* variable
	// maps to it, so getPercentRepairedCheckIntervalMinutes() always answers its fallback, 30.
	c.PercentRepairedCheckIntervalMinutes = 30
	c.DatacenterAvailability = l.datacenterAvailability()
	// configure-persistence.sh writes persistenceStoragePath only for storage type "memory".
	// "sqlite" (any case) is the Go-only alias from RGO-03 and gets the directory too.
	if path := l.string(envMemoryStorageDirectory); c.StorageType == "memory" || strings.EqualFold(c.StorageType, "sqlite") {
		c.PersistenceStoragePath = path
	}

	a := &c.AutoScheduling
	a.Enabled = l.bool(envAutoSchedulingEnabled, false)
	a.InitialDelayPeriod = l.requiredDuration(envAutoSchedulingInitialDelayPeriod)
	a.PeriodBetweenPolls = l.requiredDuration(envAutoSchedulingPeriodBetweenPolls)
	a.TimeBeforeFirstSchedule = l.requiredDuration(envAutoSchedulingTimeBeforeFirstSchedule)
	a.ScheduleSpreadPeriod = l.requiredDuration(envAutoSchedulingScheduleSpreadPeriod)
	a.Adaptive = l.bool(envAutoSchedulingAdaptive, false)
	a.Incremental = l.bool(envAutoSchedulingIncremental, false)
	a.PercentUnrepairedThreshold = l.int(envAutoSchedulingPercentUnrepaired, -1)
	a.ExcludedKeyspaces = l.list(envAutoSchedulingExcludedKeyspaces)
	a.ExcludedClusters = l.list(envAutoSchedulingExcludedClusters)

	h := &c.HTTPManagement
	h.Enabled = l.bool(envHTTPManagementEnable, false)
	h.ManagementAPIPort = l.int(envHTTPManagementPort, 8080)
	h.MgmtAPIMetricsPort = l.int(envMgmtAPIMetricsPort, 9000)
	h.Keystore = l.string(envHTTPManagementKeystorePath)
	h.Truststore = l.string(envHTTPManagementTruststorePath)
	h.TruststoresDir = l.string(envHTTPManagementTruststoresDir)
	h.MetricsTLSEnabled = l.bool(envMgmtAPIMetricsTLS, false)

	ac := &c.AccessControl
	ac.Enabled = l.bool(envAuthEnabled, true)
	ac.SessionTimeout = 10 * time.Minute
	ac.JWTSecret = l.raw(envJWTSecret) // quoted in the YAML: kept verbatim, "" included
	ac.Users = []User{{Username: l.raw(envAuthUser), Password: l.raw(envAuthPassword), Roles: []string{"operator"}}}
	// configure-authentication.sh: [ -n "$REAPER_READ_USER" ] && [ -n "$REAPER_READ_USER_PASSWORD" ]
	if ru, rp := l.raw(envReadUser), l.raw(envReadUserPassword); ru != "" && rp != "" {
		ac.Users = append(ac.Users, User{Username: ru, Password: rp, Roles: []string{"user"}})
	}

	// configure-server.sh: one application connector, https when TLS is enabled, and one http
	// admin connector; shutdownGracePeriod is not written, so Dropwizard's 30 s applies.
	app := Connector{Type: "http", Port: l.requiredInt(envServerAppPort), BindHost: l.string(envServerAppBindHost)}
	admin := Connector{Type: "http", Port: l.requiredInt(envServerAdminPort), BindHost: l.string(envServerAdminBindHost)}
	if h := l.serverTLS(); h != nil {
		app.Type, app.HTTPS = "https", h
	}
	c.Server = Server{
		ApplicationConnectors: []Connector{app},
		AdminConnectors:       []Connector{admin},
		ShutdownGracePeriod:   defaultGracePeriod,
	}

	// Env mode keeps Go's text format (LogFormat "") until CFG-15.
	c.Logging.Level = l.level(envLoggingRootLevel, slog.LevelInfo)
	c.LoggingEnvLoggers = l.loggers()
	c.Logging.Appenders = []logging.Appender{{
		Type: "console", Threshold: l.level(envLoggingConsoleThreshold, logging.LevelAll), TimeZone: time.UTC, Target: "stdout",
	}}

	if l.err != nil {
		return nil, nil, l.err
	}
	return c, l.warnings, nil
}

// loader reads variables in order and keeps the first error.
type loader struct {
	env      func(string) (string, bool)
	err      error
	warnings []Warning
}

func (l *loader) fail(name string, err error) {
	if l.err == nil {
		l.err = fmt.Errorf("%s: %w", name, err)
	}
}

func (l *loader) warn(name, format string, args ...any) {
	l.warnings = append(l.warnings, Warning{Var: name, Message: fmt.Sprintf(format, args...)})
}

// raw returns the variable's value verbatim, or its image default when unset.
func (l *loader) raw(name string) string {
	if v, ok := l.env(name); ok {
		return v
	}
	for _, s := range SupportedVars {
		if s.Name == name {
			return s.Default
		}
	}
	panic("config: " + name + " is not in SupportedVars")
}

// string returns the value as a plain YAML scalar: surrounding blanks trimmed.
func (l *loader) string(name string) string { return strings.TrimSpace(l.raw(name)) }

// value returns the trimmed value and whether it is empty (YAML null).
func (l *loader) value(name string) (string, bool) {
	v := l.string(name)
	return v, v == ""
}

func (l *loader) requiredString(name string) string {
	v, empty := l.value(name)
	if empty {
		l.fail(name, errEmpty)
	}
	return v
}

func (l *loader) int(name string, ifEmpty int) int {
	v, empty := l.value(name)
	if empty {
		return ifEmpty
	}
	n, err := yamldoc.ParseInt(v)
	if err != nil {
		l.fail(name, err)
	}
	return n
}

func (l *loader) requiredInt(name string) int {
	if _, empty := l.value(name); empty {
		l.fail(name, errEmpty)
		return 0
	}
	return l.int(name, 0)
}

func (l *loader) bool(name string, ifEmpty bool) bool {
	v, empty := l.value(name)
	if empty {
		return ifEmpty
	}
	b, err := yamldoc.ParseBool(v)
	if err != nil {
		l.fail(name, err)
	}
	return b
}

func (l *loader) requiredBool(name string) bool {
	if _, empty := l.value(name); empty {
		l.fail(name, errEmpty)
		return false
	}
	return l.bool(name, false)
}

func (l *loader) duration(name string, ifEmpty time.Duration) time.Duration {
	v, empty := l.value(name)
	if empty {
		return ifEmpty
	}
	d, err := yamldoc.ParseISODuration(v)
	if err != nil {
		l.fail(name, err)
	}
	return d
}

func (l *loader) requiredDuration(name string) time.Duration {
	if _, empty := l.value(name); empty {
		l.fail(name, errEmpty)
		return 0
	}
	return l.duration(name, 0)
}

func (l *loader) list(name string) []string {
	v, empty := l.value(name)
	if empty {
		return []string{}
	}
	items, err := ParseFlowList(v)
	if err != nil {
		l.fail(name, err)
		return []string{}
	}
	return items
}

func (l *loader) level(name string, ifEmpty slog.Level) slog.Level {
	v, empty := l.value(name)
	if empty {
		return ifEmpty
	}
	lv, err := logging.ParseLevel(v)
	if err != nil {
		l.fail(name, err)
	}
	return lv
}

func (l *loader) repairParallelism() core.RepairParallelism {
	v := l.requiredString(envRepairParallelism)
	if v == "" {
		return 0
	}
	p, err := core.ParseRepairParallelism(v)
	if err != nil {
		l.fail(envRepairParallelism, err)
	}
	return p
}

// repairIntensity enforces @DecimalMin(value = "0", inclusive = false) @Max(1).
func (l *loader) repairIntensity() float64 {
	v := l.requiredString(envRepairIntensity)
	if v == "" {
		return 0
	}
	f, err := yamldoc.ParseFloat(v)
	if err != nil {
		l.fail(envRepairIntensity, err)
		return 0
	}
	if f <= 0 || f > 1 {
		l.fail(envRepairIntensity, fmt.Errorf("%v must be greater than 0 and at most 1", f))
	}
	return f
}

func (l *loader) datacenterAvailability() DatacenterAvailability {
	v, empty := l.value(envDatacenterAvailability)
	if empty {
		return DatacenterAvailabilityAll
	}
	switch d := DatacenterAvailability(v); d {
	case DatacenterAvailabilityAll, DatacenterAvailabilityLocal, DatacenterAvailabilityEach, DatacenterAvailabilitySidecar:
		return d
	}
	l.fail(envDatacenterAvailability, fmt.Errorf("invalid value %q: want ALL, LOCAL, EACH or SIDECAR", v))
	return ""
}

// serverTLS follows configure-server.sh: any non-empty REAPER_SERVER_TLS_ENABLE (even
// "false") writes the https connector, nil otherwise, and then the other TLS variables are not
// read. The script writes the image's stores with changeit passwords and no store types,
// protocol or cipher-suite lists: Docker mode keeps crypto/tls's defaults (GoTLSDefaults).
func (l *loader) serverTLS() *HTTPSConnector {
	enable := l.raw(envServerTLSEnable)
	if enable == "" {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(enable), "true") {
		l.warn(envServerTLSEnable, "value %q enables server TLS: the Java image enables it for any non-empty value", enable)
	}
	return &HTTPSConnector{
		KeyStorePath:        l.string(envServerTLSKeystorePath),
		KeyStorePassword:    serverTLSPassword,
		TrustStorePath:      l.string(envServerTLSTruststorePath),
		TrustStorePassword:  serverTLSPassword,
		NeedClientAuth:      l.bool(envServerTLSClientAuth, false),
		DisableSNIHostCheck: l.bool(envServerTLSDisableSNI, false),
		GoTLSDefaults:       true,
	}
}

func (l *loader) loggers() []FlowEntry {
	v, empty := l.value(envLoggingLoggers)
	if empty {
		return []FlowEntry{}
	}
	entries, err := ParseFlowMap(v)
	if err != nil {
		l.fail(envLoggingLoggers, err)
		return []FlowEntry{}
	}
	for _, e := range entries {
		l.warn(envLoggingLoggers, "per-logger level for %s is ignored", e.Key)
	}
	return entries
}

// repairRunThreadCount is REAPER_REPAIR_RUN_THREADS, read only to fill RepairRunThreadCount: Go
// ignores the value, and an unreadable one keeps the image default, 15, as it always has (the
// variable is warned about, never refused).
func (l *loader) repairRunThreadCount() int {
	v, ok := l.env("REAPER_REPAIR_RUN_THREADS")
	if !ok {
		return 15
	}
	n, err := yamldoc.ParseInt(strings.TrimSpace(v))
	if err != nil {
		return 15
	}
	return n
}

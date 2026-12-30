package config

import (
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// DatacenterAvailability mirrors ReaperApplicationConfiguration.DatacenterAvailability.
type DatacenterAvailability string

// DatacenterAvailability values. FromYAML accepts all four; Validate refuses EACH and SIDECAR
// without Cassandra storage.
const (
	DatacenterAvailabilityAll     DatacenterAvailability = "ALL"
	DatacenterAvailabilityLocal   DatacenterAvailability = "LOCAL"
	DatacenterAvailabilityEach    DatacenterAvailability = "EACH"
	DatacenterAvailabilitySidecar DatacenterAvailability = "SIDECAR"
)

// IsInCollocatedMode reports whether an instance may not reach every node, so that the instances
// store for each other what they read from theirs.
//
// Java: DatacenterAvailability.isInCollocatedMode
func (a DatacenterAvailability) IsInCollocatedMode() bool {
	return a == DatacenterAvailabilityLocal || a == DatacenterAvailabilityEach || a == DatacenterAvailabilitySidecar
}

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
	// Cassandra is the decoded cassandra block. It is nil unless storageType is
	// cassandra, and never nil then (FromYAML refuses the block's absence).
	Cassandra                  *Cassandra
	ActivateQueryLogger        bool   // activateQueryLogger; getter default false
	EnableConcurrentMigrations bool   // enableConcurrentMigrations; getter default true
	EnforcedLocalNode          string // enforcedLocalNode; "" is Optional.empty()
	EnforcedLocalClusterName   string // enforcedLocalClusterName; "" is Optional.empty()
	EnforcedLocalDatacenter    string // enforcedLocalDatacenter; "" is Optional.empty()
}

// Cassandra is the decoded cassandra block: dropwizard-cassandra 4.0.0's BasicCassandraFactory
// and what Reaper reads of it (cassandra_keys.go lists every field and how Go treats it).
type Cassandra struct {
	Type                      string               // type: always "basic"
	SessionKeyspaceName       string               // sessionKeyspaceName; never "" (Java fails to start without one)
	ContactPoints             []ContactPoint       // contactPoints; empty: the driver's default, 127.0.0.1:9042
	LocalDataCenter           string               // loadBalancingPolicy.localDataCenter; "" only without contact points, or written ''
	Schema                    SchemaOptions        // schemaOptions; the driver's defaults when absent
	RequestTimeout            time.Duration        // requestOptionsFactory.requestTimeout; 0: not set (the driver's default)
	RequestDefaultIdempotence *bool                // requestOptionsFactory.requestDefaultIdempotence; nil: not set
	Auth                      *PlainTextAuth       // authProvider (plain-text); nil: none
	SSL                       bool                 // ssl: {type: jdk}
	AddressTranslations       []AddressTranslation // always nil: Java cannot bind addressTranslator type multiIpPerNode
}

// ContactPoint is dropwizard-cassandra's ContactPoint.
type ContactPoint struct {
	Host string // host
	Port int    // port, 0 to 65535
}

// SchemaOptions are SchemaOptionsFactory's values as Reaper passes them to the driver (master
// #1757): agreementTimeoutSeconds in seconds, agreementIntervalMilliseconds in milliseconds.
type SchemaOptions struct {
	AgreementTimeout       time.Duration // agreementTimeoutSeconds; default 10 s
	AgreementInterval      time.Duration // agreementIntervalMilliseconds; default 200 ms
	AgreementWarnOnFailure bool          // agreementWarnOnFailure; default true
}

// PlainTextAuth is PlainTextAuthProviderFactory. Password is a secret: Redacted hides it.
type PlainTextAuth struct {
	Username string // username; "" when null
	Password string // password; "" when null
}

// AddressTranslation is MultiIpPerNodeAddressTranslatorFactory.AddressTranslation.
type AddressTranslation struct {
	From string // from
	To   string // to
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
	Type     string          // type: "http" or "https"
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
}

// Server mirrors Dropwizard's server block (DefaultServerFactory).
type Server struct {
	ApplicationConnectors []Connector   // server.applicationConnectors; may be empty
	AdminConnectors       []Connector   // server.adminConnectors; may be empty
	ShutdownGracePeriod   time.Duration // server.shutdownGracePeriod
	// RequestLog is server.requestLog; the zero value (Docker mode, appenders: []) writes nothing.
	RequestLog logging.RequestLogConfig
}

// Warning is a non-fatal remark about one key (its YAML path) or, in Docker mode, one variable.
type Warning struct{ Var, Message string }

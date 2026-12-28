package config

import (
	"errors"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var errNotList = errors.New("cannot bind: expected a list")

// Java's getter defaults that are durations.
const (
	javaHour       = time.Hour        // getScheduleRetryDelay
	javaTenMinutes = 10 * time.Minute // AccessControlConfiguration.getSessionTimeout
)

// Java enum constants, in ordinal order, and their toString where it differs from the name.
var (
	repairParallelismNames   = []string{"SEQUENTIAL", "PARALLEL", "DATACENTER_AWARE"}
	repairParallelismStrings = []string{"sequential", "parallel", "dc_parallel"}
	datacenterNames          = []string{"ALL", "LOCAL", "EACH", "SIDECAR"}
)

func (d *decoder) iso(n *yamldoc.Node) (time.Duration, bool) {
	v, ok, err := n.ISODuration()
	d.fail(err)
	return v, ok
}

// The setters' parameter types decide what an explicit null does. A primitive setter (int,
// boolean, double) turns it into 0 or false; a wrapper leaves the field null and the getter's
// default applies. These bind one key each way.

func (d *decoder) primInt(dst *int) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) { *dst, _ = d.int(n) }
}

func (d *decoder) primBool(dst *bool) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) { *dst, _ = d.bool(n) }
}

// wrapInt keeps the default already in *dst when the value is null.
func (d *decoder) wrapInt(dst *int) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.int(n); ok {
			*dst = v
		}
	}
}

func (d *decoder) wrapBool(dst *bool) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.bool(n); ok {
			*dst = v
		}
	}
}

func (d *decoder) wrapStr(dst *string) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.str(n); ok {
			*dst = v
		}
	}
}

func (d *decoder) wrapISO(dst *time.Duration) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.iso(n); ok {
			*dst = v
		}
	}
}

// list binds a List<String> whose setter turns null into an empty list.
func (d *decoder) wrapList(dst *[]string) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.list(n); ok {
			*dst = v
			return
		}
		*dst = []string{}
	}
}

// shaped binds a key Go reads for its shape only.
func (d *decoder) shaped(s *shape) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) { d.check(n, s) }
}

// decodeReaper binds ReaperApplicationConfiguration and Dropwizard's Configuration.
func decodeReaper(d *decoder, root *yamldoc.Node, c *Config) {
	var crossOrigin string
	cassandra := cassandraStorage(root) && !d.skipCassandra
	optional := func(dst *string) func(*yamldoc.Node) { // Optional<String>: null is Optional.empty()
		return func(n *yamldoc.Node) { *dst, _ = d.str(n) }
	}
	d.object(root, fields{
		"server":  func(n *yamldoc.Node) { decodeServer(d, n, c) },
		"logging": func(n *yamldoc.Node) { decodeLogging(d, n, c) },
		"metrics": d.shaped(metricsShape),
		"admin":   d.shaped(adminShape),
		"health":  d.shaped(healthShape),

		"maxPendingCompactions": d.primInt(&c.MaxPendingCompactions),
		"segmentCount":          d.primInt(&c.SegmentCount),
		"segmentCountPerNode":   d.primInt(&c.SegmentCountPerNode),
		"repairParallelism": func(n *yamldoc.Node) {
			if i, ok := d.enum(n, repairParallelismNames, repairParallelismStrings); ok {
				c.RepairParallelism = core.RepairParallelism(i)
			}
		},
		"repairIntensity": func(n *yamldoc.Node) {
			v, _, err := n.Float()
			d.fail(err)
			c.RepairIntensity = v
		},
		"incrementalRepair":                      d.primBool(&c.IncrementalRepair),
		"subrangeIncrementalRepair":              d.primBool(&c.SubrangeIncrementalRepair),
		"blacklistTwcsTables":                    d.primBool(&c.BlacklistTwcsTables),
		"scheduleDaysBetween":                    d.primInt(&c.ScheduleDaysBetween),
		"useAddressTranslator":                   d.primBool(&c.UseAddressTranslator),
		"jmxAddressTranslator":                   d.shaped(&shape{read: "never"}),
		"repairRunThreadCount":                   d.primInt(&c.RepairRunThreadCount),
		"maxParallelRepairs":                     d.primInt(&c.MaxParallelRepairs),
		"hangingRepairTimeoutMins":               d.primInt(&c.HangingRepairTimeoutMins),
		"storageType":                            d.wrapStr(&c.StorageType),
		"enableCrossOrigin":                      d.wrapStr(&crossOrigin),
		"jmxPorts":                               d.shaped(&shape{read: "map", elem: &shape{read: "int"}}),
		"jmxCredentials":                         d.shaped(&shape{read: "map", elem: jmxCredentialsShape}),
		"jmxAuth":                                d.shaped(jmxCredentialsShape),
		"httpManagement":                         func(n *yamldoc.Node) { decodeHTTPManagement(d, n, &c.HTTPManagement) },
		"autoScheduling":                         func(n *yamldoc.Node) { decodeAutoScheduling(d, n, &c.AutoScheduling) },
		"enableDynamicSeedList":                  d.primBool(&c.EnableDynamicSeedList),
		"repairManagerSchedulingIntervalSeconds": d.primInt(&c.RepairManagerSchedulingIntervalSeconds),
		"activateQueryLogger":                    d.primBool(&c.ActivateQueryLogger),
		"jmxConnectionTimeoutInSeconds":          d.shaped(&shape{read: "int"}),
		"clusterTimeoutInDays":                   d.primInt(&c.ClusterTimeoutInDays),
		"datacenterAvailability": func(n *yamldoc.Node) {
			if i, ok := d.enum(n, datacenterNames, nil); ok {
				c.DatacenterAvailability = DatacenterAvailability(datacenterNames[i])
			}
		},
		"repairThreadCount":         d.wrapInt(&c.RepairThreadCount),
		"purgeRecordsAfterInDays":   d.wrapInt(&c.PurgeRecordsAfterInDays),
		"numberOfRunsToKeepPerUnit": d.wrapInt(&c.NumberOfRunsToKeepPerUnit),
		"cassandra": func(n *yamldoc.Node) {
			if cassandra { // any shape with another storage (warned), or in Docker mode until it renders REAPER_CASS_*
				decodeCassandra(d, n, c)
			}
		},
		"enforcedLocalNode":                   optional(&c.EnforcedLocalNode),
		"enforcedLocalClusterName":            optional(&c.EnforcedLocalClusterName),
		"enforcedLocalDatacenter":             optional(&c.EnforcedLocalDatacenter),
		"enableConcurrentMigrations":          d.primBool(&c.EnableConcurrentMigrations),
		"percentRepairedCheckIntervalMinutes": d.wrapInt(&c.PercentRepairedCheckIntervalMinutes),
		"httpClientConfiguration":             d.shaped(httpClientShape),
		"cryptograph":                         d.shaped(cryptographShape),
		"persistenceStoragePath":              d.wrapStr(&c.PersistenceStoragePath),
		"scheduleRetryOnError":                d.wrapBool(&c.ScheduleRetryOnError),
		"scheduleRetryDelay":                  d.wrapISO(&c.ScheduleRetryDelay),
		"accessControl":                       func(n *yamldoc.Node) { decodeAccessControl(d, n, &c.AccessControl) },
	})
	c.EnableCrossOrigin = strings.EqualFold(crossOrigin, "true") // isEnableCrossOrigin
	if d.err != nil {
		return
	}
	if cassandra {
		checkCassandraBlock(d, root, c)
	}
	validateReaper(d, root, c)
	classify(d, root, c)
}

// decodeHTTPManagement binds HttpManagement. A null block is Java's NullPointerException at
// startup; Go keeps the defaults, which the JMX guard refuses.
func decodeHTTPManagement(d *decoder, n *yamldoc.Node, h *HTTPManagement) {
	if n.IsAbsent() {
		return
	}
	d.object(n, fields{
		"enabled":            d.wrapBool(&h.Enabled), // Boolean = false; null is Java's NullPointerException, Go's false
		"keystore":           d.wrapStr(&h.Keystore),
		"truststore":         d.wrapStr(&h.Truststore),
		"truststoresDir":     d.wrapStr(&h.TruststoresDir),
		"mgmtApiMetricsPort": d.primInt(&h.MgmtAPIMetricsPort),
		"managementApiPort":  d.wrapInt(&h.ManagementAPIPort),
		"metricsTLSEnabled":  d.wrapBool(&h.MetricsTLSEnabled),
	})
}

// decodeAutoScheduling binds AutoSchedulingConfiguration. A null block is no auto scheduling.
func decodeAutoScheduling(d *decoder, n *yamldoc.Node, a *AutoScheduling) {
	if n.IsAbsent() {
		return
	}
	d.object(n, fields{
		"enabled":                    d.wrapBool(&a.Enabled),
		"initialDelayPeriod":         d.wrapISO(&a.InitialDelayPeriod),
		"periodBetweenPolls":         d.wrapISO(&a.PeriodBetweenPolls),
		"timeBeforeFirstSchedule":    d.wrapISO(&a.TimeBeforeFirstSchedule),
		"scheduleSpreadPeriod":       d.wrapISO(&a.ScheduleSpreadPeriod),
		"excludedKeyspaces":          d.wrapList(&a.ExcludedKeyspaces),
		"excludedClusters":           d.wrapList(&a.ExcludedClusters),
		"adaptive":                   d.wrapBool(&a.Adaptive),
		"incremental":                d.wrapBool(&a.Incremental),
		"subrangeIncrementalRepair":  d.wrapBool(&a.SubrangeIncrementalRepair),
		"percentUnrepairedThreshold": d.wrapInt(&a.PercentUnrepairedThreshold),
	})
}

// decodeAccessControl binds AccessControlConfiguration. A null block (or none) turns
// authentication off, as ReaperApplication.run does; a present one starts enabled.
func decodeAccessControl(d *decoder, n *yamldoc.Node, ac *AccessControl) {
	if n.IsAbsent() {
		return
	}
	ac.Enabled = true
	d.object(n, fields{
		"enabled":        d.wrapBool(&ac.Enabled),
		"sessionTimeout": d.wrapISO(&ac.SessionTimeout),
		"jwt": func(n *yamldoc.Node) {
			if n.IsAbsent() {
				return
			}
			d.object(n, fields{"secret": d.wrapStr(&ac.JWTSecret)})
		},
		"users": func(n *yamldoc.Node) { ac.Users = decodeUsers(d, n) },
	})
}

// decodeUsers binds List<UserConfiguration>; null is an empty list. A null user is a user with
// no name, which access control refuses at startup (Java: NullPointerException).
func decodeUsers(d *decoder, n *yamldoc.Node) []User {
	users := []User{}
	if n.IsAbsent() {
		return users
	}
	if n.Kind != yamldoc.KindSequence {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNotList})
		return users
	}
	for _, item := range n.Items() {
		u := User{Roles: []string{}}
		if !item.IsAbsent() {
			d.object(item, fields{
				"username": d.wrapStr(&u.Username),
				"password": d.wrapStr(&u.Password),
				"roles":    d.wrapList(&u.Roles),
			})
		}
		users = append(users, u)
	}
	return users
}

// Shapes of the blocks Go reads only to accept and refuse what Java does.

var jmxCredentialsShape = &shape{read: "object", fields: map[string]*shape{
	// JmxCredentials.Builder: withUsername and withPassword checkNotNull their argument.
	"username": {read: "str", nullFail: true},
	"password": {read: "str", nullFail: true},
}}

var cryptographShape = &shape{read: "poly", types: map[string]*shape{
	"symmetric": {fields: map[string]*shape{
		"type": {read: "str"}, "salt": {read: "str"}, "cipher": {read: "str"}, "cipherType": {read: "str"},
		"algorithm": {read: "str"}, "iterationCount": {read: "int"}, "keyStrength": {read: "int"},
		"systemPropertySecret": {read: "str"},
	}},
}}

func strShapes(keys ...string) map[string]*shape {
	m := make(map[string]*shape, len(keys))
	for _, k := range keys {
		m[k] = &shape{read: "str"}
	}
	return m
}

var httpClientShape = &shape{read: "object", fields: map[string]*shape{
	"timeout": {read: "dw"}, "connectionTimeout": {read: "dw"}, "connectionRequestTimeout": {read: "dw"},
	"timeToLive": {read: "dw"}, "keepAlive": {read: "dw"}, "validateAfterInactivityPeriod": {read: "dw"},
	"cookiesEnabled": {read: "bool"}, "protocolUpgradeEnabled": {read: "bool"},
	"maxConnections": {read: "int"}, "maxConnectionsPerRoute": {read: "int"}, "retries": {read: "int"},
	"userAgent": {read: "str"},
	"proxy": {read: "object", fields: map[string]*shape{
		"host": {read: "str"}, "port": {read: "int"}, "scheme": {read: "str"}, "nonProxyHosts": {read: "list"},
		"auth": {read: "object", fields: strShapes("username", "password", "authScheme", "realm", "hostname", "domain", "credentialType")},
	}},
	"tls": {read: "object", fields: func() map[string]*shape {
		m := strShapes("protocol", "provider", "keyStorePath", "keyStorePassword", "keyStoreType", "keyStoreProvider",
			"trustStorePath", "trustStorePassword", "trustStoreType", "trustStoreProvider", "certAlias")
		m["trustSelfSignedCertificates"] = &shape{read: "bool"}
		m["verifyHostname"] = &shape{read: "bool"}
		m["supportedProtocols"] = &shape{read: "list"}
		m["supportedCiphers"] = &shape{read: "list"}
		return m
	}()},
}}

// reporterShape is one Dropwizard metrics reporter: BaseReporterFactory's keys and its own.
func reporterShape(own map[string]*shape) *shape {
	f := map[string]*shape{
		"type":                 {read: "str"},
		"durationUnit":         {read: "enum", names: timeUnits, notNull: true},
		"rateUnit":             {read: "enum", names: timeUnits, notNull: true},
		"excludes":             {read: "list", notNull: true},
		"includes":             {read: "list", notNull: true},
		"frequency":            {read: "dw"},
		"useRegexFilters":      {read: "bool"},
		"useSubstringMatching": {read: "bool"},
		"excludesAttributes":   {read: "list"},
		"includesAttributes":   {read: "list"},
	}
	for k, s := range own {
		f[k] = s
	}
	return &shape{fields: f}
}

var timeUnits = []string{"NANOSECONDS", "MICROSECONDS", "MILLISECONDS", "SECONDS", "MINUTES", "HOURS", "DAYS"}

var metricsShape = &shape{read: "object", notNull: true, fields: map[string]*shape{
	"frequency":    {read: "dw", notNull: true},
	"reportOnStop": {read: "bool"},
	// MetricsFactory.setReporters copies the list: null fails binding.
	"reporters": {read: "seq", nullFail: true, elem: &shape{read: "poly", types: map[string]*shape{
		"log":      reporterShape(map[string]*shape{"logger": {read: "str"}, "markerName": {read: "str"}}),
		"console":  reporterShape(map[string]*shape{"locale": {read: "str"}, "timeZone": {read: "str"}, "output": {read: "enum", names: []string{"STDOUT", "STDERR"}}}),
		"csv":      reporterShape(map[string]*shape{"locale": {read: "str"}, "file": {read: "str"}}),
		"graphite": reporterShape(map[string]*shape{"host": {read: "str"}, "port": {read: "int"}, "prefix": {read: "str"}, "transport": {read: "str"}}),
	}}},
}}

var adminShape = &shape{read: "object", notNull: true, fields: map[string]*shape{
	"healthChecks": {read: "object", notNull: true, fields: map[string]*shape{
		"servletEnabled": {read: "bool"}, "minThreads": {read: "int"}, "maxThreads": {read: "int"}, "workQueueSize": {read: "int"},
	}},
	"tasks": {read: "object", notNull: true, fields: map[string]*shape{"printStackTraceOnError": {read: "bool"}}},
}}

var healthCheckShape = &shape{read: "object", fields: map[string]*shape{
	"name":         {read: "str1", notNull: true},
	"type":         {read: "enum", names: []string{"ALIVE", "READY"}, notNull: true},
	"critical":     {read: "bool"},
	"initialState": {read: "bool"},
	"schedule": {read: "object", notNull: true, fields: map[string]*shape{
		"initialDelay":     {read: "dw"},
		"checkInterval":    {read: "dw", notNull: true},
		"downtimeInterval": {read: "dw", notNull: true},
		"failureAttempts":  {read: "int", min0: true},
		"successAttempts":  {read: "int", min0: true},
	}},
}}

// healthShape is DefaultHealthFactory, the default (and only) HealthFactory.
var healthShape = &shape{read: "poly", fallback: "default", types: map[string]*shape{
	"default": {fields: map[string]*shape{
		"type":                          {read: "str"},
		"enabled":                       {read: "bool"},
		"healthChecks":                  {read: "seq", notNull: true, elem: healthCheckShape},
		"initialOverallState":           {read: "bool"},
		"delayedShutdownHandlerEnabled": {read: "bool"},
		"shutdownWaitPeriod":            {read: "dw", notNull: true},
		"healthCheckUrlPaths":           {read: "list", notNull: true, minSize: 1},
		"responseProvider":              {read: "poly", fallback: "json", types: map[string]*shape{"json": {fields: strShapes("type")}}},
		"responder": {read: "poly", fallback: "servlet", types: map[string]*shape{"servlet": {fields: map[string]*shape{
			"type": {read: "str"}, "cacheControlEnabled": {read: "bool"}, "cacheControlValue": {read: "str"},
		}}}},
	}},
}}

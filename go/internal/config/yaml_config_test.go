package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// probe is how one Java getter reads from a Config: get renders the Go value as Java's
// String.valueOf prints the getter's. nullAs is what Go holds where Java's getter answers null
// (an object Java leaves null, such as an absent autoScheduling): the value Go uses in its place.
type probe struct {
	get    func(*Config) string
	nullAs string
}

func itoa(f func(*Config) int) func(*Config) string {
	return func(c *Config) string { return strconv.Itoa(f(c)) }
}

func btoa(f func(*Config) bool) func(*Config) string {
	return func(c *Config) string { return strconv.FormatBool(f(c)) }
}

func stoa(f func(*Config) string) func(*Config) string {
	return func(c *Config) string { return f(c) }
}

func dtoa(f func(*Config) time.Duration) func(*Config) string {
	return func(c *Config) string { return javaDuration(f(c)) }
}

func ltoa(f func(*Config) []string) func(*Config) string {
	return func(c *Config) string { return "[" + strings.Join(f(c), ", ") + "]" }
}

// user returns user i's field, or Java's null past the end of the list.
func user(i int, f func(User) string) func(*Config) string {
	return func(c *Config) string {
		if i >= len(c.AccessControl.Users) {
			return "null"
		}
		return f(c.AccessControl.Users[i])
	}
}

// probes maps every probe path of testdata/yaml that Go keeps to its getter. A probe of a key Go
// reads and then drops (JMX, sidecar, Cassandra, Dropwizard blocks) is in dropped instead.
var probes = map[string]probe{
	"maxPendingCompactions":                  {get: itoa(func(c *Config) int { return c.MaxPendingCompactions })},
	"segmentCount":                           {get: itoa(func(c *Config) int { return c.SegmentCount })},
	"segmentCountPerNode":                    {get: itoa(func(c *Config) int { return c.SegmentCountPerNode })},
	"repairParallelism":                      {get: stoa(func(c *Config) string { return c.RepairParallelism.Name() })},
	"repairIntensity":                        {get: func(c *Config) string { return javaDouble(c.RepairIntensity) }},
	"incrementalRepair":                      {get: btoa(func(c *Config) bool { return c.IncrementalRepair })},
	"subrangeIncrementalRepair":              {get: btoa(func(c *Config) bool { return c.SubrangeIncrementalRepair })},
	"blacklistTwcsTables":                    {get: btoa(func(c *Config) bool { return c.BlacklistTwcsTables })},
	"scheduleDaysBetween":                    {get: itoa(func(c *Config) int { return c.ScheduleDaysBetween })},
	"useAddressTranslator":                   {get: btoa(func(c *Config) bool { return c.UseAddressTranslator })},
	"repairRunThreadCount":                   {get: itoa(func(c *Config) int { return c.RepairRunThreadCount })},
	"maxParallelRepairs":                     {get: itoa(func(c *Config) int { return c.MaxParallelRepairs })},
	"hangingRepairTimeoutMins":               {get: itoa(func(c *Config) int { return c.HangingRepairTimeoutMins })},
	"storageType":                            {get: stoa(func(c *Config) string { return c.StorageType })},
	"isEnableCrossOrigin()":                  {get: btoa(func(c *Config) bool { return c.EnableCrossOrigin })},
	"enableDynamicSeedList":                  {get: btoa(func(c *Config) bool { return c.EnableDynamicSeedList })},
	"repairManagerSchedulingIntervalSeconds": {get: itoa(func(c *Config) int { return c.RepairManagerSchedulingIntervalSeconds })},
	"clusterTimeoutInDays":                   {get: itoa(func(c *Config) int { return c.ClusterTimeoutInDays })},
	"datacenterAvailability":                 {get: stoa(func(c *Config) string { return string(c.DatacenterAvailability) })},
	"repairThreadCount":                      {get: itoa(func(c *Config) int { return c.RepairThreadCount })},
	"purgeRecordsAfterInDays":                {get: itoa(func(c *Config) int { return c.PurgeRecordsAfterInDays })},
	"numberOfRunsToKeepPerUnit":              {get: itoa(func(c *Config) int { return c.NumberOfRunsToKeepPerUnit })},
	"percentRepairedCheckIntervalMinutes":    {get: itoa(func(c *Config) int { return c.PercentRepairedCheckIntervalMinutes })},
	"persistenceStoragePath":                 {get: stoa(func(c *Config) string { return c.PersistenceStoragePath }), nullAs: ""},
	"scheduleRetryOnError":                   {get: btoa(func(c *Config) bool { return c.ScheduleRetryOnError })},
	"scheduleRetryDelay":                     {get: dtoa(func(c *Config) time.Duration { return c.ScheduleRetryDelay })},

	// httpManagement: null (the whole block) is Java's NullPointerException at startup; Go holds
	// the defaults, which the JMX guard refuses.
	"httpManagement.enabled":            {get: btoa(func(c *Config) bool { return c.HTTPManagement.Enabled }), nullAs: "false"},
	"httpManagement.keystore":           {get: stoa(func(c *Config) string { return c.HTTPManagement.Keystore }), nullAs: ""},
	"httpManagement.truststore":         {get: stoa(func(c *Config) string { return c.HTTPManagement.Truststore }), nullAs: ""},
	"httpManagement.truststoresDir":     {get: stoa(func(c *Config) string { return c.HTTPManagement.TruststoresDir }), nullAs: ""},
	"httpManagement.mgmtApiMetricsPort": {get: itoa(func(c *Config) int { return c.HTTPManagement.MgmtAPIMetricsPort })},
	"httpManagement.managementApiPort":  {get: itoa(func(c *Config) int { return c.HTTPManagement.ManagementAPIPort }), nullAs: "8080"},
	"httpManagement.metricsTLSEnabled":  {get: btoa(func(c *Config) bool { return c.HTTPManagement.MetricsTLSEnabled }), nullAs: "false"},

	// autoScheduling: a null block is "disabled"; a null duration is 0.
	"autoScheduling.enabled":                    {get: btoa(func(c *Config) bool { return c.AutoScheduling.Enabled }), nullAs: "false"},
	"autoScheduling.initialDelayPeriod":         {get: dtoa(func(c *Config) time.Duration { return c.AutoScheduling.InitialDelayPeriod }), nullAs: "PT0S"},
	"autoScheduling.periodBetweenPolls":         {get: dtoa(func(c *Config) time.Duration { return c.AutoScheduling.PeriodBetweenPolls }), nullAs: "PT0S"},
	"autoScheduling.timeBeforeFirstSchedule":    {get: dtoa(func(c *Config) time.Duration { return c.AutoScheduling.TimeBeforeFirstSchedule }), nullAs: "PT0S"},
	"autoScheduling.scheduleSpreadPeriod":       {get: dtoa(func(c *Config) time.Duration { return c.AutoScheduling.ScheduleSpreadPeriod }), nullAs: "PT0S"},
	"autoScheduling.excludedKeyspaces":          {get: ltoa(func(c *Config) []string { return c.AutoScheduling.ExcludedKeyspaces }), nullAs: "[]"},
	"autoScheduling.excludedClusters":           {get: ltoa(func(c *Config) []string { return c.AutoScheduling.ExcludedClusters }), nullAs: "[]"},
	"autoScheduling.adaptive":                   {get: btoa(func(c *Config) bool { return c.AutoScheduling.Adaptive }), nullAs: "false"},
	"autoScheduling.incremental":                {get: btoa(func(c *Config) bool { return c.AutoScheduling.Incremental }), nullAs: "false"},
	"autoScheduling.subrangeIncrementalRepair":  {get: btoa(func(c *Config) bool { return c.AutoScheduling.SubrangeIncrementalRepair }), nullAs: "false"},
	"autoScheduling.percentUnrepairedThreshold": {get: itoa(func(c *Config) int { return c.AutoScheduling.PercentUnrepairedThreshold })},

	// accessControl: a null block is "authentication off"; a null jwt or secret is "".
	"accessControl.enabled":           {get: btoa(func(c *Config) bool { return c.AccessControl.Enabled }), nullAs: "false"},
	"accessControl.sessionTimeout":    {get: dtoa(func(c *Config) time.Duration { return c.AccessControl.SessionTimeout }), nullAs: "PT10M"},
	"accessControl.jwt":               {get: stoa(func(c *Config) string { return c.AccessControl.JWTSecret }), nullAs: ""},
	"accessControl.jwt.secret":        {get: stoa(func(c *Config) string { return c.AccessControl.JWTSecret }), nullAs: ""},
	"accessControl.users":             {get: func(c *Config) string { return users(c.AccessControl.Users) }, nullAs: "[]"},
	"accessControl.users[0].username": {get: user(0, func(u User) string { return u.Username })},
	"accessControl.users[0].password": {get: user(0, func(u User) string { return u.Password }), nullAs: ""},
	"accessControl.users[0].roles":    {get: user(0, func(u User) string { return "[" + strings.Join(u.Roles, ", ") + "]" })},
	"accessControl.users[1].username": {get: user(1, func(u User) string { return u.Username })},
	"accessControl.users[1].password": {get: user(1, func(u User) string { return u.Password })},
	"accessControl.users[1].roles":    {get: user(1, func(u User) string { return "[" + strings.Join(u.Roles, ", ") + "]" })},
}

// cassProbes are the probes of the cassandra block's honored keys (getCassandraFactory()...).
// Java's null is Go's zero value or "null" as get renders it.
var cassProbes = map[string]probe{
	"@class":                                       {get: cass(func(*Cassandra) string { return "BasicCassandraFactory" })},
	".sessionKeyspaceName":                         {get: cass(func(c *Cassandra) string { return c.SessionKeyspaceName })},
	".contactPoints":                               {get: cass(func(c *Cassandra) string { return fmt.Sprintf("%v", c.ContactPoints) })},
	".contactPoints[0].host":                       {get: contactPoint(0, true)},
	".contactPoints[0].port":                       {get: contactPoint(0, false)},
	".contactPoints[1].host":                       {get: contactPoint(1, true)},
	".contactPoints[1].port":                       {get: contactPoint(1, false)},
	".contactPoints[2].host":                       {get: contactPoint(2, true)},
	".loadBalancingPolicy@class":                   {get: cass(func(*Cassandra) string { return "DefaultPolicyFactory" })}, // absent: the driver's default, the same policy
	".loadBalancingPolicy.localDataCenter":         {get: cass(func(c *Cassandra) string { return c.LocalDataCenter }), nullAs: ""},
	".schemaOptions.agreementIntervalMilliseconds": {get: cass(func(c *Cassandra) string { return strconv.FormatInt(c.Schema.AgreementInterval.Milliseconds(), 10) }), nullAs: "200"},
	".schemaOptions.agreementTimeoutSeconds": {get: cass(func(c *Cassandra) string {
		return strconv.FormatFloat(c.Schema.AgreementTimeout.Seconds(), 'f', -1, 64)
	}), nullAs: "10"},
	".schemaOptions.agreementWarnOnFailure": {get: cass(func(c *Cassandra) string { return strconv.FormatBool(c.Schema.AgreementWarnOnFailure) }), nullAs: "true"},
	".requestOptionsFactory.requestTimeout": {get: cass(func(c *Cassandra) string { return c.RequestTimeout.String() }), nullAs: "0s"},
	".requestOptionsFactory.requestDefaultIdempotence": {get: cass(func(c *Cassandra) string {
		if c.RequestDefaultIdempotence == nil {
			return "null"
		}
		return strconv.FormatBool(*c.RequestDefaultIdempotence)
	})},
	".authProvider":            {get: cass(func(c *Cassandra) string { return nullOr(c.Auth != nil, "set") })},
	".authProvider@class":      {get: cass(func(c *Cassandra) string { return nullOr(c.Auth != nil, "PlainTextAuthProviderFactory") })},
	".authProvider.username":   {get: cass(func(c *Cassandra) string { return authField(c, func(a *PlainTextAuth) string { return a.Username }) }), nullAs: ""},
	".authProvider.password":   {get: cass(func(c *Cassandra) string { return authField(c, func(a *PlainTextAuth) string { return a.Password }) }), nullAs: ""},
	".ssl":                     {get: cass(func(c *Cassandra) string { return nullOr(c.SSL, "set") })},
	".ssl@class":               {get: cass(func(c *Cassandra) string { return nullOr(c.SSL, "JdkSslFactory") })},
	".addressTranslator":       {get: cass(func(*Cassandra) string { return "null" })},
	".addressTranslator@class": {get: cass(func(*Cassandra) string { return "null" })},
}

func init() {
	for k, p := range cassProbes {
		probes["getCassandraFactory()"+k] = p
	}
	probes["activateQueryLogger"] = probe{get: btoa(func(c *Config) bool { return c.ActivateQueryLogger })}
	probes["enableConcurrentMigrations"] = probe{get: btoa(func(c *Config) bool { return c.EnableConcurrentMigrations })}
	probes["enforcedLocalNode"] = probe{get: stoa(func(c *Config) string { return c.EnforcedLocalNode }), nullAs: ""}
	probes["enforcedLocalClusterName"] = probe{get: stoa(func(c *Config) string { return c.EnforcedLocalClusterName }), nullAs: ""}
	probes["enforcedLocalDatacenter"] = probe{get: stoa(func(c *Config) string { return c.EnforcedLocalDatacenter }), nullAs: ""}
}

// cass reads the decoded cassandra block; a probe of it with no block is a test error.
func cass(f func(*Cassandra) string) func(*Config) string {
	return func(c *Config) string {
		if c.Cassandra == nil {
			return "<no cassandra block>"
		}
		return f(c.Cassandra)
	}
}

func contactPoint(i int, host bool) func(*Config) string {
	return cass(func(c *Cassandra) string {
		switch {
		case i >= len(c.ContactPoints):
			return "null"
		case host:
			return c.ContactPoints[i].Host
		}
		return strconv.Itoa(c.ContactPoints[i].Port)
	})
}

func nullOr(set bool, v string) string {
	if set {
		return v
	}
	return "null"
}

func authField(c *Cassandra, f func(*PlainTextAuth) string) string {
	if c.Auth == nil {
		return "null"
	}
	return f(c.Auth)
}

// dwEquivalent: Java prints a Dropwizard Duration ("10 seconds"), Go a time.Duration.
func dwEquivalent(probe, got, java string) bool {
	if !strings.HasSuffix(probe, ".requestTimeout") {
		return false
	}
	d, err := yamldoc.ParseDWDuration(java)
	return err == nil && d.String() == got
}

// users renders a user list as the capture's probe of accessControl.users only sees it: empty.
func users(us []User) string {
	if len(us) == 0 {
		return "[]"
	}
	return fmt.Sprintf("%d users", len(us))
}

// dropped are probes of keys Go reads for shape, then drops (warned or refused by name).
var dropped = regexp.MustCompile(`^(jmx|cryptograph|enableCrossOrigin$|` +
	`get(HttpClientConfiguration|MetricsFactory|AdminFactory|HealthFactory)\(\)|` +
	`getCassandraFactory\(\)(\.(sessionName|retryPolicy|metricsEnabled|validationQuery|compression|protocolVersion|` +
	`shutdownGracePeriod|healthCheckTimeout|timestampGenerator|reconnectionPolicyFactory|speculativeExecutionPolicy|` +
	`poolingOptions|cassandraOptions|sessionMetrics|nodeMetrics|schemaOptions$|requestOptionsFactory$|` +
	`requestOptionsFactory\.request(Consistency|PageSize|SerialConsistency)|` +
	`loadBalancingPolicy\.(slowAvoidance|dataCenterFailoverAllowLocalConsistencyLevels|dcFailoverMaxNodesPerRemoteDc))|$))`)

// yamlDeviations are the captures where Go knowingly differs from Java, with Go's outcome.
var yamlDeviations = map[string]string{
	// CFG-05, kept by CAS-03: with SQLite storage the cassandra block is accepted in any shape
	// (and warned about), so that a SQLite user's file still loads.
	"cassandra_nonsense":    "OK",
	"cassandra_scalar":      "OK",
	"cassandra_unknown_key": "OK",
	"cassandra-memory-list": "OK",
	// Go's user list has no null: a null user is a user with no name, which access control
	// refuses at startup as Java does (Java: NullPointerException).
	"users_item_null": "OK",
}

func TestFromYAML_captures(t *testing.T) {
	files, err := filepath.Glob("testdata/yaml/*.yml")
	if err != nil || len(files) < 300 {
		t.Fatalf("captures: %d files, %v", len(files), err)
	}
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		t.Run(name, func(t *testing.T) { replayYAML(t, name, file) })
	}
}

// fromFile parses and decodes one capture input.
func fromFile(t *testing.T, file string) (*Config, []Warning, error) {
	t.Helper()
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	root, err := yamldoc.Parse(src)
	if err != nil {
		return nil, nil, err
	}
	return FromYAML(root)
}

func replayYAML(t *testing.T, name, file string) {
	out, err := os.ReadFile(strings.TrimSuffix(file, ".yml") + ".out")
	if err != nil {
		t.Fatalf("no capture: %v", err)
	}
	java := string(out)
	cfg, _, err := fromFile(t, file)
	if want, ok := yamlDeviations[name]; ok {
		if got := outcomeOf(err); got != want {
			t.Fatalf("deviation changed: Go %s (%v), want %s", got, err, want)
		}
		return
	}
	if !strings.HasPrefix(java, "OK\n") {
		checkJavaError(t, java, err)
		return
	}
	if strings.Contains(java, "\nlogging@configure=failed: ") {
		// Java loads the file, then fails to start when Dropwizard configures logging (CFG-11).
		// Go refuses it, or (a logger's file appender, CFG-13) fails to build its handler.
		if err == nil {
			if _, _, herr := logging.NewHandler(cfg.Logging, io.Discard, io.Discard); herr != nil {
				return
			}
		}
		if !errors.As(err, new(*StartupError)) {
			t.Fatalf("Java fails to start, Go: %v", err)
		}
		return
	}
	if err != nil {
		var se *StartupError
		if errors.As(err, &se) {
			return // Java loads the file; Go refuses it by name (TestFromYAML_classification)
		}
		t.Fatalf("Java accepts, Go refuses: %v", err)
	}
	src, _ := os.ReadFile(file)
	names := probesOf(string(src))
	values := javaValuesOf(java, names)
	for i, p := range names {
		if dropped.MatchString(p) {
			continue
		}
		pr, ok := probes[p]
		if !ok && strings.HasPrefix(p, "logback:") {
			pr, ok = logbackProbe(p), true
		}
		if !ok {
			t.Fatalf("no probe for %q", p)
		}
		want := values[i]
		if want == "null" {
			want = pr.nullAs
		}
		got := pr.get(cfg)
		if strings.HasSuffix(p, "StoreType") && strings.EqualFold(got, want) {
			continue // Go upper-cases store types (CFG-07); Java keeps them as written
		}
		if loggingEquivalent(p, got, values[i]) || dwEquivalent(p, got, values[i]) {
			continue
		}
		if got != want && got != values[i] {
			t.Errorf("%s: Java %q, Go %q", p, values[i], got)
		}
	}
}

func outcomeOf(err error) string {
	if err != nil {
		return "ERROR"
	}
	return "OK"
}

var (
	javaPathRE     = regexp.MustCompile(`(?:Failed to parse configuration|Incorrect type of value|Unrecognized field) at: ([^;\n]+)`)
	violationRE    = regexp.MustCompile(`(?m)^  \* (.+)$`)
	emptyConfigRE  = regexp.MustCompile(`Configuration at .* must not be empty`)
	malformedRE    = regexp.MustCompile(`Malformed YAML at line: (\d+)`)
	validationHead = regexp.MustCompile(`has (?:an error|the following errors):\n`)
)

// checkJavaError compares Java's refusal with Go's: a binding error at the same path, or the
// same list of violations.
func checkJavaError(t *testing.T, java string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("Java refuses, Go accepts: %s", java)
	}
	if m := javaPathRE.FindStringSubmatch(java); m != nil {
		var pe *yamldoc.PathError
		if !errors.As(err, &pe) {
			t.Fatalf("Java refuses at %q, Go: %v", m[1], err)
		}
		if want := strings.TrimSpace(m[1]); pe.Path != want {
			t.Errorf("Java refuses at %q, Go at %q: %v", want, pe.Path, err)
		}
		return
	}
	if m := malformedRE.FindStringSubmatch(java); m != nil {
		var pe *yamldoc.PathError
		if !errors.As(err, &pe) || !strings.Contains(err.Error(), "line "+m[1]+":") {
			t.Errorf("Java refuses the YAML at line %s, Go: %v", m[1], err)
		}
		return
	}
	if emptyConfigRE.MatchString(java) {
		return // yamldoc.Parse refuses an empty document (CFG-01)
	}
	if !validationHead.MatchString(java) {
		t.Fatalf("unknown Java error: %s", java)
	}
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("Java fails validation, Go: %v", err)
	}
	var want []string
	for _, m := range violationRE.FindAllStringSubmatch(java, -1) {
		want = append(want, m[1])
	}
	var got []string
	for _, v := range ve.Violations {
		got = append(got, v.Error())
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("violations:\n Go   %q\n Java %q", got, want)
	}
}

func probesOf(src string) []string {
	first, _, _ := strings.Cut(src, "\n")
	list, ok := strings.CutPrefix(first, "# probe:")
	if !ok {
		return nil
	}
	var out []string
	for _, p := range strings.Split(list, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// javaValuesOf splits the lines after OK into the probes' values.
func javaValuesOf(out string, names []string) []string {
	rest := strings.TrimPrefix(out, "OK\n")
	values := make([]string, len(names))
	for i, p := range names {
		rest = strings.TrimPrefix(rest, p+"=")
		end := len(rest) - 1
		if i+1 < len(names) {
			end = strings.Index(rest, "\n"+names[i+1]+"=")
		}
		values[i], rest = rest[:end], rest[end+1:]
	}
	return values
}

// javaDuration renders d as java.time.Duration.toString does, for d >= 0.
func javaDuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}
	h, m := d/time.Hour, (d%time.Hour)/time.Minute
	s := d % time.Minute
	out := "PT"
	if h != 0 {
		out += strconv.FormatInt(int64(h), 10) + "H"
	}
	if m != 0 {
		out += strconv.FormatInt(int64(m), 10) + "M"
	}
	if s != 0 {
		out += strconv.FormatFloat(s.Seconds(), 'f', -1, 64) + "S"
	}
	return out
}

// javaDouble renders f as Java's Double.toString does.
func javaDouble(f float64) string {
	if a := math.Abs(f); a != 0 && (a < 1e-3 || a >= 1e7) {
		mant, exp, _ := strings.Cut(strconv.FormatFloat(f, 'e', -1, 64), "e")
		if !strings.Contains(mant, ".") {
			mant += ".0"
		}
		return mant + "E" + strings.TrimPrefix(strings.TrimPrefix(exp, "+"), "0")
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

func TestJavaRenderings(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0: "PT0S", time.Hour: "PT1H", 90 * time.Second: "PT1M30S", 1500 * time.Millisecond: "PT1.5S", 26 * time.Hour: "PT26H",
	} {
		if got := javaDuration(d); got != want {
			t.Errorf("javaDuration(%v) = %q, want %q", d, got, want)
		}
	}
	for f, want := range map[float64]string{0.9: "0.9", 1: "1.0", 1e-300: "1.0E-300", 0: "0.0", 2.5e7: "2.5E7"} {
		if got := javaDouble(f); got != want {
			t.Errorf("javaDouble(%v) = %q, want %q", f, got, want)
		}
	}
}

func TestFromYAML_defaults(t *testing.T) {
	cfg, warnings, err := fromFile(t, "testdata/yaml/absent_all.yml")
	if err != nil || len(warnings) != 0 {
		t.Fatalf("FromYAML = %v, %v", warnings, err)
	}
	out, _ := os.ReadFile("testdata/yaml/absent_all.out")
	src, _ := os.ReadFile("testdata/yaml/absent_all.yml")
	names := probesOf(string(src))
	for i, v := range javaValuesOf(string(out), names) {
		if pr, ok := probes[names[i]]; ok && v != "null" && pr.get(cfg) != v {
			t.Errorf("%s: Java %q, Go %q", names[i], v, pr.get(cfg))
		}
	}
	// Absent blocks Java leaves null: Go's stand-ins.
	if cfg.AccessControl.Enabled || cfg.AutoScheduling.Enabled || cfg.HTTPManagement.Enabled {
		t.Errorf("absent accessControl/autoScheduling/httpManagement must be disabled: %+v", cfg)
	}
	if s := cfg.Server; s.ShutdownGracePeriod != 30*time.Second ||
		!equalConnectors(s.ApplicationConnectors, []Connector{{Type: "http", Port: 8080}}) ||
		!equalConnectors(s.AdminConnectors, []Connector{{Type: "http", Port: 8081}}) {
		t.Errorf("Server = %+v, want Dropwizard's defaults", cfg.Server)
	}
	if l := cfg.Logging; l.Level != 0 || len(l.Appenders) != 1 || l.Appenders[0].Threshold != logging.LevelAll || len(l.Loggers) != 0 {
		t.Errorf("Logging = %+v, want Dropwizard's defaults", cfg.Logging)
	}
}

func TestFromYAML_cassandraAnyShape(t *testing.T) {
	root, err := yamldoc.Parse([]byte("storageType: memory\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\n" +
		"repairIntensity: 0.9\nrepairParallelism: PARALLEL\nrepairRunThreadCount: 15\ncassandra: {foo: [1, {bar: 2}]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	_, warnings, err := FromYAML(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings) != 1 || warnings[0].Var != "cassandra" {
		t.Errorf("warnings = %+v, want one at cassandra", warnings)
	}
}

// Jackson binds before Bean Validation runs: a file with an unknown key and a missing required
// field fails on the unknown key only (Review Focus 3).
func TestFromYAML_decodeBeforeValidate(t *testing.T) {
	_, _, err := fromFile(t, "testdata/yaml/invalid_unknown_and_missing.yml")
	var pe *yamldoc.PathError
	var ve *ValidationError
	if !errors.As(err, &pe) || pe.Path != "fooBar" || errors.As(err, &ve) {
		t.Fatalf("FromYAML = %v, want only the unknown key", err)
	}
	_, _, err = fromFile(t, "testdata/yaml/invalid_type_and_missing.yml")
	if !errors.As(err, &pe) || pe.Path != "segmentCount" {
		t.Fatalf("FromYAML = %v, want only the type error", err)
	}
}

// Validation comes before refusals: Java refuses the file on its constraints first.
func TestFromYAML_validateBeforeRefuse(t *testing.T) {
	root, err := yamldoc.Parse([]byte("storageType: ''\nhealth: {}\n"))
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = FromYAML(root)
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("FromYAML = %v, want a ValidationError", err)
	}
	want := "  * hangingRepairTimeoutMins must not be null\n  * incrementalRepair must not be null\n" +
		"  * repairIntensity must not be null\n  * repairParallelism must not be null\n" +
		"  * repairRunThreadCount must not be null\n  * storageType may not be empty"
	if ve.Error() != want {
		t.Errorf("Error() =\n%s\nwant\n%s", ve.Error(), want)
	}
}

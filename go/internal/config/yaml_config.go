package config

import (
	"errors"
	"log/slog"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// FromYAML turns a parsed cassandra-reaper.yml into a Config, as Dropwizard does with
// ReaperApplicationConfiguration: Jackson binds the keys (the first error, in document order,
// is a *yamldoc.PathError), Bean Validation then checks the result (every violation at once, a
// *ValidationError), and keys Go does not support are warned about or refused by name (a
// *StartupError), never dropped in silence. Warning.Var holds the key's YAML path.
//
// Absent keys take the Java getter's default; an explicit null takes what Java makes of it.
func FromYAML(root *yamldoc.Node) (*Config, []Warning, error) {
	d := &decoder{}
	cfg := javaDefaults()
	decodeReaper(d, root, cfg)
	if d.err != nil {
		return nil, nil, d.err
	}
	if err := d.validation(); err != nil {
		return nil, nil, err
	}
	if d.refusal != nil {
		return nil, nil, d.refusal
	}
	return cfg, d.warnings, nil
}

// decoder walks the tree as Jackson binds it. It keeps the first decode error (Jackson stops
// there), every Bean Validation violation, the first refusal, and the warnings.
type decoder struct {
	warnings   []Warning
	err        error
	violations []Violation
	refusal    error
}

// fail keeps the first error only.
func (d *decoder) fail(err error) {
	if d.err == nil && err != nil {
		d.err = err
	}
}

// warn records that the key at path is read and then ignored. The message never holds a value.
func (d *decoder) warn(path, reason string) {
	d.warnings = append(d.warnings, Warning{Var: path, Message: path + " is set but ignored by Go Reaper (" + reason + ")"})
}

// refuse keeps the first refusal of a key Go cannot honour.
func (d *decoder) refuse(path, message string) {
	if d.refusal == nil {
		d.refusal = &StartupError{Var: path, Message: message}
	}
}

// violate records a Bean Validation violation at the Jackson path (printed in Bean Validation's
// form, "a.b[0].c").
func (d *decoder) violate(path, message string) {
	d.violations = append(d.violations, Violation{Path: strings.ReplaceAll(path, ".[", "["), Message: message})
}

// fields are a Java class's properties: key to the function that binds its value.
type fields map[string]func(n *yamldoc.Node)

// object binds the mapping n key by key in document order, as Jackson does: an unknown key is
// Dropwizard's "Unrecognized field" at its path. n must not be null.
func (d *decoder) object(n *yamldoc.Node, fs fields) {
	if d.err != nil {
		return
	}
	keys := make([]string, 0, len(fs))
	for k := range fs {
		keys = append(keys, k)
	}
	if n.Kind != yamldoc.KindMapping {
		d.fail(n.CheckKeys(keys...))
		return
	}
	for _, e := range n.Entries() {
		bind, ok := fs[e.Key]
		if !ok {
			d.fail(n.CheckKeys(keys...))
			return
		}
		bind(e.Node)
		if d.err != nil {
			return
		}
	}
}

// The typed reads: the value and whether Java's setter received a non-null one. A read error is
// kept as the decode error.

func (d *decoder) int(n *yamldoc.Node) (int, bool) {
	v, ok, err := n.Int()
	d.fail(err)
	return v, ok && err == nil
}

func (d *decoder) bool(n *yamldoc.Node) (bool, bool) {
	v, ok, err := n.Bool()
	d.fail(err)
	return v, ok && err == nil
}

func (d *decoder) str(n *yamldoc.Node) (string, bool) {
	v, ok, err := n.Str()
	d.fail(err)
	return v, ok && err == nil
}

func (d *decoder) list(n *yamldoc.Node) ([]string, bool) {
	v, ok, err := n.StringList()
	d.fail(err)
	return v, ok && err == nil
}

// enum reads an enum as Dropwizard's FuzzyEnumModule does (Enums.fromStringFuzzy): blanks
// removed, - and . read as _, the constant's name in any case; else its toString in any case.
// It returns the index of the match in names.
func (d *decoder) enum(n *yamldoc.Node, names, strs []string) (int, bool) {
	s, ok := d.str(n)
	if !ok {
		return 0, false
	}
	fuzzy := strings.NewReplacer(" ", "", "\n", "", "\r", "", "\t", "", "-", "_", ".", "_").Replace(s)
	for i, name := range names {
		if strings.EqualFold(name, fuzzy) {
			return i, true
		}
	}
	for i, str := range strs {
		if strings.EqualFold(str, s) {
			return i, true
		}
	}
	d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("Incorrect type of value: not one of " + strings.Join(names, ", "))})
	return 0, false
}

// shape describes a value Go reads for its shape only (a key it warns about, refuses, or a
// Dropwizard block it does not use), so that it accepts and refuses what Java does.
type shape struct {
	read     string            // int, bool, str, enum, dw, iso, list, object, poly, seq, map, any, never
	fields   map[string]*shape // object
	types    map[string]*shape // poly: the object of each type id
	fallback string            // poly: the type id used when "type" is absent or unknown ("": refused)
	names    []string          // enum
	elem     *shape            // seq, map
	notNull  bool              // @NotNull: an explicit null is a violation
	nullFail bool              // a builder's checkNotNull: an explicit null fails binding
	minSize  int               // @Size(min): a list shorter than this is a violation
	min0     bool              // @Min(0)
}

// check binds n against s, recording errors and violations as Jackson and Bean Validation do.
func (d *decoder) check(n *yamldoc.Node, s *shape) {
	if d.err != nil || n == nil {
		return
	}
	if n.Kind == yamldoc.KindNull {
		switch {
		case s.nullFail:
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("Failed to parse configuration: N/A")})
		case s.notNull:
			d.violate(n.Path, "must not be null")
		}
		return
	}
	switch s.read {
	case "int":
		if v, ok := d.int(n); ok && s.min0 && v < 0 {
			d.violate(n.Path, "must be greater than or equal to 0")
		}
	case "bool":
		d.bool(n)
	case "str":
		d.str(n)
	case "str1": // @Size(min = 1)
		if v, ok := d.str(n); ok && v == "" {
			d.violate(n.Path, "size must be between 1 and 2147483647")
		}
	case "enum":
		d.enum(n, s.names, nil)
	case "dw":
		_, _, err := n.DWDuration()
		d.fail(err)
	case "iso":
		_, _, err := n.ISODuration()
		d.fail(err)
	case "list":
		if l, ok := d.list(n); ok && len(l) < s.minSize {
			d.violate(n.Path, "size must be between 1 and 2147483647")
		}
	case "object":
		d.checkObject(n, s.fields)
	case "poly":
		d.checkPoly(n, s)
	case "seq":
		d.checkSeq(n, s)
	case "map":
		if n.Kind != yamldoc.KindMapping {
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("Failed to parse configuration: expected a mapping")})
			return
		}
		for _, e := range n.Entries() {
			d.check(e.Node, s.elem)
		}
	case "never":
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("Failed to parse configuration: no value of this type can be built")})
	}
}

func (d *decoder) checkObject(n *yamldoc.Node, fs map[string]*shape) {
	bind := make(fields, len(fs))
	for k, s := range fs {
		bind[k] = func(v *yamldoc.Node) { d.check(v, s) }
	}
	d.object(n, bind)
	if d.err != nil {
		return
	}
	// An absent key keeps its initializer, which passes its constraints, except a "" string
	// under @Size(min = 1) (HealthCheckConfiguration.name).
	for k, s := range fs {
		if s.read == "str1" && n.Get(k) == nil {
			d.violate(joinPath(n.Path, k), "size must be between 1 and 2147483647")
		}
	}
}

// joinPath is the Jackson path of key under the node at path.
func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func (d *decoder) checkSeq(n *yamldoc.Node, s *shape) {
	if n.Kind != yamldoc.KindSequence {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNotList})
		return
	}
	if len(n.Items()) < s.minSize {
		d.violate(n.Path, "size must be between 1 and 2147483647")
	}
	for _, item := range n.Items() {
		d.check(item, s.elem)
	}
}

// checkPoly binds a @JsonTypeInfo(property = "type") value: the type id picks the class.
func (d *decoder) checkPoly(n *yamldoc.Node, s *shape) {
	id := s.fallback
	if n.Kind == yamldoc.KindMapping {
		if t := n.Get("type"); !t.IsAbsent() {
			if v, ok := d.str(t); ok {
				if _, known := s.types[v]; known || s.fallback == "" {
					id = v
				}
			}
		}
	}
	obj, ok := s.types[id]
	if d.err != nil {
		return
	}
	if !ok || n.Kind != yamldoc.KindMapping {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("Failed to parse configuration: missing or unknown type id")})
		return
	}
	d.checkObject(n, obj.fields)
}

// The hooks for Dropwizard's own blocks. server is CFG-07's, logging CFG-11's: until then they
// accept the block unread and leave Dropwizard's defaults.

func decodeServer(_ *decoder, _ *yamldoc.Node, _ *Config) {}

func decodeLogging(_ *decoder, _ *yamldoc.Node, _ *Config) {}

// javaDefaults is a Config with every Java getter's default: what an absent key gives.
// Blocks Java leaves null (accessControl, autoScheduling) are off. Server and Logging are
// Dropwizard's defaults: application port 8080, admin port 8081, level INFO, console threshold ALL.
func javaDefaults() *Config {
	return &Config{
		MaxPendingCompactions:                  20,
		SegmentCountPerNode:                    64,
		ScheduleDaysBetween:                    7,
		MaxParallelRepairs:                     2,
		EnableDynamicSeedList:                  true,
		RepairManagerSchedulingIntervalSeconds: 30,
		ClusterTimeoutInDays:                   7,
		DatacenterAvailability:                 DatacenterAvailabilityAll,
		RepairThreadCount:                      1,
		PurgeRecordsAfterInDays:                30,
		NumberOfRunsToKeepPerUnit:              50,
		PercentRepairedCheckIntervalMinutes:    30,
		ScheduleRetryDelay:                     javaHour,
		AutoScheduling:                         AutoScheduling{PercentUnrepairedThreshold: -1, ExcludedKeyspaces: []string{}, ExcludedClusters: []string{}},
		HTTPManagement:                         HTTPManagement{ManagementAPIPort: 8080, MgmtAPIMetricsPort: 9000},
		AccessControl:                          AccessControl{SessionTimeout: javaTenMinutes, Users: []User{}},
		Server:                                 Server{App: Connector{Port: 8080}, Admin: Connector{Port: 8081}},
		Logging:                                Logging{RootLevel: slog.LevelInfo, ConsoleThreshold: LevelAll, Loggers: []FlowEntry{}},
	}
}

// topLevelKeys are Configuration's and ReaperApplicationConfiguration's properties.
var topLevelKeys = []string{
	"server", "logging", "metrics", "admin", "health",
	"maxPendingCompactions", "segmentCount", "segmentCountPerNode", "repairParallelism", "repairIntensity",
	"incrementalRepair", "subrangeIncrementalRepair", "blacklistTwcsTables", "scheduleDaysBetween",
	"useAddressTranslator", "jmxAddressTranslator", "repairRunThreadCount", "maxParallelRepairs",
	"hangingRepairTimeoutMins", "storageType", "enableCrossOrigin", "jmxPorts", "jmxCredentials", "jmxAuth",
	"httpManagement", "autoScheduling", "enableDynamicSeedList", "repairManagerSchedulingIntervalSeconds",
	"activateQueryLogger", "jmxConnectionTimeoutInSeconds", "clusterTimeoutInDays", "datacenterAvailability",
	"repairThreadCount", "purgeRecordsAfterInDays", "numberOfRunsToKeepPerUnit", "cassandra",
	"enforcedLocalNode", "enforcedLocalClusterName", "enforcedLocalDatacenter", "enableConcurrentMigrations",
	"percentRepairedCheckIntervalMinutes", "httpClientConfiguration", "cryptograph", "persistenceStoragePath",
	"scheduleRetryOnError", "scheduleRetryDelay", "accessControl",
}

// isTopLevelKey reports whether key is a property of the configuration root.
func isTopLevelKey(key string) bool { return slices.Contains(topLevelKeys, key) }

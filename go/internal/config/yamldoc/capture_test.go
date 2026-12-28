package yamldoc

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestCaptures replays every capture of testdata/jackson: it binds the file with a small
// emulation of the Java classes involved (field, the schema below) on top of yamldoc's reads,
// and checks that Go accepts and refuses what Java does, at the same path, and reads the same
// values for the probed paths.
//
// The schema holds only the keys and Java rules the captures use; the decoders of later tickets
// own the real key sets.
func TestCaptures(t *testing.T) {
	files, err := filepath.Glob("testdata/jackson/*.yml")
	if err != nil || len(files) < 400 {
		t.Fatalf("captures: %d files, %v", len(files), err)
	}
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		t.Run(name, func(t *testing.T) { replay(t, name, file) })
	}
}

// deviations are the captures where Go knowingly differs from Java, with the Go outcome the
// test pins instead. Each is in the CFG-01 report.
var deviations = map[string]string{
	// Go's []string has no null: a null item reads as "".
	"list_items": "OK autoScheduling.excludedKeyspaces=[1, true, , 1.5]",
	// yaml.v3 refuses an alias of an anchor that does not exist; Jackson reads it as a string.
	"alias_unknown": "ERROR",
}

// field is how Java binds one path: the read, and what the getter returns for an explicit
// null and for an absent key.
type field struct {
	read      string // int, bool, float, str, enum, iso, dw, size, list, object, poly, map, any
	primitive bool   // the setter takes a primitive: null (or "", "null") binds 0 / false
	null      string // the getter's value after an explicit null; "" means null
	absent    string // the getter's value when the key is absent; "" means null
	nullError bool   // an explicit null fails binding (DefaultLoggingFactory.setLoggers)
	defObject bool   // an absent object is a default instance, not null
	keys      []string
	types     map[string][]string // poly: the keys of each type id
}

var (
	credKeys    = []string{"username", "password"}
	enumNames   = map[string]string{"SEQUENTIAL": "sequential", "PARALLEL": "parallel", "DATACENTER_AWARE": "dc_parallel"}
	connectors  = map[string][]string{"http": {"type", "port", "bindHost"}, "https": {"type", "port", "bindHost"}}
	appenderMap = map[string][]string{
		"console": {"type", "threshold", "logFormat", "timeZone", "target"},
		"file":    {"type", "threshold", "logFormat", "timeZone", "currentLogFilename", "archive", "maxFileSize"},
	}
)

var schema = map[string]field{
	"": {read: "object", keys: []string{
		"storageType", "hangingRepairTimeoutMins", "incrementalRepair", "repairIntensity", "repairParallelism",
		"repairRunThreadCount", "persistenceStoragePath", "enforcedLocalNode", "scheduleRetryOnError",
		"purgeRecordsAfterInDays", "scheduleRetryDelay", "server", "logging", "autoScheduling", "jmxPorts",
		"jmxCredentials", "jmxAuth",
	}},
	"storageType":              {read: "str"},
	"hangingRepairTimeoutMins": {read: "int", primitive: true},
	"incrementalRepair":        {read: "bool", primitive: true},
	"repairIntensity":          {read: "float", primitive: true},
	"repairParallelism":        {read: "enum"},
	"repairRunThreadCount":     {read: "int", primitive: true},
	"persistenceStoragePath":   {read: "str"},
	"enforcedLocalNode":        {read: "str"},
	"scheduleRetryOnError":     {read: "bool", null: "false", absent: "false"},
	"purgeRecordsAfterInDays":  {read: "int", null: "30", absent: "30"},
	"scheduleRetryDelay":       {read: "iso", null: "PT1H", absent: "PT1H"},

	"server":                                    {read: "object", defObject: true, keys: []string{"shutdownGracePeriod", "adminMinThreads", "applicationConnectors", "adminConnectors"}},
	"server.shutdownGracePeriod":                {read: "dw", absent: "30 seconds"},
	"server.adminMinThreads":                    {read: "int", primitive: true, absent: "1"},
	"server.applicationConnectors":              {read: "poly", types: connectors},
	"server.adminConnectors":                    {read: "poly", types: connectors},
	"server.applicationConnectors.[*].type":     {read: "str"},
	"server.applicationConnectors.[*].port":     {read: "int", primitive: true},
	"server.applicationConnectors.[*].bindHost": {read: "str"},
	"server.adminConnectors.[*].type":           {read: "str"},
	"server.adminConnectors.[*].port":           {read: "int", primitive: true},
	"server.adminConnectors.[*].bindHost":       {read: "str"},

	"logging":                                  {read: "object", defObject: true, keys: []string{"level", "loggers", "appenders"}},
	"logging.level":                            {read: "str", absent: "INFO"},
	"logging.loggers":                          {read: "map", nullError: true, absent: "{}"},
	"logging.loggers.*":                        {read: "any"},
	"logging.appenders":                        {read: "poly", types: appenderMap},
	"logging.appenders.[*].type":               {read: "str"},
	"logging.appenders.[*].threshold":          {read: "str"},
	"logging.appenders.[*].logFormat":          {read: "str"},
	"logging.appenders.[*].timeZone":           {read: "str"},
	"logging.appenders.[*].target":             {read: "str"},
	"logging.appenders.[*].currentLogFilename": {read: "str"},
	"logging.appenders.[*].archive":            {read: "bool", primitive: true},
	"logging.appenders.[*].maxFileSize":        {read: "size"},

	"autoScheduling":                   {read: "object", keys: []string{"enabled", "excludedKeyspaces", "excludedClusters"}},
	"autoScheduling.enabled":           {read: "bool"},
	"autoScheduling.excludedKeyspaces": {read: "list", null: "[]", absent: "[]"},
	"autoScheduling.excludedClusters":  {read: "list", null: "[]", absent: "[]"},

	"jmxPorts":                  {read: "map"},
	"jmxPorts.*":                {read: "int"},
	"jmxCredentials":            {read: "map"},
	"jmxCredentials.*":          {read: "object", keys: credKeys},
	"jmxCredentials.*.username": {read: "str"},
	"jmxCredentials.*.password": {read: "str"},
	"jmxAuth":                   {read: "object", keys: credKeys},
	"jmxAuth.username":          {read: "str"},
	"jmxAuth.password":          {read: "str"},
}

// binding is the result of binding one file: an error, or every node with its schema pattern.
type binding struct {
	t     *testing.T
	nodes map[string]bound // by Jackson path
}

type bound struct {
	node    *Node
	pattern string
}

func replay(t *testing.T, name, file string) {
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.ReadFile(strings.TrimSuffix(file, ".yml") + ".out")
	if err != nil {
		t.Fatalf("no capture: %v", err)
	}
	java := string(out)
	b := &binding{t: t, nodes: map[string]bound{}}
	root, err := Parse(src)
	if err == nil {
		err = b.bind(root, "")
	}
	got := b.outcome(err, probesOf(string(src)))
	if want, ok := deviations[name]; ok {
		if !strings.HasPrefix(got, want) {
			t.Errorf("deviation changed: got %q, want %q", got, want)
		}
		return
	}
	if !strings.HasPrefix(java, "OK\n") {
		b.checkError(java, err)
		return
	}
	if err != nil {
		t.Fatalf("Java accepts, Go refuses: %v", err)
	}
	probes := probesOf(string(src))
	values := javaValues(java, probes)
	for i, probe := range probes {
		kind, value := b.probe(probe)
		if !same(kind, values[i], value) {
			t.Errorf("%s: Java %q, Go %q", probe, values[i], value)
		}
	}
}

// javaValues splits the lines after OK into the probes' values, which may span lines.
func javaValues(out string, probes []string) []string {
	rest := strings.TrimPrefix(out, "OK\n")
	values := make([]string, len(probes))
	for i, p := range probes {
		rest = strings.TrimPrefix(rest, p+"=")
		end := len(rest) - 1 // the final newline
		if i+1 < len(probes) {
			end = strings.Index(rest, "\n"+probes[i+1]+"=")
		}
		values[i], rest = rest[:end], rest[end+1:]
	}
	return values
}

// outcome renders the Go result like a capture, for the deviations.
func (b *binding) outcome(err error, probes []string) string {
	if err != nil {
		return "ERROR"
	}
	s := "OK"
	for _, p := range probes {
		_, v := b.probe(p)
		s += " " + p + "=" + v
	}
	return s
}

func probesOf(src string) []string {
	first, _, _ := strings.Cut(src, "\n")
	list, ok := strings.CutPrefix(first, "# probe:")
	if !ok {
		return nil
	}
	var probes []string
	for _, p := range strings.Split(list, ",") {
		if p = strings.TrimSpace(p); p != "" {
			probes = append(probes, p)
		}
	}
	return probes
}

var (
	errorPathRE  = regexp.MustCompile(`(?:Failed to parse configuration|Incorrect type of value|Unrecognized field) at: ([^;\n]+)`)
	notNullRE    = regexp.MustCompile(`\* (\S+) must not be null`)
	rootErrorsRE = regexp.MustCompile(`Malformed YAML|must not be empty|Failed to parse configuration;|HV000116`)
)

// checkError compares a Java error with Go's: a binding error must be a Go error at the same
// path; a validation error (Bean Validation, which yamldoc does not do) must bind in Go, with
// the values Java's message names as null being null.
func (b *binding) checkError(java string, err error) {
	t := b.t
	var pe *PathError
	if m := errorPathRE.FindStringSubmatch(java); m != nil || rootErrorsRE.MatchString(java) {
		want := ""
		if m != nil {
			want = strings.TrimSpace(m[1])
		}
		if !errors.As(err, &pe) {
			t.Fatalf("Java refuses at %q, Go: %v", want, err)
		}
		if pe.Path != want {
			t.Errorf("Java refuses at %q, Go at %q: %v", want, pe.Path, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("Java fails validation only, Go refuses: %v", err)
	}
	for _, m := range notNullRE.FindAllStringSubmatch(java, -1) {
		if _, v := b.probe(m[1]); v != "null" {
			t.Errorf("Java: %s is null, Go: %q", m[1], v)
		}
	}
}

func (b *binding) schemaOf(pattern string) field {
	f, ok := schema[pattern]
	if !ok {
		b.t.Fatalf("no schema for %q", pattern)
	}
	return f
}

// bind walks the tree as Jackson binds it: keys in source order, the first error wins.
func (b *binding) bind(n *Node, pattern string) error {
	b.nodes[n.Path] = bound{n, pattern}
	f := b.schemaOf(pattern)
	if n.Kind == KindNull {
		if f.nullError {
			return &PathError{Path: n.Path, Err: errors.New("null")}
		}
		return nil
	}
	switch f.read {
	case "object":
		return b.bindObject(n, pattern, f.keys)
	case "poly":
		return b.bindPoly(n, pattern, f.types)
	case "map":
		if n.Kind != KindMapping {
			return &PathError{Path: n.Path, Err: errors.New("not a map")}
		}
		for _, e := range n.Entries() {
			if err := b.bind(e.Node, pattern+".*"); err != nil {
				return err
			}
		}
		return nil
	case "any":
		return nil
	}
	if _, err := read(n, f.read); !errors.Is(err, errNotPresent) {
		return err
	}
	return nil
}

func (b *binding) bindObject(n *Node, pattern string, keys []string) error {
	if n.Kind != KindMapping {
		return &PathError{Path: n.Path, Err: errors.New("not an object")}
	}
	checked := n.CheckKeys(keys...)
	for _, e := range n.Entries() {
		if !slices.Contains(keys, e.Key) {
			var pe *PathError
			if !errors.As(checked, &pe) || pe.Path != e.Node.Path {
				b.t.Errorf("CheckKeys = %v, want the unknown key %s", checked, e.Node.Path)
			}
			return checked
		}
		if err := b.bind(e.Node, joinKey(pattern, e.Key)); err != nil {
			return err
		}
	}
	return nil
}

func (b *binding) bindPoly(n *Node, pattern string, types map[string][]string) error {
	if n.Kind != KindSequence {
		return &PathError{Path: n.Path, Err: errors.New("not a list")}
	}
	for _, item := range n.Items() {
		b.nodes[item.Path] = bound{item, pattern + ".[*]"}
		id, _, err := item.Get("type").Str()
		keys, known := types[id]
		if err != nil || !known || item.Kind != KindMapping {
			return &PathError{Path: item.Path, Err: errors.New("no known type id")}
		}
		if err := b.bindObject(item, pattern+".[*]", keys); err != nil {
			return err
		}
	}
	return nil
}

// read reads n with the read of its field and renders the value for comparison; errNotPresent
// when the read gives no value (null, or null-like text for a number).
func read(n *Node, kind string) (string, error) {
	var (
		v       string
		present bool
		err     error
	)
	switch kind {
	case "int":
		var i int
		i, present, err = n.Int()
		v = strconv.Itoa(i)
	case "bool":
		var x bool
		x, present, err = n.Bool()
		v = strconv.FormatBool(x)
	case "float":
		var f float64
		f, present, err = n.Float()
		v = strconv.FormatFloat(f, 'g', -1, 64)
	case "str":
		v, present, err = n.Str()
	case "enum":
		if v, present, err = n.Str(); present && err == nil {
			v, err = enumOf(n, v)
		}
	case "iso":
		d, p, e := n.ISODuration()
		v, present, err = strconv.FormatInt(int64(d), 10), p, e
	case "dw":
		dd, p, e := n.DWDuration()
		v, present, err = strconv.FormatInt(int64(dd), 10), p, e
	case "size":
		var s int64
		s, present, err = n.DataSize()
		v = strconv.FormatInt(s, 10)
	case "list":
		var l []string
		l, present, err = n.StringList()
		v = "[" + strings.Join(l, ", ") + "]"
	default:
		return "", fmt.Errorf("no read %q", kind)
	}
	if err != nil {
		return "", err
	}
	if !present {
		return "", errNotPresent
	}
	return v, nil
}

var errNotPresent = errors.New("not present")

// enumOf binds an enum as Jackson does with ACCEPT_CASE_INSENSITIVE_ENUMS, and renders it as
// RepairParallelism.toString does.
func enumOf(n *Node, s string) (string, error) {
	for name, str := range enumNames {
		if strings.EqualFold(name, s) {
			return str, nil
		}
	}
	return "", &PathError{Path: n.Path, Err: fmt.Errorf("not a RepairParallelism: %q", s)}
}

// probe returns the read kind of a probed path and its value, rendered as Java prints it where
// the kinds compare as text.
func (b *binding) probe(probe string) (string, string) {
	path, level := strings.CutSuffix(probe, "@level")
	path = strings.ReplaceAll(path, "[", ".[")
	bn, ok := b.nodes[path]
	if !ok {
		return b.absent(path)
	}
	f := b.schemaOf(bn.pattern)
	n := bn.node
	if level {
		l, present, err := n.Level()
		if err != nil || !present {
			return "level", fmt.Sprint(err)
		}
		return "level", l
	}
	switch f.read {
	case "any":
		return "str", jsonOf(n)
	case "map":
		return "str", mapOf(n)
	}
	if n.Kind == KindNull {
		return f.read, nullValue(f)
	}
	v, err := read(n, f.read)
	if errors.Is(err, errNotPresent) {
		return f.read, nullValue(f)
	}
	if err != nil {
		return f.read, "error: " + err.Error()
	}
	return f.read, v
}

// nullValue is what the getter returns after an explicit null.
func nullValue(f field) string {
	switch {
	case f.primitive && f.read == "bool":
		return "false"
	case f.primitive && f.read == "float":
		return "0.0"
	case f.primitive:
		return "0"
	case f.null != "":
		return f.null
	}
	return "null"
}

// absent is the getter's value for a path whose key, or one of whose objects, is missing.
func (b *binding) absent(path string) (string, string) {
	parts := strings.Split(path, ".")
	pattern := ""
	for i, p := range parts {
		if strings.HasPrefix(p, "[") {
			p = "[*]"
		}
		pattern = joinKey(pattern, p)
		f := b.schemaOf(pattern)
		if _, ok := b.nodes[strings.Join(parts[:i+1], ".")]; ok {
			continue
		}
		if i == len(parts)-1 || !f.defObject {
			if f.absent == "" {
				return f.read, "null"
			}
			return f.read, f.absent
		}
	}
	return "", "null"
}

// jsonOf renders a node as Jackson's JsonNode.toString does.
func jsonOf(n *Node) string {
	switch n.Kind {
	case KindNull:
		return "null"
	case KindSequence:
		var items []string
		for _, it := range n.Items() {
			items = append(items, jsonOf(it))
		}
		return "[" + strings.Join(items, ",") + "]"
	case KindMapping:
		var entries []string
		for _, e := range n.Entries() {
			entries = append(entries, strconv.Quote(e.Key)+":"+jsonOf(e.Node))
		}
		return "{" + strings.Join(entries, ",") + "}"
	}
	s, _, _ := n.Str()
	if n.scalar.tok == tokString || n.scalar.tok == tokBinary {
		return strconv.Quote(s)
	}
	return s
}

// mapOf renders a map of JsonNode as Java's Map.toString does.
func mapOf(n *Node) string {
	var entries []string
	for _, e := range n.Entries() {
		entries = append(entries, e.Key+"="+jsonOf(e.Node))
	}
	return "{" + strings.Join(entries, ", ") + "}"
}

// same compares a Java value with Go's: numbers and durations by value, the rest as text.
func same(kind, java, goValue string) bool {
	if java == goValue {
		return true
	}
	switch kind {
	case "float":
		a, err1 := strconv.ParseFloat(strings.Replace(java, "Infinity", "Inf", 1), 64)
		b, err2 := strconv.ParseFloat(goValue, 64)
		return err1 == nil && err2 == nil && (a == b || (math.IsNaN(a) && math.IsNaN(b)))
	case "iso":
		return javaISONanos(java) == goValue
	case "dw":
		return javaDWNanos(java) == goValue
	case "size":
		return javaSizeBytes(java) == goValue
	}
	return false
}

var javaISORE = regexp.MustCompile(`^PT(?:(-?\d+)H)?(?:(-?\d+)M)?(?:(-?\d+)(?:\.(\d+))?S)?$`)

// javaISONanos reads java.time.Duration.toString ("PT25H", "PT-0.5S") as nanoseconds, clamped
// to time.Duration's range as Node.ISODuration clamps.
func javaISONanos(s string) string {
	m := javaISORE.FindStringSubmatch(s)
	if m == nil {
		return "bad " + s
	}
	total := new(big.Int)
	for i, unit := range []int64{3600e9, 60e9, 1e9} {
		if m[i+1] != "" {
			v, _ := new(big.Int).SetString(m[i+1], 10)
			total.Add(total, v.Mul(v, big.NewInt(unit)))
		}
	}
	if m[4] != "" {
		frac, _ := new(big.Int).SetString((m[4] + "000000000")[:9], 10)
		if strings.HasPrefix(m[3], "-") {
			frac.Neg(frac)
		}
		total.Add(total, frac)
	}
	return clamp(total)
}

func clamp(v *big.Int) string {
	if v.Cmp(big.NewInt(math.MaxInt64)) > 0 {
		return strconv.FormatInt(math.MaxInt64, 10)
	}
	if v.Cmp(big.NewInt(math.MinInt64)) < 0 {
		return strconv.FormatInt(math.MinInt64, 10)
	}
	return v.String()
}

// The unit names io.dropwizard.util.Duration.toString and DataSize.toString print.
var (
	dwUnits = map[string]int64{"nanosecond": 1, "microsecond": 1e3, "millisecond": 1e6, "second": 1e9,
		"minute": 60e9, "hour": 3600e9, "day": 86400e9}
	sizeBits = map[string]int64{"byte": 8, "kilobyte": 8e3, "megabyte": 8e6, "gigabyte": 8e9,
		"terabyte": 8e12, "petabyte": 8e15, "kibibyte": 8 << 10, "mebibyte": 8 << 20,
		"gibibyte": 8 << 30, "tebibyte": 8 << 40, "pebibyte": 8 << 50}
)

func countAndUnit(s string) (int64, string) {
	c, u, _ := strings.Cut(s, " ")
	n, _ := strconv.ParseInt(c, 10, 64)
	return n, strings.TrimSuffix(u, "s")
}

// javaDWNanos is the nanoseconds of a Dropwizard Duration, saturated as TimeUnit.toNanos is.
func javaDWNanos(s string) string {
	n, u := countAndUnit(s)
	v := new(big.Int).Mul(big.NewInt(n), big.NewInt(dwUnits[u]))
	return clamp(v)
}

// javaSizeBytes is DataSize.toBytes, with Java's long overflow.
func javaSizeBytes(s string) string {
	n, u := countAndUnit(s)
	return strconv.FormatInt(n*sizeBits[u]/8, 10)
}

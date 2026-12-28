package config

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// configurationDoc is the operators' reference this test holds to the decoder.
const configurationDoc = "../../docs/configuration.md"

// docRow is one row of a key table in configuration.md: its keys (the first cell's, in
// backticks; a bare name after the first takes the first's parent, as in
// "`autoScheduling.adaptive`, `incremental`"), its treatment cell and the whole row.
type docRow struct {
	keys      []string
	treatment string
	text      string
}

// docSections reads configuration.md's key tables, by the heading of the section holding them
// (up to the next heading of any level).
func docSections(t *testing.T) map[string][]docRow {
	t.Helper()
	b, err := os.ReadFile(configurationDoc)
	if err != nil {
		t.Fatal(err)
	}
	parens := regexp.MustCompile(` \([^)]*\)`)
	ticked := regexp.MustCompile("`([^`]+)`")
	sections := map[string][]docRow{}
	var heading string
	treatmentCol := -1
	for line := range strings.SplitSeq(string(b), "\n") {
		switch {
		case strings.HasPrefix(line, "#"):
			heading = strings.TrimSpace(strings.TrimLeft(line, "#"))
			treatmentCol = -1
			continue
		case !strings.HasPrefix(line, "|"):
			treatmentCol = -1
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if treatmentCol < 0 { // a header row
			treatmentCol = slices.Index(cells, "Treatment")
			continue
		}
		if strings.HasPrefix(cells[0], "---") || treatmentCol >= len(cells) {
			continue
		}
		var keys []string
		parent := ""
		for i, m := range ticked.FindAllStringSubmatch(parens.ReplaceAllString(cells[0], ""), -1) {
			k := m[1]
			if i == 0 {
				if j := strings.LastIndex(k, "."); j >= 0 {
					parent = k[:j+1]
				}
			} else if !strings.Contains(k, ".") {
				k = parent + k
			}
			keys = append(keys, k)
		}
		sections[heading] = append(sections[heading], docRow{keys: keys, treatment: strings.ToLower(cells[treatmentCol]), text: strings.ToLower(line)})
	}
	return sections
}

// treatments are the three words of configuration.md's rule, strongest last.
var treatments = []string{"supported", "warned", "refused"}

// checkRow fails unless one of rows has key, its treatment cell names a treatment, and the
// row names strongest, the strongest treatment the decoder gives one of key's values.
func checkRow(t *testing.T, section string, rows []docRow, key, strongest string) {
	t.Helper()
	i := slices.IndexFunc(rows, func(r docRow) bool { return slices.Contains(r.keys, key) })
	if i < 0 {
		t.Errorf("%s: no row for `%s`", section, key)
		return
	}
	r := rows[i]
	if !slices.ContainsFunc(treatments, func(w string) bool { return strings.Contains(r.treatment, w) }) {
		t.Errorf("%s: `%s`'s treatment %q names none of %v", section, key, r.treatment, treatments)
	}
	if strongest != "" && !strings.Contains(r.text, strongest) {
		t.Errorf("%s: `%s` is %s for some value, which its row does not say: %s", section, key, strongest, r.text)
	}
}

// strongestOf is the strongest of a and b.
func strongestOf(a, b string) string {
	if slices.Index(treatments, b) > slices.Index(treatments, a) {
		return b
	}
	return a
}

// Every key CFG-05 (Reaper's), CFG-07 (serverFields) and CFG-11 (loggingFields) classify has a
// row in configuration.md, in its section, whose treatment cell names supported, warned or
// refused; the row names the strongest treatment any value of the key gets.
func TestConfigurationDoc_everyKeyHasARow(t *testing.T) {
	sections := docSections(t)
	missing := map[string]bool{}
	section := func(heading string) []docRow {
		t.Helper()
		rows, ok := sections[heading]
		if !ok && !missing[heading] {
			missing[heading] = true
			t.Errorf("configuration.md has no table under %q", heading)
		}
		return rows
	}

	serverSections := map[string]string{
		"server": "The server", "http": "Connectors (`type: http` and `type: https`)",
		"https": "Connectors (`type: http` and `type: https`)", "gzip": "`gzip`",
		"logback-access": "`requestLog`", "classic": "`requestLog`", "external": "`requestLog`",
	}
	type sectionKey struct{ section, key string }
	strongest := map[sectionKey]string{}
	for _, f := range serverFields {
		s, ok := serverSections[f.class]
		if !ok {
			t.Fatalf("serverFields class %q has no section", f.class)
		}
		k := sectionKey{s, f.key}
		strongest[k] = strongestOf(strongest[k], f.treatment)
	}
	for _, f := range loggingFields {
		k := sectionKey{"`logging`", f.key}
		strongest[k] = strongestOf(strongest[k], f.treatment)
	}
	for k, s := range strongest {
		checkRow(t, k.section, section(k.section), k.key, s)
	}

	reaperRows := append(slices.Clone(section("Reaper's keys")), section("Dropwizard's `metrics`, `admin` and `health`")...)
	for _, k := range reaperKeys {
		checkRow(t, "Reaper's keys", reaperRows, k, "")
	}
}

// reaperKeys are Reaper's own keys (ReaperApplicationConfiguration, CFG-05) and Dropwizard's
// metrics, admin and health, as configuration.md names them; server and logging have their
// own tables. TestReaperKeys_known holds the list to the decoder.
var reaperKeys = []string{
	"segmentCountPerNode", "segmentCount", "maxPendingCompactions", "repairParallelism", "repairIntensity",
	"incrementalRepair", "subrangeIncrementalRepair", "blacklistTwcsTables", "scheduleDaysBetween",
	"repairRunThreadCount", "repairThreadCount", "maxParallelRepairs", "hangingRepairTimeoutMins", "storageType",
	"persistenceStoragePath", "enableCrossOrigin", "enableDynamicSeedList", "repairManagerSchedulingIntervalSeconds",
	"clusterTimeoutInDays", "datacenterAvailability", "purgeRecordsAfterInDays", "numberOfRunsToKeepPerUnit",
	"percentRepairedCheckIntervalMinutes", "scheduleRetryOnError", "scheduleRetryDelay",

	"autoScheduling", "autoScheduling.enabled", "autoScheduling.initialDelayPeriod", "autoScheduling.periodBetweenPolls",
	"autoScheduling.timeBeforeFirstSchedule", "autoScheduling.scheduleSpreadPeriod", "autoScheduling.excludedKeyspaces",
	"autoScheduling.excludedClusters", "autoScheduling.adaptive", "autoScheduling.incremental",
	"autoScheduling.subrangeIncrementalRepair", "autoScheduling.percentUnrepairedThreshold",

	"httpManagement", "httpManagement.enabled", "httpManagement.managementApiPort", "httpManagement.mgmtApiMetricsPort",
	"httpManagement.keystore", "httpManagement.truststore", "httpManagement.truststoresDir",
	"httpManagement.metricsTLSEnabled",

	"accessControl", "accessControl.enabled", "accessControl.sessionTimeout", "accessControl.jwt",
	"accessControl.jwt.secret", "accessControl.users", "accessControl.users[].username",
	"accessControl.users[].password", "accessControl.users[].roles",

	"jmxPorts", "jmxCredentials", "jmxAuth", "jmxConnectionTimeoutInSeconds", "useAddressTranslator", "cryptograph",
	"jmxAddressTranslator", "enforcedLocalNode", "enforcedLocalClusterName", "enforcedLocalDatacenter", "cassandra",
	"activateQueryLogger", "enableConcurrentMigrations", "httpClientConfiguration",

	"metrics.frequency", "metrics.reporters", "metrics.reportOnStop",
	"admin.healthChecks.servletEnabled", "admin.healthChecks.minThreads", "admin.healthChecks.maxThreads",
	"admin.healthChecks.workQueueSize", "admin.tasks.printStackTraceOnError", "health",
}

// yamlAt is a document setting path (configuration.md's form: "a.b", "a.list[].c") to value.
func yamlAt(path, value string) string {
	head, rest, nested := strings.Cut(path, ".")
	list := strings.HasSuffix(head, "[]")
	head = strings.TrimSuffix(head, "[]")
	if !nested {
		return head + ": " + value + "\n"
	}
	var b strings.Builder
	b.WriteString(head + ":\n")
	for i, l := range strings.Split(strings.TrimSuffix(yamlAt(rest, value), "\n"), "\n") {
		switch {
		case list && i == 0:
			b.WriteString("  - " + l + "\n")
		case list:
			b.WriteString("    " + l + "\n")
		default:
			b.WriteString("  " + l + "\n")
		}
	}
	return b.String()
}

// TestReaperKeys_known: FromYAML knows every key of reaperKeys (no "Unrecognized field") and
// refuses notAKey in its place; every key decodeReaper and its blocks bind is listed.
func TestReaperKeys_known(t *testing.T) {
	decode := func(src string) error {
		root, err := yamldoc.Parse([]byte(src))
		if err != nil {
			t.Fatalf("%v:\n%s", err, src)
		}
		_, _, err = FromYAML(root)
		return err
	}
	for _, k := range reaperKeys {
		if err := decode(yamlAt(k, "~")); yamldoc.IsUnrecognized(err) {
			t.Errorf("%s: %v", k, err)
		}
		i := strings.LastIndex(k, ".")
		unknown := k[:i+1] + "notAKey"
		if err := decode(yamlAt(unknown, "~")); !yamldoc.IsUnrecognized(err) {
			t.Errorf("%s: %v, want Unrecognized field", unknown, err)
		}
	}

	// The keys of the fields literals in reaper_keys.go, by the block their function binds.
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "reaper_keys.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	prefixes := map[string]string{
		"decodeReaper": "", "decodeHTTPManagement": "httpManagement.", "decodeAutoScheduling": "autoScheduling.",
		"decodeAccessControl": "accessControl.", "decodeUsers": "accessControl.users[].",
	}
	shapes := map[string]*shape{"metrics.": metricsShape, "admin.healthChecks.": adminShape.fields["healthChecks"],
		"admin.tasks.": adminShape.fields["tasks"]}
	listed := func(prefix, key string) bool {
		return slices.ContainsFunc(reaperKeys, func(k string) bool {
			return strings.HasPrefix(k, prefix) && (strings.HasSuffix(k, "."+key) || k == key)
		})
	}
	found := 0
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		prefix, ok := prefixes[fn.Name.Name]
		if !ok {
			continue
		}
		ast.Inspect(fn, func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			if id, isIdent := lit.Type.(*ast.Ident); !isIdent || id.Name != "fields" {
				return true
			}
			for _, e := range lit.Elts {
				key, err := strconv.Unquote(e.(*ast.KeyValueExpr).Key.(*ast.BasicLit).Value)
				if err != nil {
					t.Fatal(err)
				}
				found++
				if key == "server" || key == "logging" || key == "metrics" || key == "admin" {
					continue // their own tables, or the shapes below
				}
				if !listed(prefix, key) {
					t.Errorf("%s binds %s%s, which reaperKeys does not list", fn.Name.Name, prefix, key)
				}
			}
			return true
		})
	}
	if found < 60 {
		t.Errorf("found %d keys in reaper_keys.go's fields literals: the parse missed them", found)
	}
	for prefix, s := range shapes {
		for key := range s.fields {
			if !listed(prefix, key) {
				t.Errorf("%s%s is bound but reaperKeys does not list it", prefix, key)
			}
		}
	}
}

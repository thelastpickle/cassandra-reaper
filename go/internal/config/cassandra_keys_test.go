package config

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// cassandraRefusals are the cassandra-* captures Java loads that Go refuses, by the path it
// names: Java fails to start on the first group (ReaperApplication retries the storage
// forever), and Go does not support the second. Every other capture Java loads, Go loads too.
var cassandraRefusals = map[string]string{
	// Java fails to start (captured with java -jar <jar> server against a Cassandra node).
	"cassandra-block-absent":               "cassandra",
	"cassandra-block-null":                 "cassandra",
	"cassandra-absent-contactPoints":       "cassandra.contactPoints",
	"cassandra-null-contactPoints":         "cassandra.contactPoints",
	"cassandra-cp-item-null":               "cassandra.contactPoints[0]",
	"cassandra-cp-no-host":                 "cassandra.contactPoints[0].host",
	"cassandra-cp-host-null":               "cassandra.contactPoints[0].host",
	"cassandra-cp-no-port":                 "cassandra.contactPoints[0].port",
	"cassandra-cp-port-null":               "cassandra.contactPoints[0].port",
	"cassandra-cp-port-range":              "cassandra.contactPoints[0].port",
	"cassandra-absent-loadBalancingPolicy": "cassandra.loadBalancingPolicy.localDataCenter",
	"cassandra-null-loadBalancingPolicy":   "cassandra.loadBalancingPolicy.localDataCenter",
	"cassandra-lb-default-nodc":            "cassandra.loadBalancingPolicy.localDataCenter",
	"cassandra-lb-dc-null":                 "cassandra.loadBalancingPolicy.localDataCenter",
	"cassandra-absent-sessionKeyspaceName": "cassandra.sessionKeyspaceName",
	"cassandra-null-sessionKeyspaceName":   "cassandra.sessionKeyspaceName",
	"cassandra-keyspace-empty":             "cassandra.sessionKeyspaceName",
	// Go does not support it.
	"cassandra-lb-basic":                     "cassandra.loadBalancingPolicy.type",
	"cassandra-lb-inferring":                 "cassandra.loadBalancingPolicy.type",
	"cassandra-lb-slow":                      "cassandra.loadBalancingPolicy.slowAvoidance",
	"cassandra-lb-failover-local":            "cassandra.loadBalancingPolicy.dataCenterFailoverAllowLocalConsistencyLevels",
	"cassandra-lb-failover-nodes":            "cassandra.loadBalancingPolicy.dcFailoverMaxNodesPerRemoteDc",
	"cassandra-request-consistency":          "cassandra.requestOptionsFactory.requestConsistency",
	"cassandra-request-serial":               "cassandra.requestOptionsFactory.requestSerialConsistency",
	"cassandra-request-pagesize":             "cassandra.requestOptionsFactory.requestPageSize",
	"cassandra-ssl-default":                  "cassandra.ssl.type",
	"cassandra-ssl-sni":                      "cassandra.ssl.type",
	"cassandra-at-ec2":                       "cassandra.addressTranslator",
	"cassandra-protocol-default":             "cassandra.protocolVersion",
	"cassandra-protocol-dse":                 "cassandra.protocolVersion",
	"cassandra-options-string":               "cassandra.cassandraOptions",
	"cassandra-options-duration":             "cassandra.cassandraOptions",
	"cassandra-speculative-constant":         "cassandra.speculativeExecutionPolicy.type",
	"cassandra-speculative-constant-zero":    "cassandra.speculativeExecutionPolicy.type",
	"cassandra-pooling-set":                  "cassandra.poolingOptions.maxRequestsPerConnection",
	"cassandra-timestamp-server":             "cassandra.timestampGenerator.type",
	"cassandra-timestamp-thread":             "cassandra.timestampGenerator.type",
	"cassandra-reconnection-constant":        "cassandra.reconnectionPolicyFactory",
	"cassandra-reconnection-exponential-set": "cassandra.reconnectionPolicyFactory",
}

// TestCassandra_captureOutcomes holds Go to the refusals above, exactly: TestFromYAML_captures
// lets any refusal stand for a Java configuration Go does not serve.
func TestCassandra_captureOutcomes(t *testing.T) {
	files, err := filepath.Glob("testdata/yaml/cassandra-*.yml")
	if err != nil || len(files) < 150 {
		t.Fatalf("captures: %d files, %v", len(files), err)
	}
	seen := map[string]bool{}
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		out, err := os.ReadFile(strings.TrimSuffix(file, ".yml") + ".out")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(out), "OK\n") || yamlDeviations[name] != "" {
			continue
		}
		seen[name] = true
		_, _, err = fromFile(t, file)
		want, refused := cassandraRefusals[name]
		var se *StartupError
		switch {
		case !refused && err != nil:
			t.Errorf("%s: Java loads it, Go: %v", name, err)
		case refused && !errors.As(err, &se):
			t.Errorf("%s: Go loads it (%v), want the refusal of %s", name, err, want)
		case refused && se.Var != want:
			t.Errorf("%s: Go refuses %s (%v), want %s", name, se.Var, err, want)
		}
	}
	for name := range cassandraRefusals {
		if !seen[name] {
			t.Errorf("%s: no capture that Java loads", name)
		}
	}
}

// TestCassandra_decoded reads every honored key from cassandra-full's capture.
func TestCassandra_decoded(t *testing.T) {
	cfg, warnings, err := fromFile(t, "testdata/yaml/cassandra-full.yml")
	if err != nil {
		t.Fatal(err)
	}
	idempotent := true
	want := &Cassandra{
		Type:                      "basic",
		SessionKeyspaceName:       "reaper_db",
		ContactPoints:             []ContactPoint{{Host: "h1", Port: 9042}, {Host: "h2", Port: 9043}},
		LocalDataCenter:           "dc1",
		Schema:                    SchemaOptions{AgreementTimeout: 20 * time.Second, AgreementInterval: 2 * time.Second, AgreementWarnOnFailure: false},
		RequestTimeout:            10 * time.Second,
		RequestDefaultIdempotence: &idempotent,
		Auth:                      &PlainTextAuth{Username: "u", Password: "p"},
		SSL:                       true,
	}
	if !reflect.DeepEqual(cfg.Cassandra, want) {
		t.Errorf("Cassandra =\n %+v\nwant\n %+v", *cfg.Cassandra, *want)
	}
	var got []string
	for _, w := range warnings {
		got = append(got, w.Var)
	}
	if want := []string{"cassandra.sessionName", "cassandra.retryPolicy"}; !reflect.DeepEqual(got, want) {
		t.Errorf("warnings at %v, want %v", got, want)
	}
}

// Java's defaults: absent values and explicit nulls.
func TestCassandra_defaults(t *testing.T) {
	for _, name := range []string{"cassandra-type-only", "cassandra-schema-nulls", "cassandra-request-nulls", "cassandra-auth-nulls"} {
		cfg, _, err := fromFile(t, "testdata/yaml/"+name+".yml")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		c := cfg.Cassandra
		if c.Schema != (SchemaOptions{AgreementTimeout: 10 * time.Second, AgreementInterval: 200 * time.Millisecond, AgreementWarnOnFailure: true}) {
			t.Errorf("%s: Schema = %+v, want the driver's defaults", name, c.Schema)
		}
		if c.RequestTimeout != 0 || c.RequestDefaultIdempotence != nil || c.SSL || c.AddressTranslations != nil {
			t.Errorf("%s: %+v, want no request options, TLS or translations", name, *c)
		}
		if (c.Auth != nil) != (name == "cassandra-auth-nulls") || (c.Auth != nil && *c.Auth != PlainTextAuth{}) {
			t.Errorf("%s: Auth = %+v", name, c.Auth)
		}
	}
}

// The five storage-related top-level keys, with Cassandra storage.
func TestCassandra_topLevelKeys(t *testing.T) {
	cases := map[string][5]string{ // activateQueryLogger, enableConcurrentMigrations, enforcedLocal*
		"cassandra-top-val":    {"true", "false", "n1", "c1", "dc1"},
		"cassandra-top-null":   {"false", "false", "", "", ""},
		"cassandra-top-absent": {"false", "true", "", "", ""},
	}
	for name, want := range cases {
		cfg, warnings, err := fromFile(t, "testdata/yaml/"+name+".yml")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := [5]string{btoa(func(c *Config) bool { return c.ActivateQueryLogger })(cfg),
			btoa(func(c *Config) bool { return c.EnableConcurrentMigrations })(cfg),
			cfg.EnforcedLocalNode, cfg.EnforcedLocalClusterName, cfg.EnforcedLocalDatacenter}
		if got != want {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
		for _, w := range warnings {
			if !strings.HasPrefix(w.Var, "cassandra.") {
				t.Errorf("%s: warning %v: the storage keys are not warned about with Cassandra storage", name, w)
			}
		}
	}
}

// storageType is compared as InitializeStorage does: equalsIgnoreCase.
func TestCassandra_storageTypeCase(t *testing.T) {
	for _, name := range []string{"lower", "mixed", "upper"} {
		cfg, _, err := fromFile(t, "testdata/yaml/cassandra-storage-"+name+".yml")
		if err != nil || cfg.Cassandra == nil {
			t.Fatalf("%s: %v, %v", name, cfg, err)
		}
		if err := validateFile(withManagement(cfg)); err != nil {
			t.Errorf("%s: Validate = %v", name, err)
		}
	}
}

func withManagement(c *Config) *Config {
	c.HTTPManagement.Enabled = true
	return c
}

// A SQLite user's file keeps loading whatever its cassandra block holds (CFG-05): warned.
func TestCassandra_sqliteAnyShape(t *testing.T) {
	for _, block := range []string{"cassandra: [1,2]", "cassandra: x", "cassandra: {type: basic, fooBar: 1}", "cassandra: {type: bogus}"} {
		cfg, warnings, err := fromYAMLText(t, baseYAML+block)
		if err != nil {
			t.Fatalf("%s: %v", block, err)
		}
		if cfg.Cassandra != nil {
			t.Errorf("%s: decoded with SQLite storage", block)
		}
		if len(warnings) != 1 || warnings[0].Var != "cassandra" || !strings.Contains(warnings[0].Message, "Cassandra storage is not supported") {
			t.Errorf("%s: warnings %v", block, warnings)
		}
	}
}

// Docker mode leaves the block undecoded until it renders REAPER_CASS_* (CAS-04).
func TestCassandra_dockerModeUndecoded(t *testing.T) {
	root, err := yamldoc.Parse([]byte(strings.Replace(baseYAML, "storageType: memory", "storageType: cassandra", 1) + "cassandra: [1, 2]"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, warnings, err := fromYAML(root, true)
	if err != nil || cfg.Cassandra != nil || len(warnings) != 0 {
		t.Errorf("fromYAML(skip) = %v, %v, %v", cfg.Cassandra, warnings, err)
	}
}

// The password of authProvider never reaches a warning, an error or a Redacted Config, in any
// error shape of the block (Review Focus).
func TestCassandra_passwordNeverPrinted(t *testing.T) {
	const sentinel = "s3cr3t-sentinel"
	head := strings.Replace(baseYAML, "storageType: memory", "storageType: cassandra", 1) + mgmtOn +
		"cassandra:\n  type: basic\n  sessionKeyspaceName: reaper_db\n  contactPoints: [{host: h, port: 9042}]\n" +
		"  loadBalancingPolicy: {type: default, localDataCenter: dc1}\n"
	for _, auth := range []string{
		"{type: plain-text, username: u, password: " + sentinel + "}",
		"{type: bogus, username: u, password: " + sentinel + "}",
		"{username: u, password: " + sentinel + "}",
		"{type: plain-text, password: " + sentinel + "}",
		"{type: plain-text, username: u, password: " + sentinel + ", fooBar: 1}",
		"{type: plain-text, username: [u], password: " + sentinel + "}",
		"{type: plain-text, username: u, password: [" + sentinel + "]}",
		"{type: plain-text, username: u, password: {x: " + sentinel + "}}",
		sentinel,
	} {
		for _, tail := range []string{"", "  protocolVersion: {type: default, version: V4}\n", "  ssl: {type: default, trustStorePassword: " + sentinel + "}\n"} {
			src := head + "  authProvider: " + auth + "\n" + tail
			cfg, warnings, err := fromYAMLText(t, src)
			texts := []string{}
			if err != nil {
				texts = append(texts, err.Error())
			}
			for _, w := range warnings {
				texts = append(texts, w.Var, w.Message)
			}
			if cfg != nil {
				r := cfg.Redacted()
				texts = append(texts, strings.ReplaceAll(dumpConfig(&r), "\n", " "))
				if v := cfg.LogValue().String(); v != "" {
					texts = append(texts, v)
				}
			}
			// File mode, with the password from the environment (CFG-02's substitution).
			path := writeFile(t, strings.ReplaceAll(src, sentinel, "${CASSANDRA_PASSWORD}"))
			fcfg, fwarnings, ferr := FromFile(path, envOf(map[string]string{"CASSANDRA_PASSWORD": sentinel}))
			if ferr != nil {
				texts = append(texts, ferr.Error())
			}
			for _, w := range fwarnings {
				texts = append(texts, w.Var, w.Message)
			}
			if fcfg != nil {
				r := fcfg.Redacted()
				texts = append(texts, strings.ReplaceAll(dumpConfig(&r), "\n", " "))
			}
			for _, text := range texts {
				if strings.Contains(text, sentinel) {
					t.Errorf("authProvider %s %s: printed %q", auth, tail, text)
				}
			}
		}
	}
}

// Validation with Cassandra storage: EACH and SIDECAR pass, the SQLite checks are skipped.
func TestValidate_cassandraAccepted(t *testing.T) {
	cfg, _, err := fromFile(t, "testdata/yaml/cassandra-full.yml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.HTTPManagement.Enabled = true
	for _, dc := range []DatacenterAvailability{DatacenterAvailabilityAll, DatacenterAvailabilityLocal, DatacenterAvailabilityEach, DatacenterAvailabilitySidecar} {
		cfg.DatacenterAvailability = dc
		if err := validateFile(cfg); err != nil {
			t.Errorf("%s: %v", dc, err)
		}
		if err := Validate(cfg); err != nil {
			t.Errorf("Docker mode, %s: %v", dc, err)
		}
	}
	// Docker mode: REAPER_STORAGE_TYPE=cassandra passes too.
	c, _ := mustLoad(t, validEnv(t, map[string]string{"REAPER_STORAGE_TYPE": "cassandra", "REAPER_DATACENTER_AVAILABILITY": "SIDECAR"}))
	if err := Validate(c); err != nil {
		t.Errorf("Docker mode: %v", err)
	}
	if c.Cassandra != nil {
		t.Errorf("Docker mode decoded the block: %+v", *c.Cassandra)
	}
}

// EACH and SIDECAR with SQLite storage: Java's messages (testdata/yaml/cassandra-dc-*-memory.log).
func TestValidate_eachSidecarNeedCassandra(t *testing.T) {
	javaLog, err := os.ReadFile("testdata/yaml/cassandra-dc-each-memory.log")
	if err != nil {
		t.Fatal(err)
	}
	for _, dc := range []string{"EACH", "SIDECAR"} {
		want := "Cassandra backend storage is the only one allowing " + dc + " datacenter availability modes."
		if dc == "EACH" && !strings.Contains(string(javaLog), "java.lang.IllegalStateException: "+want+"\n") {
			t.Fatalf("the capture lacks %q", want)
		}
		c, _ := mustLoad(t, validEnv(t, map[string]string{"REAPER_DATACENTER_AVAILABILITY": dc}))
		if got := Validate(c); got == nil || got.Error() != "REAPER_DATACENTER_AVAILABILITY: "+want {
			t.Errorf("Docker mode %s: %v", dc, got)
		}
		path := writeFile(t, validFile(t, "datacenterAvailability: ALL", "datacenterAvailability: "+dc))
		_, _, ferr := FromFile(path, emptyEnv)
		var se *StartupError
		if !errors.As(ferr, &se) || se.Var != "datacenterAvailability" || se.Message != want {
			t.Errorf("file mode %s: %v", dc, ferr)
		}
	}
}

// The SQLite checks (a storage directory, no EclipseStore data) do not apply to Cassandra.
func TestValidate_sqliteChecksSkippedOnCassandra(t *testing.T) {
	cfg, _, err := fromFile(t, "testdata/yaml/cassandra-full.yml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.HTTPManagement.Enabled = true
	eclipse := t.TempDir()
	mustMkdir(t, filepath.Join(eclipse, "channel_0"))
	for _, dir := range []string{"", eclipse} {
		cfg.PersistenceStoragePath = dir
		if err := validateFile(cfg); err != nil {
			t.Errorf("persistenceStoragePath %q: %v", dir, err)
		}
	}
	cfg.HTTPManagement.Enabled = false
	var se *StartupError
	if err := validateFile(cfg); !errors.As(err, &se) || se.Var != "httpManagement.enabled" {
		t.Errorf("JMX with Cassandra storage: %v, want the JMX refusal", err)
	}
}

// cassandraFactoryKeys are BasicCassandraFactory's properties (dropwizard-cassandra 4.0.0), as
// configuration.md names them; the sub-keys Go reads are in their rows.
var cassandraFactoryKeys = []string{
	"type", "sessionName", "sessionKeyspaceName", "contactPoints", "loadBalancingPolicy", "retryPolicy", "schemaOptions",
	"requestOptionsFactory", "authProvider", "ssl", "addressTranslator", "metricsEnabled", "sessionMetrics", "nodeMetrics",
	"validationQuery", "healthCheckTimeout", "shutdownGracePeriod", "compression", "protocolVersion", "cassandraOptions",
	"speculativeExecutionPolicy", "poolingOptions", "timestampGenerator", "reconnectionPolicyFactory",
}

// Every property of the block has a row under "The `cassandra` block", and the decoder binds
// exactly these properties: no key of the block is silently dropped (the ticket's criterion).
func TestConfigurationDoc_cassandraKeys(t *testing.T) {
	rows := docSections(t)["The `cassandra` block"]
	for _, k := range cassandraFactoryKeys {
		key := "cassandra." + k
		if !slices.ContainsFunc(rows, func(r docRow) bool {
			return slices.ContainsFunc(r.keys, func(rk string) bool { return rk == key || strings.HasPrefix(rk, key+".") })
		}) {
			t.Errorf("configuration.md: no row for `%s`", key)
		}
	}
	for _, r := range rows {
		if !slices.ContainsFunc(treatments, func(w string) bool { return strings.Contains(r.treatment, w) }) {
			t.Errorf("configuration.md: %v's treatment %q names none of %v", r.keys, r.treatment, treatments)
		}
	}
	// The decoder's fields literal in decodeCassandra holds the same keys.
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "cassandra_keys.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var bound []string
	ast.Inspect(file, func(n ast.Node) bool {
		fn, ok := n.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "decodeCassandra" {
			return true
		}
		ast.Inspect(fn, func(n ast.Node) bool {
			if lit, ok := n.(*ast.CompositeLit); ok {
				if id, ok := lit.Type.(*ast.Ident); ok && id.Name == "fields" {
					for _, e := range lit.Elts {
						k, _ := strconv.Unquote(e.(*ast.KeyValueExpr).Key.(*ast.BasicLit).Value)
						bound = append(bound, k)
					}
				}
			}
			return true
		})
		return false
	})
	slices.Sort(bound)
	want := slices.Clone(cassandraFactoryKeys)
	slices.Sort(want)
	if !slices.Equal(bound, want) {
		t.Errorf("decodeCassandra binds %v, want %v", bound, want)
	}
}

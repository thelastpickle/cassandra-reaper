package config

import (
	"errors"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// imagePattern is the image's REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT, unquoted.
const imagePattern = "%-6level [%d] [%t] %logger{5} - %msg %n"

func mustFromImage(t *testing.T, env map[string]string) (*Config, []Warning) {
	t.Helper()
	c, w, err := FromImage(envOf(env))
	if err != nil {
		t.Fatalf("FromImage(%v): %v", env, err)
	}
	return c, w
}

// Rule 1: JMX_ADDRESS_TRANSLATOR_* are hidden from the render, so Java's refusal of
// jmxAddressTranslator never happens.
func TestFromImage_jmxAddressTranslatorHidden(t *testing.T) {
	for _, env := range []map[string]string{
		{"JMX_ADDRESS_TRANSLATOR_TYPE": "ec2MultiRegion"},
		{"JMX_ADDRESS_TRANSLATOR_TYPE": "multiIpPerNode", "JMX_ADDRESS_TRANSLATOR_MAPPING": "10.0.0.1:1.2.3.4,10.0.0.2:1.2.3.5"},
	} {
		for _, mgmt := range []string{"true", "false"} {
			env["REAPER_HTTP_MANAGEMENT_ENABLE"] = mgmt
			c, w := mustFromImage(t, env)
			if len(w) != 0 {
				t.Errorf("%v: warnings %v, want none", env, w)
			}
			want, _ := mustFromImage(t, map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": mgmt})
			if !reflect.DeepEqual(c, want) {
				t.Errorf("%v: config differs from the same environment without the translator", env)
			}
		}
	}
}

// Rule 2: a value that breaks the rendered YAML (or its substitution) is named, never shown.
func TestFromImage_invalidRenderNamesVariable(t *testing.T) {
	cases := []struct {
		env   map[string]string
		names string // the error's prefix
		value string // must not appear
	}{
		{map[string]string{"REAPER_SERVER_ADMIN_BIND_HOST": "::"}, "REAPER_SERVER_ADMIN_BIND_HOST", "::"},
		{map[string]string{"REAPER_READ_USER": "ro", "REAPER_READ_USER_PASSWORD": `s3cr\`}, "REAPER_READ_USER, REAPER_READ_USER_PASSWORD", `s3cr\`},
		{map[string]string{"REAPER_READ_USER": "${HOME}", "REAPER_READ_USER_PASSWORD": "pw"}, "REAPER_READ_USER, REAPER_READ_USER_PASSWORD", "${HOME}"},
		{map[string]string{"REAPER_STORAGE_TYPE": "*"}, "REAPER_STORAGE_TYPE", "storageType: *"},
		// Without either, the cassandra block is not written.
		{map[string]string{"REAPER_CASS_CLUSTER_NAME": "my: cluster", "REAPER_STORAGE_TYPE": "cassandra"}, "REAPER_CASS_CLUSTER_NAME, REAPER_STORAGE_TYPE", "my: cluster"},
	}
	for _, c := range cases {
		_, _, err := FromImage(envOf(c.env))
		if err == nil {
			t.Errorf("%v: no error", c.env)
			continue
		}
		want := c.names + ": the value makes the image configuration invalid: "
		if !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%v: err = %q, want it to start with %q", c.env, err, want)
		}
		if strings.Contains(err.Error(), c.value) {
			t.Errorf("%v: err %q holds the value", c.env, err)
		}
	}
}

// Rule 2: an invalid render no single variable explains keeps its error unchanged.
func TestFromImage_invalidRenderUnexplained(t *testing.T) {
	broken := []byte("segmentCountPerNode: [\n")
	_, _, err := fromImage(broken, envOf(nil))
	var pe *yamldoc.PathError
	if !errors.As(err, &pe) || strings.Contains(err.Error(), "invalid: ") || !strings.HasPrefix(err.Error(), "malformed YAML") {
		t.Errorf("err = %v, want the parse error unchanged", err)
	}
	_, _, err = fromImage([]byte("a: ${NOPE}\n"), envOf(map[string]string{"REAPER_SEGMENT_COUNT_PER_NODE": "1"}))
	var se *SubstitutionError
	if !errors.As(err, &se) || se.Name != "NOPE" {
		t.Errorf("err = %v, want the substitution error unchanged", err)
	}
}

// Rule 3: a decode error at a mapped path names the variable and stays a *yamldoc.PathError.
func TestFromImage_decodeErrorNamesVariable(t *testing.T) {
	_, _, err := FromImage(envOf(map[string]string{"REAPER_REPAIR_INTENSITY": "lots"}))
	var pe *yamldoc.PathError
	if err == nil || !strings.HasPrefix(err.Error(), "REAPER_REPAIR_INTENSITY: repairIntensity: ") || !errors.As(err, &pe) {
		t.Errorf("err = %v, want REAPER_REPAIR_INTENSITY: <the PathError>", err)
	}
	// A path no placeholder holds keeps the PathError as it is.
	_, _, err = fromImage([]byte(string(embeddedTemplate)+"nope: 1\n"), envOf(nil))
	if err == nil || !strings.HasPrefix(err.Error(), "nope: ") {
		t.Errorf("unmapped: err = %v", err)
	}
}

// Rule 4: each violation at a mapped path names the variable.
func TestFromImage_violationsNameVariables(t *testing.T) {
	_, _, err := FromImage(envOf(map[string]string{"REAPER_LOGGING_ROOT_LEVEL": ""}))
	var ve *ValidationError
	if !errors.As(err, &ve) || err.Error() != "  * REAPER_LOGGING_ROOT_LEVEL must not be null" {
		t.Errorf("err = %q", err)
	}
	// A @ValidationMethod violation has no path, so nothing names the variable.
	_, _, err = FromImage(envOf(map[string]string{"REAPER_SERVER_TLS_ENABLE": "true"}))
	if err == nil || err.Error() != "  * keyStorePath should not be null" {
		t.Errorf("TLS without key store: err = %q", err)
	}
	// Unmapped violations keep their path, and the list stays sorted.
	_, _, err = fromImage([]byte(strings.Replace(string(embeddedTemplate), "    - type: console\n", "    - type: console\n      target: ~\n", 1)),
		envOf(map[string]string{"REAPER_LOGGING_ROOT_LEVEL": ""}))
	if err == nil || err.Error() != "  * REAPER_LOGGING_ROOT_LEVEL must not be null\n  * logging.appenders[0].target must not be null" {
		t.Errorf("unmapped: err = %q", err)
	}
}

// Rule 5: a refusal at a mapped path names the variable.
func TestFromImage_refusalNamesVariable(t *testing.T) {
	_, _, err := FromImage(envOf(map[string]string{"REAPER_LOGGING_LOGGERS": "{x: {appenders: [{type: syslog}]}}"}))
	var se *StartupError
	if !errors.As(err, &se) || se.Var != "REAPER_LOGGING_LOGGERS" {
		t.Errorf("err = %v, want a StartupError on REAPER_LOGGING_LOGGERS", err)
	}
	_, _, err = fromImage([]byte(string(embeddedTemplate)+"health:\n  enabled: true\n"), envOf(nil))
	if !errors.As(err, &se) || se.Var != "health" {
		t.Errorf("unmapped: err = %v, want a StartupError on health", err)
	}
}

// Rule 5, option (b): a console log format Go refuses is warned and replaced by the image's.
func TestFromImage_logFormatFallsBack(t *testing.T) {
	// Quoted, as the image's own default: a plain scalar cannot start with %.
	for _, format := range []string{`"%X{a} %msg%n"`, `"%highlight(%msg)%n"`} {
		c, w := mustFromImage(t, map[string]string{"REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT": format})
		if got := c.Logging.Appenders[0].LogFormat; got != imagePattern {
			t.Errorf("%q: LogFormat = %q, want the image default", format, got)
		}
		if len(w) != 1 || w[0].Var != "REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT" ||
			!strings.HasPrefix(w[0].Message, "REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT is set but ignored by Go Reaper (") ||
			!strings.HasSuffix(w[0].Message, "; the image default pattern is used)") || strings.Contains(w[0].Message, format) {
			t.Errorf("%q: warnings = %v", format, w)
		}
	}
	c, w := mustFromImage(t, map[string]string{"REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT": `"%level %msg%n"`})
	if c.Logging.Appenders[0].LogFormat != "%level %msg%n" || len(w) != 0 {
		t.Errorf("a supported format: %q, %v", c.Logging.Appenders[0].LogFormat, w)
	}
	// A template of its own with a refused logFormat: the variable is not set, so it is refused.
	_, _, err := fromImage([]byte(strings.Replace(string(embeddedTemplate), "${REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT}", `"%X{a}"`, 1)), envOf(nil))
	var se *StartupError
	if !errors.As(err, &se) || se.Var != "REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT" {
		t.Errorf("own template: err = %v", err)
	}
}

// Rule 6: template warnings only for variables the environment sets and IgnoredVarWarnings does
// not already name.
func TestFromImage_templateWarnings(t *testing.T) {
	if _, w := mustFromImage(t, operatorConfigEnvs(t)["operator_local"]); len(w) != 0 {
		t.Errorf("operator_local: warnings %v, want none", w)
	}
	// The image always writes cassandra.retryPolicy, which Java warns about too.
	if _, w := mustFromImage(t, operatorConfigEnvs(t)["operator_cassandra"]); len(w) != 1 || w[0].Var != "cassandra.retryPolicy" {
		t.Errorf("operator_cassandra: warnings %v, want one on cassandra.retryPolicy", w)
	}
	env := map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "true", "REAPER_JMX_PORTS": "{a: 1}"}
	c, w := mustFromImage(t, env)
	if len(w) != 0 {
		t.Errorf("REAPER_JMX_PORTS: FromImage warnings %v, want none", w)
	}
	if iw := IgnoredVarWarnings(environOf(env), c); len(iw) != 1 || iw[0].Var != "REAPER_JMX_PORTS" {
		t.Errorf("REAPER_JMX_PORTS: IgnoredVarWarnings %v, want one", iw)
	}
	// The image's ENV block sets every variable to its default: a variable at its default is not
	// set for this rule, or every container would warn.
	env = dockerfileEnv(t)
	env["REAPER_HTTP_MANAGEMENT_ENABLE"] = "true"
	if _, w := mustFromImage(t, env); len(w) != 0 {
		t.Errorf("Dockerfile ENV: warnings %v, want none", w)
	}
	_, w = mustFromImage(t, map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "true", "REAPER_USE_ADDRESS_TRANSLATOR": "true"})
	want := []Warning{{Var: "REAPER_USE_ADDRESS_TRANSLATOR", Message: "REAPER_USE_ADDRESS_TRANSLATOR is set but ignored by Go Reaper (JMX is not supported)"}}
	if !reflect.DeepEqual(w, want) {
		t.Errorf("REAPER_USE_ADDRESS_TRANSLATOR: warnings %v, want %v", w, want)
	}
	for _, env := range []map[string]string{
		{"REAPER_REPAIR_RUN_THREADS": "7"},
		{"REAPER_METRICS_ENABLED": "true", "REAPER_METRICS_REPORTERS": "[{type: log}]"},
	} {
		if _, w := mustFromImage(t, env); len(w) != 0 {
			t.Errorf("%v: warnings %v, want none (IgnoredVarWarnings names it)", env, w)
		}
	}
	// A key no placeholder holds (a template of one's own) keeps its warning.
	_, w, err := fromImage([]byte(string(embeddedTemplate)+"enforcedLocalNode: n1\n"), envOf(nil))
	if err != nil || len(w) != 1 || w[0].Var != "enforcedLocalNode" {
		t.Errorf("unmapped: %v, %v", w, err)
	}
}

// Option A keeps REAPER_SERVER_TLS_ENABLE's warning for a value other than true (CFG-03).
func TestFromImage_tlsEnableWarning(t *testing.T) {
	base := map[string]string{"REAPER_SERVER_TLS_KEYSTORE_PATH": "/ks"}
	for v, warned := range map[string]bool{"true": false, " TRUE ": false, "false": true, "yes": true} {
		env := map[string]string{"REAPER_SERVER_TLS_ENABLE": v}
		for k, x := range base {
			env[k] = x
		}
		c, w := mustFromImage(t, env)
		if c.Server.ApplicationConnectors[0].Type != "https" {
			t.Errorf("%q: connector %+v, want https", v, c.Server.ApplicationConnectors[0])
		}
		if got := len(w) == 1 && w[0].Var == "REAPER_SERVER_TLS_ENABLE"; got != warned || (!warned && len(w) != 0) {
			t.Errorf("%q: warnings %v, want warned=%v", v, w, warned)
		}
	}
}

// Rule 7: sqlite (any case) keeps the storage directory, as Load did; memory gets it from the
// rendered template, other types none.
func TestFromImage_sqliteStorageDirectory(t *testing.T) {
	const imageDir = "/var/lib/cassandra-reaper/storage"
	cases := []struct {
		storage, dir string
		setDir       bool
		want         string
	}{
		{"sqlite", "", false, imageDir},
		{"SQLite", " /data ", true, "/data"},
		{"sqlite", "", true, ""},
		{"memory", "", false, imageDir},
		{"memory", "/data", true, "/data"},
		{"Memory", "/data", true, ""},
		{"cassandra", "/data", true, ""},
	}
	for _, c := range cases {
		env := cassandraEnv(map[string]string{"REAPER_STORAGE_TYPE": c.storage})
		if c.setDir {
			env["REAPER_MEMORY_STORAGE_DIRECTORY"] = c.dir
		}
		cfg, _ := mustFromImage(t, env)
		if cfg.PersistenceStoragePath != c.want || cfg.StorageType != c.storage {
			t.Errorf("%v: storage %q, path %q; want path %q", env, cfg.StorageType, cfg.PersistenceStoragePath, c.want)
		}
	}
}

// Every variable the scripts test (get("NAME") in image_render.go) is a rule-2 candidate, the
// hidden translator ones aside.
func TestImageVarCandidates_coverScripts(t *testing.T) {
	src, err := os.ReadFile("image_render.go")
	if err != nil {
		t.Fatal(err)
	}
	candidates := imageVarCandidates(embeddedTemplate)
	for _, m := range regexp.MustCompile(`get\("([A-Z_]+)"\)`).FindAllStringSubmatch(string(src), -1) {
		if !strings.HasPrefix(m[1], jmxTranslatorPrefix) && !slices.Contains(candidates, m[1]) {
			t.Errorf("%s is not a candidate", m[1])
		}
	}
	if slices.ContainsFunc(candidates, func(n string) bool { return strings.HasPrefix(n, jmxTranslatorPrefix) }) {
		t.Errorf("candidates hold a hidden variable: %v", candidates)
	}
	if !slices.IsSorted(candidates) || len(slices.Compact(slices.Clone(candidates))) != len(candidates) {
		t.Errorf("candidates not sorted and unique: %v", candidates)
	}
	// A template of one's own adds its placeholders.
	if c := imageVarCandidates([]byte("a: ${MY_VAR:-x}\n")); !slices.Contains(c, "MY_VAR") {
		t.Errorf("MY_VAR missing from %v", c)
	}
}

// A template of one's own (mounted at ImageTemplatePath) names every variable it reads.
func TestImageVarCandidates_ownTemplate(t *testing.T) {
	got := imageVarCandidates([]byte("a: ${ZZ_ONE}\nb: ${ZZ_TWO:-x}\nc: ${JMX_ADDRESS_TRANSLATOR_TYPE}\n"))
	for _, want := range []string{"ZZ_ONE", "ZZ_TWO"} {
		if !slices.Contains(got, want) {
			t.Errorf("candidates lack %s", want)
		}
	}
	if slices.Contains(got, "JMX_ADDRESS_TRANSLATOR_TYPE") {
		t.Error("candidates hold a hidden variable")
	}
}

package config

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

func TestTemplateVarFor(t *testing.T) {
	cases := []struct {
		path, want string
		ok         bool
	}{
		{"server.applicationConnectors.[0].port", "REAPER_SERVER_APP_PORT", true},
		{"server.adminConnectors.[0].bindHost", "REAPER_SERVER_ADMIN_BIND_HOST", true},
		{"server.applicationConnectors.[0].keyStorePath", "REAPER_SERVER_TLS_KEYSTORE_PATH", true},
		{"accessControl.users.[0].username", "REAPER_AUTH_USER", true},
		{"accessControl.users.[1].password", "REAPER_READ_USER_PASSWORD", true},
		{"accessControl.jwt.secret", "JWT_SECRET", true},
		{"logging.appenders.[0].logFormat", "REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT", true},
		{"repairRunThreadCount", "REAPER_REPAIR_RUN_THREADS", true},
		{"scheduleRetryOnError", "REAPER_SCHEDULE_RETRY_ON_ERROR", true},
		{"persistenceStoragePath", "REAPER_MEMORY_STORAGE_DIRECTORY", true},
		{"metrics.reporters", "REAPER_METRICS_REPORTERS", true},
		{"cassandra.authProvider.username", "REAPER_CASS_AUTH_USERNAME", true},
		{"jmxAddressTranslator.type", "JMX_ADDRESS_TRANSLATOR_TYPE", true},
		// The https connector exists only when REAPER_SERVER_TLS_ENABLE is set.
		{"server.applicationConnectors.[0].type", "REAPER_SERVER_TLS_ENABLE", true},
		// A path under a pasted value maps to the variable that holds the value.
		{"logging.loggers.io.cassandrareaper", "REAPER_LOGGING_LOGGERS", true},
		{"autoScheduling.excludedKeyspaces.[1]", "REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES", true},
		{"jmxPorts.host1", "REAPER_JMX_PORTS", true},
		// No placeholder there.
		{"accessControl.sessionTimeout", "", false},
		{"accessControl.users.[0].roles", "", false},
		{"server.adminConnectors.[0].type", "", false},
		{"logging.appenders.[0].type", "", false},
		{"nope", "", false},
		{"", "", false},
		{"segmentCountPerNodeX", "", false},
	}
	for _, c := range cases {
		got, ok := TemplateVarFor(c.path)
		if got != c.want || ok != c.ok {
			t.Errorf("TemplateVarFor(%q) = %q, %v; want %q, %v", c.path, got, ok, c.want, c.ok)
		}
	}
}

// placeholderRE finds the ${NAME} and ${NAME:-default} placeholders of the template and the
// scripts' heredocs; the loop's ${mapping[0]} is not a variable.
var placeholderRE = regexp.MustCompile(`\$\{([A-Z_][A-Z0-9_]*)(:-[^}]*)?\}`)

// imageTexts are the embedded template and every heredoc RenderImageConfig appends.
func imageTexts() map[string]string {
	return map[string]string{
		"template":                    string(embeddedTemplate),
		"authReadUser":                authReadUser,
		"persistenceJMXTranslator":    persistenceJMXTranslator,
		"persistenceJMXTranslations":  persistenceJMXTranslations,
		"persistenceCassTranslations": persistenceCassTranslations,
		"persistenceMapping":          persistenceMapping,
		"persistenceCassandra":        persistenceCassandra,
		"persistenceCassAuth":         persistenceCassAuth,
		"persistenceCassSSL":          persistenceCassSSL,
		"persistenceCassTranslator":   persistenceCassTranslator,
		"persistenceMemory":           persistenceMemory,
		"metricsBlock":                metricsBlock,
		"serverHTTP":                  serverHTTP,
		"serverHTTPS":                 serverHTTPS,
	}
}

// Every variable a placeholder reads, and every SupportedVars name, maps from some path.
func TestTemplateVarFor_coverage(t *testing.T) {
	names := map[string]bool{}
	for _, text := range imageTexts() {
		for _, m := range placeholderRE.FindAllStringSubmatch(text, -1) {
			names[m[1]] = true
		}
	}
	if len(names) < 50 {
		t.Fatalf("only %d placeholder names found", len(names))
	}
	for _, s := range SupportedVars {
		names[s.Name] = true
	}
	// configure-persistence.sh splits it: no placeholder holds it.
	names["REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING"] = true
	mapped := map[string]bool{}
	for _, v := range templateVarPaths() {
		mapped[v] = true
	}
	for n := range names {
		if !mapped[n] {
			t.Errorf("%s maps from no path", n)
		}
	}
	for n := range mapped {
		if !names[n] {
			t.Errorf("%s is mapped but read by no placeholder and not supported", n)
		}
	}
}

// Rendering the image with every variable set to its own token, through the real pipeline, puts
// each token at a path that maps back to the variable: once with Cassandra storage, HTTPS,
// metrics, the read user and the JMX translator, once with memory storage and HTTP.
func TestTemplateVarFor_placeholderPaths(t *testing.T) {
	names := map[string]bool{}
	for _, text := range imageTexts() {
		for _, m := range placeholderRE.FindAllStringSubmatch(text, -1) {
			names[m[1]] = true
		}
	}
	branches := []map[string]string{
		{
			"REAPER_STORAGE_TYPE":                                "cassandra",
			"REAPER_CASS_AUTH_ENABLED":                           "true",
			"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED": "true",
			"REAPER_CASS_ADDRESS_TRANSLATOR_ENABLED":             "true",
			"REAPER_METRICS_ENABLED":                             "true",
			"REAPER_SERVER_TLS_ENABLE":                           "true",
		},
		{"REAPER_STORAGE_TYPE": "memory"},
	}
	seen := map[string]bool{}
	for i, branch := range branches {
		env := map[string]string{}
		token := map[string]string{}
		for n := range names {
			if _, fixed := branch[n]; fixed {
				continue
			}
			tok := fmt.Sprintf("tok%dx%d", i, len(token))
			env[n], token[tok] = tok, n
		}
		for n, v := range branch {
			env[n] = v
			if names[n] { // REAPER_STORAGE_TYPE: its branch value is also its token
				token[v] = n
			}
		}
		rendered, err := RenderImageConfig(embeddedTemplate, mapEnv(env))
		if err != nil {
			t.Fatal(err)
		}
		root, err := loadRendered(rendered, env)
		if err != nil {
			t.Fatalf("branch %d: %v", i, err)
		}
		walkScalars(root, func(n *yamldoc.Node) {
			name, isToken := token[n.Value]
			if !isToken {
				return
			}
			seen[name] = true
			if got, ok := TemplateVarFor(n.Path); got != name || !ok {
				t.Errorf("branch %d: TemplateVarFor(%q) = %q, %v; want %s", i, n.Path, got, ok, name)
			}
		})
	}
	var missing []string
	for n := range names {
		if !seen[n] {
			missing = append(missing, n)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("tokens never rendered: %s", strings.Join(missing, ", "))
	}
}

func walkScalars(n *yamldoc.Node, f func(*yamldoc.Node)) {
	if n == nil {
		return
	}
	if n.Kind == yamldoc.KindScalar {
		f(n)
	}
	for _, e := range n.Entries() {
		walkScalars(e.Node, f)
	}
	for _, it := range n.Items() {
		walkScalars(it, f)
	}
}

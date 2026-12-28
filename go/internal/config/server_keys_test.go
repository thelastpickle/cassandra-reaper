package config

import (
	"errors"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// The server-* captures' probes: what Go keeps of the server block, and what it drops.
func init() {
	probes["server@class"] = probe{get: func(*Config) string { return "DefaultServerFactory" }}
	probes["server.shutdownGracePeriod"] = probe{get: func(c *Config) string { return dwDuration(c.Server.ShutdownGracePeriod) }}
	for _, list := range []string{"applicationConnectors", "adminConnectors"} {
		for i := range 2 {
			addConnectorProbes(list, i)
		}
	}
	dropped = regexp.MustCompile(dropped.String() + `|^server\.(maxThreads|minThreads|idleThreadTimeout|adminMaxThreads|adminMinThreads|` +
		`applicationContextPath|adminContextPath|jerseyRootPath|user|uid|registerDefaultExceptionMappers|` +
		`detailedJsonProcessingExceptionMapper|responseMeteredLevel|metricPrefix|allowedMethods|gzipFilterFactory\..*|getRequestLogFactory\(\).*)$` +
		`|^server\.applicationConnectors\[\d\]\.(acceptQueueSize|idleTimeout|httpCompliance|keyManagerPassword|validatePeers|maxCertPathLength|ocspResponderUrl|crlPath)$`)
	// Java fails in its own validation method (HV000090, a NullPointerException on the null
	// type); Go reports the type as empty. Both refuse the file.
	yamlDeviations["server-https-storetype-null"] = "ERROR"
	// bindHost "" is stored as 127.0.0.1, the address Jetty binds for it (Java's getter keeps "").
	yamlDeviations["server-bindhost-empty"] = "OK"
}

// addConnectorProbes probes connector i of list as the captures name it.
func addConnectorProbes(list string, i int) {
	at := func(c *Config) *Connector {
		cs := c.Server.ApplicationConnectors
		if list == "adminConnectors" {
			cs = c.Server.AdminConnectors
		}
		if i >= len(cs) {
			return nil
		}
		return &cs[i]
	}
	https := func(f func(*HTTPSConnector) string) probe {
		return probe{get: func(c *Config) string {
			if cn := at(c); cn != nil && cn.HTTPS != nil {
				return f(cn.HTTPS)
			}
			return "null"
		}, nullAs: ""}
	}
	boolean := func(f func(*HTTPSConnector) bool) probe {
		p := https(func(h *HTTPSConnector) string { return strconv.FormatBool(f(h)) })
		p.nullAs = "false"
		return p
	}
	strList := func(f func(*HTTPSConnector) []string) probe {
		return https(func(h *HTTPSConnector) string { return javaList(f(h)) })
	}
	p := "server." + list + "[" + strconv.Itoa(i) + "]"
	probes[p+"@class"] = probe{get: func(c *Config) string {
		switch cn := at(c); {
		case cn == nil:
			return "null"
		case cn.Type == "https":
			return "HttpsConnectorFactory"
		default:
			return "HttpConnectorFactory"
		}
	}}
	probes[p+".port"] = probe{get: func(c *Config) string {
		if cn := at(c); cn != nil {
			return strconv.Itoa(cn.Port)
		}
		return "null"
	}}
	probes[p+".bindHost"] = probe{get: func(c *Config) string {
		if cn := at(c); cn != nil {
			return cn.BindHost
		}
		return "null"
	}, nullAs: ""}
	for key, get := range map[string]func(*HTTPSConnector) string{
		"keyStorePath": func(h *HTTPSConnector) string { return h.KeyStorePath }, "keyStorePassword": func(h *HTTPSConnector) string { return h.KeyStorePassword },
		"trustStorePath": func(h *HTTPSConnector) string { return h.TrustStorePath }, "trustStorePassword": func(h *HTTPSConnector) string { return h.TrustStorePassword },
		"certAlias": func(h *HTTPSConnector) string { return h.CertAlias },
	} {
		probes[p+"."+key] = https(get)
	}
	probes[p+".keyStoreType"] = probe{get: storeType(at, func(h *HTTPSConnector) string { return h.KeyStoreType })}
	probes[p+".trustStoreType"] = probe{get: storeType(at, func(h *HTTPSConnector) string { return h.TrustStoreType })}
	probes[p+".needClientAuth"] = boolean(func(h *HTTPSConnector) bool { return h.NeedClientAuth })
	probes[p+".wantClientAuth"] = boolean(func(h *HTTPSConnector) bool { return h.WantClientAuth })
	probes[p+".disableSniHostCheck"] = boolean(func(h *HTTPSConnector) bool { return h.DisableSNIHostCheck })
	probes[p+".supportedProtocols"] = strList(func(h *HTTPSConnector) []string { return h.SupportedProtocols })
	probes[p+".supportedCipherSuites"] = strList(func(h *HTTPSConnector) []string { return h.SupportedCipherSuites })
	probes[p+".excludedProtocols"] = strList(func(h *HTTPSConnector) []string { return h.ExcludedProtocols })
	probes[p+".excludedCipherSuites"] = strList(func(h *HTTPSConnector) []string { return h.ExcludedCipherSuites })
}

// storeType is the probe of a store type. Go upper-cases it; replayYAML compares store types
// without case.
func storeType(at func(*Config) *Connector, f func(*HTTPSConnector) string) func(*Config) string {
	return func(c *Config) string {
		if cn := at(c); cn != nil && cn.HTTPS != nil {
			return f(cn.HTTPS)
		}
		return "null"
	}
}

// javaList renders a List<String> as Java's toString does; nil is null.
func javaList(l []string) string {
	if l == nil {
		return "null"
	}
	return "[" + strings.Join(l, ", ") + "]"
}

// dwDuration renders d as io.dropwizard.util.Duration.toString does for the unit the captures
// use: the largest unit that divides d.
func dwDuration(d time.Duration) string {
	units := []struct {
		d    time.Duration
		name string
	}{{24 * time.Hour, "day"}, {time.Hour, "hour"}, {time.Minute, "minute"}, {time.Second, "second"}, {time.Millisecond, "millisecond"}}
	for _, u := range units {
		if d != 0 && d%u.d == 0 {
			n := int64(d / u.d)
			if n == 1 {
				return "1 " + u.name
			}
			return strconv.FormatInt(n, 10) + " " + u.name + "s"
		}
	}
	return strconv.FormatInt(int64(d/time.Second), 10) + " seconds"
}

// serverBase is the capture cases' base: Reaper's required keys.
const serverBase = "storageType: memory\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\nrepairIntensity: 0.9\n" +
	"repairParallelism: DATACENTER_AWARE\nrepairRunThreadCount: 15\n"

// fromServer decodes the base file with the given server block content (indented by two).
func fromServer(t *testing.T, block string) (*Config, []Warning, error) {
	t.Helper()
	src := serverBase
	if block != "" {
		src += "server:\n" + block + "\n"
	}
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return FromYAML(root)
}

func mustServer(t *testing.T, block string) (*Config, []Warning) {
	t.Helper()
	cfg, warnings, err := fromServer(t, block)
	if err != nil {
		t.Fatalf("FromYAML: %v", err)
	}
	return cfg, warnings
}

// refusedAt asserts err is a refusal at path whose message holds every one of want.
func refusedAt(t *testing.T, err error, path string, want ...string) {
	t.Helper()
	var se *StartupError
	if !errors.As(err, &se) {
		t.Fatalf("want a refusal at %s, got %v", path, err)
	}
	if se.Var != path {
		t.Errorf("refused at %q, want %q (%v)", se.Var, path, err)
	}
	for _, w := range want {
		if !strings.Contains(se.Message, w) {
			t.Errorf("refusal %q does not say %q", se.Message, w)
		}
	}
}

func TestDecodeServer_captures(t *testing.T) {
	files, err := filepath.Glob("testdata/yaml/server-*.yml")
	if err != nil || len(files) < 150 {
		t.Fatalf("captures: %d files, %v", len(files), err)
	}
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		t.Run(name, func(t *testing.T) { replayYAML(t, name, file) })
	}
}

func TestDecodeServer_defaults(t *testing.T) {
	want := []Connector{{Type: "http", Port: 8080}}
	wantAdmin := []Connector{{Type: "http", Port: 8081}}
	for _, block := range []string{"", "  type: default", "  {}"} {
		var cfg *Config
		if block == "  {}" {
			root, _ := yamldoc.Parse([]byte(serverBase + "server: {}\n"))
			c, _, err := FromYAML(root)
			if err != nil {
				t.Fatal(err)
			}
			cfg = c
		} else {
			cfg, _ = mustServer(t, block)
		}
		s := cfg.Server
		if !equalConnectors(s.ApplicationConnectors, want) || !equalConnectors(s.AdminConnectors, wantAdmin) {
			t.Errorf("%q: connectors %+v, admin %+v", block, s.ApplicationConnectors, s.AdminConnectors)
		}
		if s.ShutdownGracePeriod != 30*time.Second {
			t.Errorf("%q: grace period %v, want 30s", block, s.ShutdownGracePeriod)
		}
	}
}

func equalConnectors(a, b []Connector) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Port != b[i].Port || a[i].BindHost != b[i].BindHost || (a[i].HTTPS == nil) != (b[i].HTTPS == nil) {
			return false
		}
	}
	return true
}

func TestDecodeServer_twoOfEach(t *testing.T) {
	cfg, warnings := mustServer(t, `  applicationConnectors:
    - {type: http, port: 8080}
    - {type: https, port: 8443, bindHost: 127.0.0.1, keyStorePath: /ks, keyStorePassword: p}
  adminConnectors:
    - {type: http, port: 8081, bindHost: '::1'}
    - {type: http, port: 0}
  shutdownGracePeriod: 5s`)
	if len(warnings) != 0 {
		t.Errorf("warnings: %v", warnings)
	}
	s := cfg.Server
	if !equalConnectors(s.ApplicationConnectors, []Connector{{Type: "http", Port: 8080}, {Type: "https", Port: 8443, BindHost: "127.0.0.1", HTTPS: &HTTPSConnector{}}}) {
		t.Errorf("application connectors %+v", s.ApplicationConnectors)
	}
	if !equalConnectors(s.AdminConnectors, []Connector{{Type: "http", Port: 8081, BindHost: "::1"}, {Type: "http", Port: 0}}) {
		t.Errorf("admin connectors %+v", s.AdminConnectors)
	}
	if s.ShutdownGracePeriod != 5*time.Second {
		t.Errorf("grace %v", s.ShutdownGracePeriod)
	}
}

func TestDecodeServer_emptyAndAnyPort(t *testing.T) {
	cfg, _ := mustServer(t, "  applicationConnectors: []\n  adminConnectors: [{type: http}]")
	if cfg.Server.ApplicationConnectors == nil || len(cfg.Server.ApplicationConnectors) != 0 {
		t.Errorf("an empty list stays empty: %+v", cfg.Server.ApplicationConnectors)
	}
	// An admin connector without a port takes HttpConnectorFactory's initializer, 8080.
	if got := cfg.Server.AdminConnectors; len(got) != 1 || got[0].Port != 8080 {
		t.Errorf("admin %+v", got)
	}
	cfg, _ = mustServer(t, "  applicationConnectors: [{type: http, port: 0}, {type: http, port: ~}]")
	for _, c := range cfg.Server.ApplicationConnectors {
		if c.Port != 0 {
			t.Errorf("port %d, want 0 (any free port)", c.Port)
		}
	}
}

func TestDecodeServer_refused(t *testing.T) {
	for block, path := range map[string]string{
		"  type: simple": "server.type",
		"  type: simple\n  connector: {type: http}": "server.type",
		"  rootPath: /api/*":                        "server.rootPath",
		"  applicationContextPath: /reaper":         "server.applicationContextPath",
		"  adminContextPath: /admin":                "server.adminContextPath",
	} {
		_, _, err := fromServer(t, block)
		refusedAt(t, err, path, "URL paths")
	}
	// The defaults change nothing and are accepted.
	for _, block := range []string{"  applicationContextPath: /", "  adminContextPath: /", "  rootPath: /*", "  rootPath: ~"} {
		mustServer(t, block)
	}
}

func TestDecodeServer_nullItems(t *testing.T) {
	_, _, err := fromServer(t, "  applicationConnectors: [~]")
	refusedAt(t, err, "server.applicationConnectors.[0]", "null")
	_, _, err = fromServer(t, "  shutdownGracePeriod: ~")
	refusedAt(t, err, "server.shutdownGracePeriod", "null")
}

func TestDecodeServer_jettyTuning(t *testing.T) {
	keys := map[string]string{
		"maxThreads": "200", "minThreads": "10", "idleThreadTimeout": "2 minutes", "adminMaxThreads": "8",
		"adminMinThreads": "2", "enableVirtualThreads": "true", "enableAdminVirtualThreads": "true",
		"enableThreadNameFilter": "false", "dumpAfterStart": "true", "dumpBeforeStop": "true",
	}
	for key, value := range keys {
		_, warnings := mustServer(t, "  "+key+": "+value)
		if len(warnings) != 1 || warnings[0].Var != "server."+key || !strings.Contains(warnings[0].Message, "Go has no Jetty thread pools") {
			t.Errorf("%s: warnings %v", key, warnings)
		}
	}
	connectorKeys := map[string]string{
		"headerCacheSize": "1KiB", "outputBufferSize": "64KiB", "inputBufferSize": "16KiB", "minBufferPoolSize": "128 bytes",
		"bufferPoolIncrement": "2KiB", "maxBufferPoolSize": "128KiB", "acceptorThreads": "2", "selectorThreads": "4",
		"acceptQueueSize": "128", "idleTimeout": "1 minute", "reuseAddress": "false",
	}
	for key, value := range connectorKeys {
		_, warnings := mustServer(t, "  applicationConnectors: [{type: http, "+key+": "+value+"}]")
		if len(warnings) != 1 || warnings[0].Var != "server.applicationConnectors.[0]."+key {
			t.Errorf("%s: warnings %v", key, warnings)
		}
	}
	// An invalid value still fails as Java does.
	for _, key := range []string{"nofileSoftLimit", "nofileHardLimit"} {
		_, warnings := mustServer(t, "  "+key+": 1000")
		if len(warnings) != 1 || !strings.Contains(warnings[0].Message, "open file limits") {
			t.Errorf("%s: warnings %v", key, warnings)
		}
	}
	_, _, err := fromServer(t, "  maxThreads: 3\n  minThreads: 1")
	var ve *ValidationError
	if !errors.As(err, &ve) || ve.Error() != "  * server.maxThreads must be greater than or equal to 4" {
		t.Errorf("maxThreads: 3: %v", err)
	}
	_, _, err = fromServer(t, "  maxThreads: 8\n  minThreads: 9")
	if !errors.As(err, &ve) || ve.Error() != "  * must have a smaller minThreads than maxThreads" {
		t.Errorf("min > max: %v", err)
	}
}

func TestDecodeServer_requestLog(t *testing.T) {
	console := logging.Appender{Type: "console", Threshold: logging.LevelAll, TimeZone: time.UTC, Target: "stdout"}
	access := func(as ...logging.Appender) logging.RequestLogConfig {
		return logging.RequestLogConfig{Type: logging.RequestLogAccess, Appenders: as}
	}
	paris, _ := time.LoadLocation("Europe/Paris")
	inParis := console
	inParis.TimeZone = paris
	toStderr := console
	toStderr.Target = "stderr"
	filtered := console
	filtered.DenyURIs = []string{"/ping", "/a", "/b"}
	file := console
	file.Type, file.Target = "file", ""
	file.File = &logging.FileAppender{CurrentLogFilename: "/tmp/access.log", ArchivedFileCount: 5}
	for _, c := range []struct {
		block string
		want  logging.RequestLogConfig
	}{
		// Absent, null or empty: Java's default, one console appender.
		{"  type: default", access(console)},
		{"  requestLog: ~", access(console)},
		{"  requestLog: {}", access(console)},
		{"  requestLog: {type: bogus}", access(console)},
		{"  requestLog: {appenders: []}", logging.RequestLogConfig{}},
		{"  requestLog: {type: classic, appenders: []}", logging.RequestLogConfig{}},
		{"  requestLog: {type: external, enabled: false}", logging.RequestLogConfig{}},
		{"  requestLog: {type: external}", logging.RequestLogConfig{Type: logging.RequestLogExternal}},
		{"  requestLog: {appenders: [{type: console, timeZone: Europe/Paris}, {type: console, target: stderr}]}", access(inParis, toStderr)},
		{"  requestLog: {appenders: [{type: console, logFormat: ''}]}", access(console)},
		{"  requestLog: {appenders: [{type: file, currentLogFilename: /tmp/access.log, archive: false}]}", access(file)},
		{"  requestLog: {appenders: [{type: console, filterFactories: [{type: uri, uris: [/ping, /a]}, {type: uri, uris: [/b]}, {type: uri}]}]}",
			access(filtered)},
		{"  requestLog: {type: classic}", logging.RequestLogConfig{Type: logging.RequestLogClassic, TimeZone: time.UTC,
			Appenders: []logging.Appender{console}}},
		{"  requestLog: {type: classic, timeZone: Europe/Paris, appenders: [{type: console, timeZone: PST}]}",
			logging.RequestLogConfig{Type: logging.RequestLogClassic, TimeZone: paris, Appenders: []logging.Appender{
				{Type: "console", Threshold: logging.LevelAll, TimeZone: javaTimeZone("PST"), Target: "stdout"}}}},
	} {
		cfg, warnings := mustServer(t, c.block)
		if len(warnings) != 0 {
			t.Errorf("%q: warnings %v", c.block, warnings)
		}
		if !reflect.DeepEqual(cfg.Server.RequestLog, c.want) {
			t.Errorf("%q:\n got %+v\nwant %+v", c.block, cfg.Server.RequestLog, c.want)
		}
	}
	// The classic factory's timeZone is Jackson's TimeZone: "system" is GMT, as is an unknown ID.
	for _, zone := range []string{"system", "Bogus/Zone"} {
		cfg, _ := mustServer(t, "  requestLog: {type: classic, timeZone: "+zone+"}")
		if tz := cfg.Server.RequestLog.TimeZone; tz.String() != "GMT" {
			t.Errorf("%s: %v", zone, tz)
		}
	}
	// A server block without the key still logs to the console (yamlDefaults).
	if cfg, _ := mustServer(t, ""); !reflect.DeepEqual(cfg.Server.RequestLog, access(console)) {
		t.Errorf("no server block: %+v", cfg.Server.RequestLog)
	}

	for _, c := range []struct{ block, at, msg string }{
		{"  requestLog: {appenders: [{type: console, logFormat: '%h %l'}]}", "server.requestLog.appenders.[0].logFormat",
			"Go Reaper writes the request log in Dropwizard's format only"},
		{"  requestLog: {appenders: [{type: console, timeZone: PST}]}", "server.requestLog.appenders.[0].timeZone",
			"short zone ID PST: Java Reaper fails to start"},
		{"  requestLog: {appenders: [~]}", "server.requestLog.appenders.[0]", "NullPointerException"},
		{"  requestLog: {appenders: [{type: tcp}]}", "server.requestLog.appenders.[0]", "a TCP socket appender"},
		{"  requestLog: {appenders: [{type: console, filterFactories: [{type: uri, uris: ~}]}]}",
			"server.requestLog.appenders.[0].filterFactories.[0].uris", "Java writes no line through this appender"},
		{"  requestLog: {type: classic, appenders: [{type: console, filterFactories: [{type: uri, uris: [/a]}]}]}",
			"server.requestLog.appenders.[0].filterFactories", "classic request log"},
	} {
		_, _, err := fromServer(t, c.block)
		refusedAt(t, err, c.at, c.msg)
	}
	for _, c := range []struct{ block, at, msg string }{
		{"  requestLog: {appenders: [{type: console, threshold: ERROR}]}", "server.requestLog.appenders.[0].threshold", "no levels"},
		{"  requestLog: {type: classic, appenders: [{type: console, logFormat: '%h'}]}", "server.requestLog.appenders.[0].logFormat",
			"Jetty's line"},
	} {
		_, warnings := mustServer(t, c.block)
		if len(warnings) != 1 || warnings[0].Var != c.at || !strings.Contains(warnings[0].Message, c.msg) {
			t.Errorf("%q: warnings %v", c.block, warnings)
		}
	}
}

// Load fills the server block as configure-server.sh writes it (CFG-08): one http connector per
// list, and Dropwizard's default grace period, which the template does not set.
func TestDecodeServer_loadImageServer(t *testing.T) {
	cfg, _ := mustLoad(t, map[string]string{})
	want := Server{
		ApplicationConnectors: []Connector{{Type: "http", Port: 8080, BindHost: "0.0.0.0"}},
		AdminConnectors:       []Connector{{Type: "http", Port: 8081, BindHost: "0.0.0.0"}},
		ShutdownGracePeriod:   30 * time.Second,
	}
	if !reflect.DeepEqual(cfg.Server, want) {
		t.Errorf("Load: %+v, want %+v", cfg.Server, want)
	}
}

// TestDecodeServer_bounds: each minimum itself passes, as Bean Validation's inclusive @Min does.
func TestDecodeServer_bounds(t *testing.T) {
	for _, block := range []string{
		"  maxThreads: 4\n  minThreads: 4", "  minThreads: 1", "  adminMaxThreads: 4", "  adminMinThreads: 1",
		"  idleThreadTimeout: 1s", "  nofileSoftLimit: 1", "  nofileHardLimit: 1",
		"  gzip: {deflateCompressionLevel: -1}", "  gzip: {deflateCompressionLevel: 0}", "  gzip: {deflateCompressionLevel: 9}",
		"  applicationConnectors: [{type: http, acceptQueueSize: 0, acceptorThreads: 1, selectorThreads: 1, idleTimeout: 1ms, " +
			"headerCacheSize: 128 bytes, outputBufferSize: 8KiB, inputBufferSize: 1KiB, maxRequestHeaderSize: 1KiB, " +
			"minBufferPoolSize: 1 byte, minRequestDataPerSecond: 0 bytes, port: 65535}]",
		"  applicationConnectors: [{type: http, port: 1}]",
	} {
		if _, _, err := fromServer(t, block); err != nil {
			t.Errorf("%q: %v", block, err)
		}
	}
	for block, want := range map[string]string{
		"  idleThreadTimeout: 999ms":                                          "server.idleThreadTimeout must be greater than or equal to 1 SECONDS",
		"  applicationConnectors: [{type: http, idleTimeout: 0ms}]":           "server.applicationConnectors[0].idleTimeout must be greater than or equal to 1 MILLISECONDS",
		"  applicationConnectors: [{type: http, headerCacheSize: 127 bytes}]": "server.applicationConnectors[0].headerCacheSize must be greater than or equal to 128 BYTES",
		"  applicationConnectors: [{type: http, acceptQueueSize: -1}]":        "server.applicationConnectors[0].acceptQueueSize must be greater than or equal to 0",
	} {
		_, _, err := fromServer(t, block)
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Error() != "  * "+want {
			t.Errorf("%q: %v", block, err)
		}
	}
}

// TestDecodeServer_emptyBindHost: Jetty binds bindHost "" to the loopback address (Java's
// InetAddress.getByName("")), not to every interface as a null bindHost does.
func TestDecodeServer_emptyBindHost(t *testing.T) {
	cfg, _ := mustServer(t, "  applicationConnectors: [{type: http, bindHost: ''}, {type: http, bindHost: ~}]")
	if got := cfg.Server.ApplicationConnectors; got[0].BindHost != "127.0.0.1" || got[1].BindHost != "" {
		t.Errorf("bind hosts %q %q", got[0].BindHost, got[1].BindHost)
	}
}

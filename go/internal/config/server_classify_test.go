package config

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// serverField is one Dropwizard 5.0.2 property of the server block, a value for it, and what
// Go does with that value. A property whose treatment depends on its value has a row per value.
type serverField struct {
	class, key, value, treatment string // treatment: supported, warned, refused
}

// serverFields is every property of DefaultServerFactory (with AbstractServerFactory's),
// HttpConnectorFactory, HttpsConnectorFactory, GzipHandlerFactory and the RequestLogFactory
// types at Dropwizard 5.0.2 (go/docs/configuration.md, "server").
var serverFields = []serverField{
	// DefaultServerFactory and AbstractServerFactory.
	{"server", "type", "default", "supported"},
	{"server", "type", "simple", "refused"},
	{"server", "applicationConnectors", "[{type: http, port: 9090}]", "supported"},
	{"server", "adminConnectors", "[{type: http, port: 9091}]", "supported"},
	{"server", "adminMaxThreads", "8", "warned"},
	{"server", "adminMinThreads", "2", "warned"},
	{"server", "enableAdminVirtualThreads", "true", "warned"},
	{"server", "applicationContextPath", "/", "supported"},
	{"server", "applicationContextPath", "/reaper", "refused"},
	{"server", "adminContextPath", "/", "supported"},
	{"server", "adminContextPath", "/admin", "refused"},
	{"server", "requestLog", "{appenders: []}", "supported"},
	{"server", "requestLog", "{appenders: [{type: console}]}", "supported"},
	{"server", "gzip", "{enabled: false}", "warned"},
	{"server", "responseMeteredLevel", "ALL", "warned"},
	{"server", "metricPrefix", "reaper", "warned"},
	{"server", "maxThreads", "200", "warned"},
	{"server", "minThreads", "4", "warned"},
	{"server", "idleThreadTimeout", "2 minutes", "warned"},
	{"server", "nofileSoftLimit", "1000", "warned"},
	{"server", "nofileHardLimit", "1000", "warned"},
	{"server", "gid", "1000", "refused"},
	{"server", "uid", "1000", "refused"},
	{"server", "user", "reaper", "refused"},
	{"server", "group", "reaper", "refused"},
	{"server", "umask", "'022'", "refused"},
	{"server", "startsAsRoot", "false", "refused"},
	{"server", "registerDefaultExceptionMappers", "false", "warned"},
	{"server", "detailedJsonProcessingExceptionMapper", "true", "warned"},
	{"server", "shutdownGracePeriod", "5s", "supported"},
	{"server", "allowedMethods", "[GET, POST, PUT, DELETE, HEAD, OPTIONS, PATCH]", "supported"},
	{"server", "allowedMethods", "[GET, POST]", "refused"},
	{"server", "rootPath", "/*", "supported"},
	{"server", "rootPath", "/api/*", "refused"},
	{"server", "enableThreadNameFilter", "false", "warned"},
	{"server", "dumpAfterStart", "true", "warned"},
	{"server", "dumpBeforeStop", "true", "warned"},
	{"server", "enableVirtualThreads", "true", "warned"},

	// HttpConnectorFactory (HttpsConnectorFactory inherits them).
	{"http", "type", "http", "supported"},
	{"http", "port", "9090", "supported"},
	{"http", "bindHost", "127.0.0.1", "supported"},
	{"http", "inheritChannel", "false", "supported"},
	{"http", "inheritChannel", "true", "refused"},
	{"http", "headerCacheSize", "1KiB", "warned"},
	{"http", "outputBufferSize", "64KiB", "warned"},
	{"http", "maxRequestHeaderSize", "16KiB", "warned"},
	{"http", "maxResponseHeaderSize", "16KiB", "warned"},
	{"http", "inputBufferSize", "16KiB", "warned"},
	{"http", "idleTimeout", "1 minute", "warned"},
	{"http", "minResponseDataPerSecond", "1 byte", "warned"},
	{"http", "minRequestDataPerSecond", "1 byte", "warned"},
	{"http", "minBufferPoolSize", "128 bytes", "warned"},
	{"http", "bufferPoolIncrement", "2KiB", "warned"},
	{"http", "maxBufferPoolSize", "128KiB", "warned"},
	{"http", "acceptorThreads", "2", "warned"},
	{"http", "selectorThreads", "4", "warned"},
	{"http", "acceptQueueSize", "128", "warned"},
	{"http", "reuseAddress", "false", "warned"},
	{"http", "useServerHeader", "true", "warned"},
	{"http", "useDateHeader", "false", "warned"},
	{"http", "useForwardedHeaders", "true", "warned"},
	{"http", "useProxyProtocol", "false", "supported"},
	{"http", "useProxyProtocol", "true", "refused"},
	{"http", "httpCompliance", "RFC2616", "warned"},
	{"http", "uriCompliance", "LEGACY", "warned"},
	{"http", "requestCookieCompliance", "RFC2965", "warned"},
	{"http", "responseCookieCompliance", "RFC2965", "warned"},

	// HttpsConnectorFactory.
	{"https", "keyStorePath", "/other", "supported"},
	{"https", "keyStorePassword", "other", "supported"},
	{"https", "keyStoreType", "PKCS12", "supported"},
	{"https", "keyStoreType", "JCEKS", "refused"},
	{"https", "keyStoreProvider", "SUN", "warned"},
	{"https", "trustStorePath", "/ts", "supported"},
	{"https", "trustStorePassword", "tp", "supported"},
	{"https", "trustStoreType", "PKCS12", "supported"},
	{"https", "trustStoreProvider", "SUN", "warned"},
	{"https", "keyManagerPassword", "kspass", "supported"},
	{"https", "keyManagerPassword", "other", "refused"},
	{"https", "needClientAuth", "true", "supported"},
	{"https", "wantClientAuth", "true", "supported"},
	{"https", "certAlias", "reaper", "supported"},
	{"https", "crlPath", "/crl", "refused"},
	{"https", "enableCRLDP", "false", "supported"},
	{"https", "enableCRLDP", "true", "refused"},
	{"https", "enableOCSP", "false", "supported"},
	{"https", "enableOCSP", "true", "refused"},
	{"https", "maxCertPathLength", "-1", "supported"},
	{"https", "maxCertPathLength", "3", "refused"},
	{"https", "ocspResponderUrl", "http://ocsp", "refused"},
	{"https", "jceProvider", "BC", "warned"},
	{"https", "validateCerts", "false", "supported"},
	{"https", "validateCerts", "true", "warned"},
	{"https", "validatePeers", "false", "supported"},
	{"https", "validatePeers", "true", "refused"},
	{"https", "supportedProtocols", "[TLSv1.2, TLSv1.3]", "supported"},
	{"https", "supportedProtocols", "[TLSv1.1]", "refused"},
	{"https", "excludedProtocols", "[TLSv1.2]", "supported"},
	{"https", "supportedCipherSuites", "[TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]", "supported"},
	{"https", "supportedCipherSuites", "[TLS_DHE_RSA_WITH_AES_128_GCM_SHA256]", "refused"},
	{"https", "excludedCipherSuites", "['.*_CBC_.*']", "supported"},
	{"https", "allowRenegotiation", "false", "supported"},
	{"https", "allowRenegotiation", "true", "warned"},
	{"https", "endpointIdentificationAlgorithm", "HTTPS", "refused"},
	{"https", "disableSniHostCheck", "true", "supported"},

	// GzipHandlerFactory: the whole block is warned (Go does not compress).
	{"gzip", "enabled", "true", "warned"},
	{"gzip", "minimumEntitySize", "1KiB", "warned"},
	{"gzip", "bufferSize", "16KiB", "warned"},
	{"gzip", "compressedMimeTypes", "[text/plain]", "warned"},
	{"gzip", "excludedMimeTypes", "[image/png]", "warned"},
	{"gzip", "includedMethods", "[GET]", "warned"},
	{"gzip", "excludedPaths", "[/a]", "warned"},
	{"gzip", "includedPaths", "[/b]", "warned"},
	{"gzip", "deflateCompressionLevel", "9", "warned"},
	{"gzip", "syncFlush", "true", "warned"},

	// RequestLogFactory: logback-access (the default), classic, external.
	{"logback-access", "type", "logback-access", "supported"},
	{"logback-access", "appenders", "[]", "supported"},
	{"logback-access", "appenders", "[{type: file, currentLogFilename: /tmp/r.log, archive: false}]", "supported"},
	{"logback-access", "appenders", "[{type: console, filterFactories: [{type: uri, uris: [/ping]}]}]", "supported"},
	{"logback-access", "appenders", "[{type: console, threshold: WARN}]", "warned"},
	{"logback-access", "appenders", "[{type: console, logFormat: '%h'}]", "refused"},
	{"logback-access", "appenders", "[{type: console, timeZone: PST}]", "refused"},
	{"logback-access", "appenders", "[{type: syslog}]", "refused"},
	{"classic", "appenders", "[]", "supported"},
	{"classic", "appenders", "[{type: console, timeZone: PST}]", "supported"},
	{"classic", "appenders", "[{type: console, logFormat: '%h'}]", "warned"},
	{"classic", "appenders", "[{type: console, filterFactories: [{type: uri, uris: [/ping]}]}]", "refused"},
	{"classic", "appenders", "[{type: console, filterFactories: []}]", "supported"},
	{"classic", "timeZone", "UTC", "supported"},
	{"external", "enabled", "false", "supported"},
	{"external", "enabled", "true", "supported"},
}

// yamlOf is the server block holding f, and the path f's key has in it.
func (f serverField) yamlOf() (block, path string) {
	switch f.class {
	case "server":
		return "  " + f.key + ": " + f.value, "server." + f.key
	case "http":
		return "  applicationConnectors: [{type: http, " + f.key + ": " + f.value + "}]", "server.applicationConnectors.[0]." + f.key
	case "https":
		return https(", " + f.key + ": " + f.value), "server.applicationConnectors.[0]." + f.key
	case "gzip":
		return "  gzip: {" + f.key + ": " + f.value + "}", "server.gzip"
	default:
		p := "server.requestLog"
		if f.key == "appenders" {
			p += ".appenders"
		}
		return "  requestLog: {type: " + f.class + ", " + f.key + ": " + f.value + "}", p
	}
}

func TestDecodeServer_everyFieldClassified(t *testing.T) {
	for _, f := range serverFields {
		block, path := f.yamlOf()
		_, warnings, err := fromServer(t, block)
		var pe *yamldoc.PathError
		if errors.As(err, &pe) || errors.As(err, new(*ValidationError)) {
			t.Errorf("%s.%s: %s is not bound: %v", f.class, f.key, f.value, err)
			continue
		}
		got := "supported"
		var se *StartupError
		switch {
		case errors.As(err, &se):
			got = "refused"
			if se.Var != path && !strings.HasPrefix(se.Var, path+".") {
				t.Errorf("%s.%s: refused at %s, want %s", f.class, f.key, se.Var, path)
			}
		case len(warnings) > 0:
			got = "warned"
			if len(warnings) != 1 || (warnings[0].Var != path && !strings.HasPrefix(warnings[0].Var, path+".")) {
				t.Errorf("%s.%s: warnings %v, want one at %s", f.class, f.key, warnings, path)
			}
		}
		if got != f.treatment {
			t.Errorf("%s.%s: %s is %s, want %s (%v %v)", f.class, f.key, f.value, got, f.treatment, err, warnings)
		}
	}
}

// TestDecodeServer_fieldsComplete checks that the decoder knows no key the table leaves out.
func TestDecodeServer_fieldsComplete(t *testing.T) {
	d := &decoder{}
	keysOf := func(fs fields) []string {
		var ks []string
		for k := range fs {
			ks = append(ks, k)
		}
		return ks
	}
	c := Connector{}
	h := &HTTPSConnector{}
	https := fields{}
	httpsFields(d, h, https)
	known := map[string][]string{
		"server": append(keysOf((&abstractServer{}).fields(d)), "type", "applicationConnectors", "adminConnectors",
			"adminMaxThreads", "adminMinThreads", "enableAdminVirtualThreads", "applicationContextPath", "adminContextPath"),
		"http":  keysOf(httpFields(d, &c)),
		"https": keysOf(https),
		"gzip": keysOf(func() fields {
			fs := fields{}
			for k := range gzipShape.fields {
				fs[k] = nil
			}
			return fs
		}()),
	}
	for class, keys := range known {
		for _, k := range keys {
			if !slices.ContainsFunc(serverFields, func(f serverField) bool { return f.class == class && f.key == k }) {
				t.Errorf("%s.%s is decoded but not classified", class, k)
			}
		}
	}
	if n := len(known["https"]); n != 27 { // HttpsConnectorFactory's 27 own properties
		t.Errorf("httpsFields binds %d keys, want 27", n)
	}
}

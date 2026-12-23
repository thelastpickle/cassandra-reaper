package config

import (
	"bytes"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// https is one https application connector with the given extra keys.
func https(extra string) string {
	return "  applicationConnectors:\n    - {type: https, port: 8443, keyStorePath: /ks, keyStorePassword: kspass" + extra + "}"
}

func mustHTTPS(t *testing.T, extra string) (*HTTPSConnector, []Warning) {
	t.Helper()
	cfg, warnings := mustServer(t, https(extra))
	h := cfg.Server.ApplicationConnectors[0].HTTPS
	if h == nil {
		t.Fatal("no HTTPS keys")
	}
	return h, warnings
}

func TestHTTPSConnector_keys(t *testing.T) {
	h, warnings := mustHTTPS(t, ", keyStoreType: pkcs12, trustStorePath: /ts, trustStorePassword: tspass, trustStoreType: jks, "+
		"certAlias: reaper, needClientAuth: true, wantClientAuth: true, disableSniHostCheck: true, "+
		"supportedProtocols: [TLSv1.2, TLSv1.3], supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384, TLS_CHACHA20_POLY1305_SHA256], "+
		"excludedProtocols: [SSLv3], excludedCipherSuites: ['.*_CBC_.*']")
	if len(warnings) != 0 {
		t.Errorf("warnings: %v", warnings)
	}
	want := HTTPSConnector{
		KeyStorePath: "/ks", KeyStorePassword: "kspass", KeyStoreType: "PKCS12",
		TrustStorePath: "/ts", TrustStorePassword: "tspass", TrustStoreType: "JKS",
		CertAlias: "reaper", NeedClientAuth: true, WantClientAuth: true, DisableSNIHostCheck: true,
		SupportedProtocols:    []string{"TLSv1.2", "TLSv1.3"},
		SupportedCipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384", "TLS_CHACHA20_POLY1305_SHA256"},
		ExcludedProtocols:     []string{"SSLv3"}, ExcludedCipherSuites: []string{".*_CBC_.*"},
	}
	if !equalHTTPS(*h, want) {
		t.Errorf("got  %+v\nwant %+v", *h, want)
	}
	if got := h.TLSVersions(); !slices.Equal(got, []uint16{tls.VersionTLS12, tls.VersionTLS13}) {
		t.Errorf("versions %v", got)
	}
	if got := h.CipherSuites(); !slices.Equal(got, []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}) {
		t.Errorf("suites %v", got)
	}
}

func equalHTTPS(a, b HTTPSConnector) bool {
	return a.KeyStorePath == b.KeyStorePath && a.KeyStorePassword == b.KeyStorePassword && a.KeyStoreType == b.KeyStoreType &&
		a.TrustStorePath == b.TrustStorePath && a.TrustStorePassword == b.TrustStorePassword && a.TrustStoreType == b.TrustStoreType &&
		a.CertAlias == b.CertAlias && a.NeedClientAuth == b.NeedClientAuth && a.WantClientAuth == b.WantClientAuth &&
		a.DisableSNIHostCheck == b.DisableSNIHostCheck && slices.Equal(a.SupportedProtocols, b.SupportedProtocols) &&
		slices.Equal(a.SupportedCipherSuites, b.SupportedCipherSuites) && slices.Equal(a.ExcludedProtocols, b.ExcludedProtocols) &&
		slices.Equal(a.ExcludedCipherSuites, b.ExcludedCipherSuites) &&
		(a.SupportedProtocols == nil) == (b.SupportedProtocols == nil) && (a.SupportedCipherSuites == nil) == (b.SupportedCipherSuites == nil) &&
		(a.ExcludedCipherSuites == nil) == (b.ExcludedCipherSuites == nil)
}

func TestHTTPSConnector_defaults(t *testing.T) {
	h, warnings := mustHTTPS(t, "")
	if len(warnings) != 0 {
		t.Errorf("warnings: %v", warnings)
	}
	want := HTTPSConnector{KeyStorePath: "/ks", KeyStorePassword: "kspass", KeyStoreType: "JKS", TrustStoreType: "JKS",
		ExcludedProtocols: []string{"SSL.*", "TLSv1", `TLSv1\.1`}}
	if !equalHTTPS(*h, want) {
		t.Errorf("got  %+v\nwant %+v", *h, want)
	}
	if got := h.TLSVersions(); !slices.Equal(got, []uint16{tls.VersionTLS12, tls.VersionTLS13}) {
		t.Errorf("versions %v", got)
	}
	// Jetty's default exclusions: no *_SHA (CBC with SHA-1), no TLS_RSA_* key exchange.
	for _, id := range h.CipherSuites() {
		name := tls.CipherSuiteName(id)
		if strings.HasSuffix(name, "_SHA") || strings.HasPrefix(name, "TLS_RSA_") || strings.Contains(name, "3DES") {
			t.Errorf("default suites include %s", name)
		}
	}
	if !slices.Contains(h.CipherSuites(), tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384) {
		t.Errorf("default suites lack ECDHE GCM: %v", h.CipherSuites())
	}
	// Explicit nulls: Boolean wrappers stay unset (false), lists stay null, excludedProtocols
	// null drops Dropwizard's default exclusions.
	h, _ = mustHTTPS(t, ", needClientAuth: ~, wantClientAuth: ~, disableSniHostCheck: ~, supportedProtocols: ~, excludedProtocols: ~")
	if h.NeedClientAuth || h.WantClientAuth || h.DisableSNIHostCheck || h.SupportedProtocols != nil || h.ExcludedProtocols != nil {
		t.Errorf("nulls: %+v", *h)
	}
}

func TestHTTPSConnector_validation(t *testing.T) {
	for extra, want := range map[string]string{
		"{type: https}":                                                           "  * keyStorePassword should not be null or empty\n  * keyStorePath should not be null",
		"{type: https, keyStorePath: /k}":                                         "  * keyStorePassword should not be null or empty",
		"{type: https, keyStorePath: /k, keyStorePassword: ''}":                   "  * keyStorePassword should not be null or empty",
		"{type: https, keyStorePassword: p}":                                      "  * keyStorePath should not be null",
		"{type: https, keyStorePath: /k, keyStorePassword: p, keyStoreType: ''}":  "  * server.applicationConnectors[0].keyStoreType must not be empty",
		"{type: https, keyStorePath: /k, keyStorePassword: p, trustStoreType: ~}": "  * server.applicationConnectors[0].trustStoreType must not be empty",
		"{type: https, keyStorePath: /k, keyStorePassword: p, keyStoreType: ~}":   "  * server.applicationConnectors[0].keyStoreType must not be empty",
	} {
		_, _, err := fromServer(t, "  applicationConnectors: ["+extra+"]")
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Error() != want {
			t.Errorf("%s: %v, want\n%s", extra, err, want)
		}
	}
	// Windows stores need no path or password in Java's validation; Go refuses the type.
	_, _, err := fromServer(t, "  applicationConnectors: [{type: https, keyStoreType: Windows-MY}]")
	refusedAt(t, err, "server.applicationConnectors.[0].keyStoreType", `"Windows-MY"`, "JKS and PKCS12")
}

func TestHTTPSConnector_storeTypes(t *testing.T) {
	for _, typ := range []string{"jks", "JKS", "Jks", "pkcs12", "PKCS12", "Pkcs12"} {
		h, _ := mustHTTPS(t, ", keyStoreType: "+typ+", trustStorePath: /t, trustStoreType: "+typ)
		if h.KeyStoreType != strings.ToUpper(typ) || h.TrustStoreType != strings.ToUpper(typ) {
			t.Errorf("%s: %q %q", typ, h.KeyStoreType, h.TrustStoreType)
		}
	}
	for _, typ := range []string{"JCEKS", "BKS", "Windows-ROOT", "PKCS11"} {
		_, _, err := fromServer(t, https(", keyStoreType: "+typ))
		refusedAt(t, err, "server.applicationConnectors.[0].keyStoreType", `"`+typ+`"`)
		_, _, err = fromServer(t, https(", trustStorePath: /t, trustStoreType: "+typ))
		refusedAt(t, err, "server.applicationConnectors.[0].trustStoreType", `"`+typ+`"`)
	}
	// Jetty reads trustStoreType only with a trustStorePath (or a Windows store).
	mustHTTPS(t, ", trustStoreType: JCEKS")
}

func TestTLSNames(t *testing.T) {
	for _, s := range append(tls.CipherSuites(), tls.InsecureCipherSuites()...) {
		if id, ok := tlsCipherSuite(s.Name); !ok || id != s.ID {
			t.Errorf("%s: %v %v", s.Name, id, ok)
		}
	}
	// JSSE's SSL_ aliases name the same suites.
	if id, ok := tlsCipherSuite("SSL_RSA_WITH_3DES_EDE_CBC_SHA"); !ok || id != tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA {
		t.Errorf("SSL_ alias: %v %v", id, ok)
	}
	for _, bad := range []string{"TLS_DHE_RSA_WITH_AES_128_GCM_SHA256", "BOGUS", ""} {
		if _, ok := tlsCipherSuite(bad); ok {
			t.Errorf("%q maps", bad)
		}
	}
	for name, want := range map[string]uint16{"TLSv1.2": tls.VersionTLS12, "TLSv1.3": tls.VersionTLS13} {
		if v, ok := tlsVersion(name); !ok || v != want {
			t.Errorf("%s: %v %v", name, v, ok)
		}
	}
	for _, bad := range []string{"TLSv1", "TLSv1.1", "SSLv3", "SSLv2Hello", "tlsv1.2", "bogus"} {
		if _, ok := tlsVersion(bad); ok {
			t.Errorf("%q maps", bad)
		}
	}
}

func TestHTTPSConnector_refusedNames(t *testing.T) {
	at := "server.applicationConnectors.[0]."
	for extra, path := range map[string]string{
		", supportedProtocols: [TLSv1]":                                                    at + "supportedProtocols.[0]",
		", supportedProtocols: [TLSv1.2, TLSv1.1]":                                         at + "supportedProtocols.[1]",
		", supportedProtocols: [SSLv3]":                                                    at + "supportedProtocols.[0]",
		", supportedProtocols: [tlsv1.2]":                                                  at + "supportedProtocols.[0]",
		", supportedProtocols: ['TLSv1(']":                                                 at + "supportedProtocols.[0]",
		", excludedProtocols: [TLSv1.2, TLSv1.3]":                                          at + "excludedProtocols",
		", excludedProtocols: ['.*']":                                                      at + "excludedProtocols",
		", supportedCipherSuites: [TLS_RSA_WITH_3DES_EDE_CBC_SHA]":                         at + "supportedCipherSuites.[0]",
		", supportedCipherSuites: [TLS_DHE_RSA_WITH_AES_128_GCM_SHA256]":                   at + "supportedCipherSuites.[0]",
		", supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, X]":              at + "supportedCipherSuites.[1]",
		", supportedCipherSuites: [TLS_RSA_WITH_RC4_128_SHA]":                              at + "supportedCipherSuites.[0]",
		", supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA]":                    at + "supportedCipherSuites",
		", supportedProtocols: [TLSv1.2], supportedCipherSuites: [TLS_AES_128_GCM_SHA256]": at + "supportedCipherSuites",
	} {
		_, _, err := fromServer(t, https(extra))
		refusedAt(t, err, path, "Go Reaper")
	}
	_, _, err := fromServer(t, https(", supportedCipherSuites: [BOGUS_SUITE]"))
	refusedAt(t, err, at+"supportedCipherSuites.[0]", `cipher suite "BOGUS_SUITE" is not supported by Go Reaper`)
	_, _, err = fromServer(t, https(", supportedProtocols: [TLSv1]"))
	refusedAt(t, err, at+"supportedProtocols.[0]", `protocol "TLSv1" is not supported by Go Reaper`, "TLSv1.2 and TLSv1.3")
}

func TestHTTPSConnector_tls13(t *testing.T) {
	// Every TLS 1.3 suite, or none listed at all: no warning.
	for _, extra := range []string{"", ", supportedCipherSuites: [TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384, TLS_CHACHA20_POLY1305_SHA256]",
		", supportedCipherSuites: ['TLS_.*']"} {
		if _, warnings := mustHTTPS(t, extra); len(warnings) != 0 {
			t.Errorf("%q: %v", extra, warnings)
		}
	}
	// Some TLS 1.3 suites: Go enables every one, which is warned.
	h, warnings := mustHTTPS(t, ", supportedCipherSuites: [TLS_AES_128_GCM_SHA256]")
	if len(warnings) != 1 || warnings[0].Var != "server.applicationConnectors.[0].supportedCipherSuites" ||
		!strings.Contains(warnings[0].Message, "every TLS 1.3 cipher suite") {
		t.Errorf("warnings %v", warnings)
	}
	if !slices.Equal(h.TLSVersions(), []uint16{tls.VersionTLS13}) || len(h.CipherSuites()) != 0 {
		t.Errorf("only TLS 1.3 suites: versions %v suites %v", h.TLSVersions(), h.CipherSuites())
	}
	_, warnings = mustHTTPS(t, ", excludedCipherSuites: [TLS_AES_128_GCM_SHA256]")
	if len(warnings) != 1 || warnings[0].Var != "server.applicationConnectors.[0].excludedCipherSuites" {
		t.Errorf("excluded TLS 1.3 suite: %v", warnings)
	}
	// TLS 1.2 suites only: Java cannot negotiate TLS 1.3, so neither does Go.
	h, _ = mustHTTPS(t, ", supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]")
	if !slices.Equal(h.TLSVersions(), []uint16{tls.VersionTLS12}) {
		t.Errorf("versions %v", h.TLSVersions())
	}
	// A pattern that reaches TLSv1.2 only.
	h, _ = mustHTTPS(t, `, supportedProtocols: ['TLSv1\.[12]']`)
	if !slices.Equal(h.TLSVersions(), []uint16{tls.VersionTLS12}) {
		t.Errorf("pattern versions %v", h.TLSVersions())
	}
}

func TestHTTPSConnector_otherKeys(t *testing.T) {
	at := "server.applicationConnectors.[0]."
	for extra, path := range map[string]string{
		", crlPath: /crl":                          at + "crlPath",
		", enableCRLDP: true":                      at + "enableCRLDP",
		", enableOCSP: true":                       at + "enableOCSP",
		", ocspResponderUrl: 'http://ocsp'":        at + "ocspResponderUrl",
		", maxCertPathLength: 3":                   at + "maxCertPathLength",
		", validatePeers: true":                    at + "validatePeers",
		", endpointIdentificationAlgorithm: HTTPS": at + "endpointIdentificationAlgorithm",
		", keyManagerPassword: other":              at + "keyManagerPassword",
	} {
		_, _, err := fromServer(t, https(extra))
		refusedAt(t, err, path)
	}
	for extra, path := range map[string]string{
		", keyStoreProvider: SUN":    at + "keyStoreProvider",
		", trustStoreProvider: SUN":  at + "trustStoreProvider",
		", jceProvider: BC":          at + "jceProvider",
		", validateCerts: true":      at + "validateCerts",
		", allowRenegotiation: true": at + "allowRenegotiation",
	} {
		_, warnings := mustHTTPS(t, extra)
		if len(warnings) != 1 || warnings[0].Var != path {
			t.Errorf("%s: %v", extra, warnings)
		}
	}
	// Values that change nothing are accepted silently.
	for _, extra := range []string{", keyManagerPassword: kspass", ", maxCertPathLength: -1", ", enableCRLDP: false", ", enableOCSP: false",
		", validatePeers: false", ", validateCerts: false", ", allowRenegotiation: false", ", crlPath: ~", ", enableOCSP: ~"} {
		if _, warnings := mustHTTPS(t, extra); len(warnings) != 0 {
			t.Errorf("%s: %v", extra, warnings)
		}
	}
	_, _, err := fromServer(t, https(", ocspResponderUrl: 'a b'"))
	if pe := (*yamldoc.PathError)(nil); !errors.As(err, &pe) || pe.Path != at+"ocspResponderUrl" {
		t.Errorf("bad URI: %v", err)
	}
}

func TestHTTPSConnector_noSecretsInErrors(t *testing.T) {
	const secret = "s3cr3t-Value"
	for _, extra := range []string{
		", keyStoreType: JCEKS", ", keyManagerPassword: other", ", supportedProtocols: [TLSv1]", ", needClientAuth: abc",
		", keyStorePassword2: x", ", trustStorePath: /t, trustStoreType: BKS", ", maxCertPathLength: abc",
	} {
		src := "  applicationConnectors:\n    - {type: https, keyStorePath: /ks, keyStorePassword: " + secret + ", trustStorePassword: " + secret +
			", keyManagerPassword2: ~" + extra + "}"
		src = strings.Replace(src, ", keyManagerPassword2: ~", "", 1)
		_, warnings, err := fromServer(t, src)
		if err == nil {
			t.Fatalf("%s: accepted", extra)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: error holds the password: %v", extra, err)
		}
		for _, w := range warnings {
			if strings.Contains(w.Message, secret) {
				t.Errorf("%s: warning holds the password: %v", extra, w)
			}
		}
	}
	// An empty password's violation names no value either.
	_, _, err := fromServer(t, "  applicationConnectors: [{type: https, keyStorePath: "+secret+"}]")
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Errorf("violation: %v", err)
	}
}

func TestHTTPSConnector_tlsDetails(t *testing.T) {
	// The TLS 1.3 warning names the list that narrowed the suites.
	for extra, key := range map[string]string{
		", supportedCipherSuites: [TLS_AES_128_GCM_SHA256, TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256], excludedCipherSuites: ['.*CBC.*']": "supportedCipherSuites",
		", supportedCipherSuites: ['TLS_.*'], excludedCipherSuites: [TLS_AES_128_GCM_SHA256]":                                         "excludedCipherSuites",
	} {
		_, warnings := mustHTTPS(t, extra)
		if len(warnings) != 1 || warnings[0].Var != "server.applicationConnectors.[0]."+key {
			t.Errorf("%s: %v", extra, warnings)
		}
	}
	// Excluding every suite is blamed on the exclusions.
	_, _, err := fromServer(t, https(", excludedCipherSuites: ['.*']"))
	refusedAt(t, err, "server.applicationConnectors.[0].excludedCipherSuites", "leaves no protocol and cipher suite")
	// The listed suites, whatever the list's order (crypto/tls ignores it).
	h, _ := mustHTTPS(t, ", supportedCipherSuites: [TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]")
	var want []uint16
	for _, s := range tls.CipherSuites() {
		switch s.ID {
		case tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256:
			want = append(want, s.ID)
		}
	}
	got := slices.Clone(h.CipherSuites())
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("order %v, want %v", h.CipherSuites(), want)
	}
	// An insecure suite Java 17 still serves is accepted when listed (and Jetty's defaults are off).
	h, _ = mustHTTPS(t, ", supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256], excludedCipherSuites: []")
	if !slices.Equal(h.CipherSuites(), []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256}) {
		t.Errorf("CBC_SHA256: %v", h.CipherSuites())
	}
	// A control character makes the URI invalid, as java.net.URI says.
	_, _, err = fromServer(t, "  applicationConnectors:\n    - {type: https, keyStorePath: /k, keyStorePassword: p, ocspResponderUrl: \"a\\tb\"}")
	if pe := (*yamldoc.PathError)(nil); !errors.As(err, &pe) {
		t.Errorf("control character: %v", err)
	}
}

func TestHTTPSConnector_redacted(t *testing.T) {
	cfg, _ := mustServer(t, https(", trustStorePath: /ts, trustStorePassword: tspass")+
		"\n  adminConnectors: [{type: https, keyStorePath: /k, keyStorePassword: adminpass}]")
	r := cfg.Redacted()
	for _, c := range append(r.Server.ApplicationConnectors, r.Server.AdminConnectors...) {
		if c.HTTPS.KeyStorePassword != "[REDACTED]" || c.HTTPS.TrustStorePassword != "" && c.HTTPS.TrustStorePassword != "[REDACTED]" {
			t.Errorf("not redacted: %+v", *c.HTTPS)
		}
	}
	if cfg.Server.ApplicationConnectors[0].HTTPS.KeyStorePassword != "kspass" || cfg.Server.AdminConnectors[0].HTTPS.KeyStorePassword != "adminpass" {
		t.Error("Redacted changed the original")
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("config", "config", cfg)
	for _, secret := range []string{"kspass", "tspass", "adminpass"} {
		if strings.Contains(buf.String(), secret) {
			t.Errorf("logged config holds %q", secret)
		}
	}
}

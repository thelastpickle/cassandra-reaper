package api

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore"
)

const connectorTestdata = "testdata/connectors"

// captureHTTPS is the https application connector of testdata/connectors/<name>.yaml, read by
// config.FromYAML, with its store paths made relative to the test's directory.
func captureHTTPS(t *testing.T, name string) *config.HTTPSConnector {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(connectorTestdata, name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	root, err := yamldoc.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _, err := config.FromYAML(root)
	if err != nil {
		t.Fatalf("%s.yaml: %v", name, err)
	}
	for _, c := range cfg.Server.ApplicationConnectors {
		if c.Type == "https" {
			h := c.HTTPS
			h.KeyStorePath = filepath.Join(connectorTestdata, h.KeyStorePath)
			if h.TrustStorePath != "" {
				h.TrustStorePath = filepath.Join(connectorTestdata, h.TrustStorePath)
			}
			return h
		}
	}
	t.Fatalf("%s.yaml has no https application connector", name)
	return nil
}

// capturedProbes are a capture's outcome lines: "startup: …", "s_client SNI <name>: …",
// "curl <client>: …".
type capturedProbes struct {
	up      bool
	sni     map[string]string // SNI name ("none") → served CN, "" for a failed handshake
	clients map[string]bool   // client ("no client cert"…) → the handshake succeeded
}

func loadProbes(t *testing.T, name string) capturedProbes {
	t.Helper()
	f, err := os.Open(filepath.Join(connectorTestdata, name+".out"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	p := capturedProbes{sni: map[string]string{}, clients: map[string]bool{}}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "startup: UP":
			p.up = true
		case strings.HasPrefix(line, "s_client SNI "):
			k, v, _ := strings.Cut(strings.TrimPrefix(line, "s_client SNI "), ": ")
			p.sni[k] = strings.TrimPrefix(v, "subject=CN=")
			if v == "no certificate" {
				p.sni[k] = ""
			}
		case strings.HasPrefix(line, "curl "):
			k, v, _ := strings.Cut(strings.TrimPrefix(line, "curl "), ": ")
			// 204 served; 400 is Jetty's SNI host check after a good handshake; 000 failed.
			p.clients[k] = !strings.HasPrefix(v, "000")
		}
	}
	return p
}

// tlsProbe serves one TLS connection per Dial on a loopback listener with cfg: the handshake,
// then "ok". Cleanup closes it and waits for the connections.
func tlsProbe(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			tc := tls.Server(c, cfg)
			_ = tc.SetDeadline(time.Now().Add(5 * time.Second))
			if tc.Handshake() == nil {
				_, _ = tc.Write([]byte("ok"))
			}
			_ = tc.Close()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return ln.Addr().String()
}

// dialProbe handshakes with addr and reads the server's "ok": the leaf served, or the error.
func dialProbe(addr string, cfg *tls.Config) (*x509.Certificate, error) {
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	buf, err := io.ReadAll(c)
	if err != nil {
		return nil, err
	}
	if string(buf) != "ok" {
		return nil, errors.New("no ok from the server")
	}
	return c.ConnectionState().PeerCertificates[0], nil
}

// probeClient is a client that accepts any server certificate, with SNI sni ("" sends none) and
// the given client certificate files (none when certFile is "").
func probeClient(t *testing.T, sni, certFile, keyFile string) *tls.Config {
	t.Helper()
	cfg := &tls.Config{InsecureSkipVerify: true, ServerName: sni}
	if certFile != "" {
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		// Sent whatever CAs the server names, as curl and openssl send it (a crypto/tls client
		// sends a certificate only when its issuer is among them).
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }
	}
	return cfg
}

// captureCases are the https captures with s_client probes. The PKCS12 stores holding two keys
// are a deviation (TestConnectorTLSConfig_pkcs12SeveralKeysGoExtra).
var captureCases = []string{
	"jks-as-pkcs12", "pkcs12-as-jks", "pkcs12-default-type",
	"alias-wrong-jks", "alias-upper-jks", "alias-missing-jks", "alias-trusted-jks",
	"alias-mixed-case-lower", "alias-mixed-case-asis",
	"two-keys-jks", "key-order1-jks", "key-order2-jks", "key-order3-jks",
	"keystore-without-key",
	"need", "want", "need-and-want", "need-want-false", "need-no-truststore",
	"need-truststore-no-password", "need-p12-truststore-no-password",
}

// TestConnectorTLSConfig_captures replays every capture's probes against connectorTLSConfig.
// SNI 127.0.0.1 is left out: crypto/tls clients send no SNI for an IP address (Review Focus:
// TestJettyX509_matches covers the matching).
func TestConnectorTLSConfig_captures(t *testing.T) {
	ts := tlsTestdata
	clients := map[string][2]string{
		"no client cert":        {},
		"ca-signed client cert": {filepath.Join(ts, "client.pem"), filepath.Join(ts, "client-key.pem")},
		"untrusted client cert": {filepath.Join(connectorTestdata, "untrusted-client.pem"), filepath.Join(connectorTestdata, "untrusted-client-key.pem")},
	}
	for _, name := range captureCases {
		t.Run(name, func(t *testing.T) {
			want := loadProbes(t, name)
			if !want.up {
				t.Fatalf("%s.out: Java did not start", name)
			}
			tc, err := connectorTLSConfig(captureHTTPS(t, name))
			if err != nil {
				t.Fatal(err)
			}
			addr := tlsProbe(t, tc)
			for sni, cn := range want.sni {
				if sni == "127.0.0.1" {
					continue
				}
				client := sni
				if sni == "none" {
					client = ""
				}
				leaf, err := dialProbe(addr, probeClient(t, client, "", ""))
				got := ""
				if err == nil {
					got = leaf.Subject.CommonName
				}
				// With a client certificate required, the probe has none: only the served
				// certificate matters, so the handshake error counts as a pass when one is
				// required and Java served a certificate.
				if err != nil && cn != "" && tc.ClientAuth == tls.RequireAndVerifyClientCert {
					continue
				}
				if got != cn {
					t.Errorf("SNI %s: served %q (err %v), Java served %q", sni, got, err, cn)
				}
			}
			for client, ok := range want.clients {
				files := clients[client]
				_, err := dialProbe(addr, probeClient(t, "", files[0], files[1]))
				if (err == nil) != ok {
					t.Errorf("%s: handshake err = %v, Java succeeded = %v", client, err, ok)
				}
			}
		})
	}
}

func TestConnectorTLSConfig_startupErrors(t *testing.T) {
	for _, name := range []string{"keystore-wrong-password", "keystore-missing"} {
		t.Run(name, func(t *testing.T) {
			if loadProbes(t, name).up {
				t.Fatalf("%s.out: Java started", name)
			}
			h := captureHTTPS(t, name)
			_, err := connectorTLSConfig(h)
			if err == nil || !strings.Contains(err.Error(), h.KeyStorePath) {
				t.Fatalf("err = %v, want one naming %s", err, h.KeyStorePath)
			}
			if strings.Contains(err.Error(), h.KeyStorePassword) {
				t.Errorf("err = %v names the password", err)
			}
		})
	}
	t.Run("truststore", func(t *testing.T) {
		h := captureHTTPS(t, "need")
		h.TrustStorePath = filepath.Join(t.TempDir(), "missing.jks")
		h.TrustStorePassword = "s3cret-trust"
		_, err := connectorTLSConfig(h)
		if err == nil || !strings.Contains(err.Error(), h.TrustStorePath) || strings.Contains(err.Error(), h.TrustStorePassword) {
			t.Errorf("err = %v, want one naming %s and not the password", err, h.TrustStorePath)
		}
	})
	t.Run("truststore wrong password", func(t *testing.T) {
		h := captureHTTPS(t, "need")
		h.TrustStorePassword = "s3cret-trust"
		_, err := connectorTLSConfig(h)
		if err == nil || !strings.Contains(err.Error(), h.TrustStorePath) || strings.Contains(err.Error(), h.TrustStorePassword) {
			t.Errorf("err = %v, want one naming %s and not the password", err, h.TrustStorePath)
		}
	})
}

// Deviation: Java serves a PKCS12 key store holding several keys; go-pkcs12 reads one key.
func TestConnectorTLSConfig_pkcs12SeveralKeysGoExtra(t *testing.T) {
	for _, name := range []string{"two-keys-p12", "key-order1-p12", "alias-wrong-p12"} {
		t.Run(name, func(t *testing.T) {
			if !loadProbes(t, name).up {
				t.Fatalf("%s.out: Java did not start", name)
			}
			h := captureHTTPS(t, name)
			if _, err := connectorTLSConfig(h); err == nil || !strings.Contains(err.Error(), h.KeyStorePath) {
				t.Errorf("err = %v, want one naming %s", err, h.KeyStorePath)
			}
		})
	}
}

func TestConnectorTLSConfig_protocols(t *testing.T) {
	h := captureHTTPS(t, "jks-as-pkcs12")
	h.SupportedProtocols = []string{"TLSv1.3"}
	tc, err := connectorTLSConfig(h)
	if err != nil {
		t.Fatal(err)
	}
	if tc.MinVersion != tls.VersionTLS13 || tc.MaxVersion != tls.VersionTLS13 {
		t.Errorf("versions %x–%x, want TLS 1.3 only", tc.MinVersion, tc.MaxVersion)
	}
	addr := tlsProbe(t, tc)
	c12 := probeClient(t, "", "", "")
	c12.MaxVersion = tls.VersionTLS12
	if _, err := dialProbe(addr, c12); err == nil {
		t.Error("a TLS 1.2 client was served by a TLS 1.3-only connector")
	}
	if _, err := dialProbe(addr, probeClient(t, "", "", "")); err != nil {
		t.Errorf("TLS 1.3 client: %v", err)
	}
}

// An https connector with no lists serves Jetty's default suites: no CBC-SHA suite.
func TestConnectorTLSConfig_cipherSuites(t *testing.T) {
	h := captureHTTPS(t, "jks-as-pkcs12")
	tc, err := connectorTLSConfig(h)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(tc.CipherSuites, h.CipherSuites()) || len(tc.CipherSuites) == 0 {
		t.Errorf("CipherSuites = %v, want %v", tc.CipherSuites, h.CipherSuites())
	}
	addr := tlsProbe(t, tc)
	sha := probeClient(t, "", "", "")
	sha.MaxVersion = tls.VersionTLS12
	sha.CipherSuites = []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA}
	if _, err := dialProbe(addr, sha); err == nil {
		t.Error("TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA was negotiated; Jetty excludes .*_SHA")
	}
	sha.CipherSuites = []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}
	if _, err := dialProbe(addr, sha); err != nil {
		t.Errorf("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256: %v", err)
	}
}

// Docker mode's https connector (config.FromImage of the image's configure-server.sh block)
// serves Java's TLS 1.2 suites, Jetty's defaults: docker-tls-suites.txt's jetty-default section
// (CFG-15, decided change 2; Docker mode served go-default before).
func TestConnectorTLSConfig_dockerSuites(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "connectors", "docker-tls-suites.txt"))
	if err != nil {
		t.Fatal(err)
	}
	sections := map[string][]string{}
	var section string
	for _, line := range strings.Split(string(raw), "\n") {
		switch {
		case strings.HasPrefix(line, "["):
			section = strings.TrimSuffix(strings.TrimPrefix(line, "["), "]")
		case line != "" && !strings.HasPrefix(line, "#"):
			sections[section] = append(sections[section], line)
		}
	}
	h := dockerHTTPS(t, false, serverKeystore(t))
	tc, err := connectorTLSConfig(h)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, id := range tc.CipherSuites {
		names = append(names, tls.CipherSuiteName(id))
	}
	slices.Sort(names)
	if want := sections["jetty-default"]; len(want) == 0 || !slices.Equal(names, want) {
		t.Errorf("Docker mode's suites = %v, want jetty-default %v", names, want)
	}
	// What file mode serves for the same keys.
	file, err := connectorTLSConfig(&config.HTTPSConnector{KeyStorePath: h.KeyStorePath, KeyStorePassword: "changeit",
		KeyStoreType: "JKS", TrustStorePassword: "changeit", TrustStoreType: "JKS", ExcludedProtocols: h.ExcludedProtocols})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(file.CipherSuites, tc.CipherSuites) || file.MinVersion != tc.MinVersion || file.MaxVersion != tc.MaxVersion {
		t.Errorf("Docker mode %+v differs from file mode %+v", tc, file)
	}
	addr := tlsProbe(t, tc)
	for _, name := range sections["only in go-default: Docker mode would stop accepting these"] {
		c := probeClient(t, "", "", "")
		c.MaxVersion = tls.VersionTLS12
		c.CipherSuites = []uint16{suiteID(t, name)}
		if _, err := dialProbe(addr, c); err == nil && strings.Contains(name, "_RSA_") {
			t.Errorf("%s was negotiated", name)
		}
	}
	for _, name := range sections["only in jetty-default: Docker mode would start accepting these"] {
		c := probeClient(t, "", "", "")
		c.MaxVersion = tls.VersionTLS12
		c.CipherSuites = []uint16{suiteID(t, name)}
		if _, err := dialProbe(addr, c); err != nil && strings.Contains(name, "_RSA_") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func suiteID(t *testing.T, name string) uint16 {
	t.Helper()
	for _, s := range append(tls.CipherSuites(), tls.InsecureCipherSuites()...) {
		if s.Name == name {
			return s.ID
		}
	}
	t.Fatalf("no cipher suite %s", name)
	return 0
}

func TestJettyX509_matches(t *testing.T) {
	server, wrong := parsePEMCert(t, "server.pem"), parsePEMCert(t, "wrong.pem")
	wild := selfSigned(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "Host.Example.org"},
		DNSNames:    []string{"*.example.com", "exact.example.net"},
		IPAddresses: []net.IP{net.ParseIP("::1")},
	})
	cases := []struct {
		cert *x509.Certificate
		host string
		want bool
	}{
		{server, "127.0.0.1", true}, // the CN, and the IP SAN
		{server, "localhost", false},
		{server, "127.0.0.2", false},
		{wrong, "WRONG.example", true},
		{wrong, "other.example", false},
		{wild, "a.example.com", true},
		{wild, "example.com", true}, // Jetty: the wildcard's domain itself matches
		{wild, "a.b.example.com", false},
		{wild, "exact.example.net", true},
		{wild, "host.example.org", true}, // the CN is always a name
		{wild, "::1", true},
		{wild, "[::1]", true},
		{wild, "0:0:0:0:0:0:0:1", true},
		{wild, "::2", false},
		{wild, "999.1.1.1", false},
		{wild, ".example.com", true}, // Jetty: the domain after the first dot, even at 0
		{wild, "x:y:z", false},
	}
	for _, tc := range cases {
		if got := newJettyX509(tc.cert).matches(tc.host); got != tc.want {
			t.Errorf("%s matches %q = %v, want %v", tc.cert.Subject.CommonName, tc.host, got, tc.want)
		}
	}
	// Java's isCertSign reads the key usage only: keytool's test CA has none, so it is not one.
	ca := selfSigned(t, &x509.Certificate{Subject: pkix.Name{CommonName: "ca"}, KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true})
	if !isCertSign(ca) || isCertSign(server) || isCertSign(parsePEMCert(t, "ca.pem")) {
		t.Errorf("isCertSign: ca %v, server %v", isCertSign(ca), isCertSign(server))
	}
}

// Expected orders printed by JDK 17's java.util.HashMap.keySet() after putting the keys in order
// (jshell).
func TestAsciiLower(t *testing.T) {
	if got := asciiLower("A@Z[aÉ"); got != "a@z[aÉ" {
		t.Errorf("asciiLower = %q", got)
	}
}

func TestJavaHashMapOrder(t *testing.T) {
	cases := []struct{ keys, want []string }{
		{[]string{"server", "wrong"}, []string{"server", "wrong"}},
		{[]string{"key1", "alpha"}, []string{"key1", "alpha"}},
		{[]string{"alpha", "key2"}, []string{"key2", "alpha"}},
		{[]string{"BB", "Aa"}, []string{"BB", "Aa"}}, // same hash: insertion order
		{[]string{"Aa", "BB", "server"}, []string{"Aa", "BB", "server"}},
		// 12 keys fit a 16-bucket table; the 13th grows it to 32.
		{
			[]string{"k0", "k7", "k14", "k21", "k28", "k35", "k42", "k49", "k56", "k63", "k70", "k77"},
			[]string{"k28", "k49", "k0", "k70", "k42", "k63", "k77", "k21", "k7", "k35", "k56", "k14"},
		},
		{
			[]string{"k0", "k7", "k14", "k21", "k28", "k35", "k42", "k49", "k56", "k63", "k70", "k77", "k84"},
			[]string{"k0", "k70", "k84", "k42", "k63", "k77", "k21", "k7", "k35", "k56", "k14", "k28", "k49"},
		},
		{
			[]string{"server", "wrong", "alpha", "key1", "key2", "zulu", "a", "b", "first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth", "tenth", "été", "Aa", "BB"},
			[]string{"key1", "Aa", "BB", "server", "key2", "a", "b", "tenth", "eighth", "wrong", "second", "sixth", "third", "seventh", "alpha", "ninth", "fifth", "fourth", "zulu", "été", "first"},
		},
	}
	for _, tc := range cases {
		var got []string
		for _, i := range javaHashMapOrder(tc.keys) {
			got = append(got, tc.keys[i])
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%q: got %q, want %q", tc.keys, got, tc.want)
		}
	}
}

func parsePEMCert(t *testing.T, name string) *x509.Certificate {
	t.Helper()
	c, err := x509.ParseCertificate(readPEM(t, name))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func selfSigned(t *testing.T, tmpl *x509.Certificate) *x509.Certificate {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(1)
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// selfSignedPair is a self-signed ECDSA key pair for tmpl, with Leaf set.
func selfSignedPair(t *testing.T, tmpl *x509.Certificate) tls.Certificate {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(1)
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k, Leaf: leaf}
}

func TestKeySelector(t *testing.T) {
	rsa, err := tls.LoadX509KeyPair(filepath.Join(tlsTestdata, "server.pem"), filepath.Join(tlsTestdata, "server-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	named := func(cn string, dns ...string) tls.Certificate {
		return selfSignedPair(t, &x509.Certificate{Subject: pkix.Name{CommonName: cn}, DNSNames: dns})
	}
	ca := selfSignedPair(t, &x509.Certificate{Subject: pkix.Name{CommonName: "ca.example"}, KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true})
	ecdsaOnly := func(sni string) *tls.ClientHelloInfo {
		return &tls.ClientHelloInfo{
			ServerName: sni, SupportedVersions: []uint16{tls.VersionTLS13},
			SignatureSchemes: []tls.SignatureScheme{tls.ECDSAWithP256AndSHA256}, SupportedCurves: []tls.CurveID{tls.CurveP256},
		}
	}
	cases := []struct {
		name      string
		aliases   []string
		certs     []tls.Certificate
		certAlias string
		sni       string
		want      string // the served CN, "" for none
		wantErr   string // part of the error when none is served
	}{
		{"exact name over wildcard", []string{"w", "e"}, []tls.Certificate{named("w", "*.example.com"), named("e", "a.example.com")}, "", "a.example.com", "e", ""},
		{"wildcard", []string{"w", "e"}, []tls.Certificate{named("w", "*.example.com"), named("e", "a.example.com")}, "", "b.example.com", "w", ""},
		{"SNI over certAlias", []string{"a", "b"}, []tls.Certificate{named("a.example"), named("b.example")}, "a", "b.example", "b.example", ""},
		{"no SNI match: certAlias", []string{"a", "b"}, []tls.Certificate{named("a.example"), named("b.example")}, "b", "c.example", "b.example", ""},
		{"no SNI match: hash order", []string{"key1", "alpha"}, []tls.Certificate{named("x"), named("y")}, "", "c.example", "x", ""},
		{"no SNI: hash order", []string{"alpha", "key2"}, []tls.Certificate{named("x"), named("y")}, "", "", "y", ""},
		{"certAlias missing", []string{"a", "b"}, []tls.Certificate{named("a.example"), named("b.example")}, "c", "", "", `no key "c" in store.jks`},
		{"one key with a wildcard: SNI selection", []string{"a"}, []tls.Certificate{named("x", "*.example.com")}, "nope", "a.example.com", "x", ""},
		{"one host, two keys: SNI selection", []string{"ca", "p", "q"}, []tls.Certificate{ca, named("same.example"), named("same.example")}, "q", "same.example", "same.example", ""},
		{"equal matches: the first in HashMap order", []string{"q", "p"}, []tls.Certificate{named("q.example", "both.example"), named("p.example", "both.example")}, "", "both.example", "p.example", ""},
		{"one host, one key: no SNI selection", []string{"a"}, []tls.Certificate{named("a.example")}, "b", "a.example", "", ""},
		{"a CA is not selected by SNI", []string{"ca", "z"}, []tls.Certificate{ca, named("z.example")}, "z", "ca.example", "z.example", ""},
		{"SNI names a key the client cannot use", []string{"r", "e"}, []tls.Certificate{rsa, named("e.example")}, "", "127.0.0.1", "", ""},
		{"the client cannot use the first key", []string{"key2", "alpha"}, []tls.Certificate{rsa, named("e.example")}, "", "", "e.example", ""},
		{"no key", nil, nil, "", "", "", "no key in store.jks"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ks := &tlsstore.Store{Aliases: tc.aliases, Certificates: tc.certs}
			c, err := newKeySelector(ks, tc.certAlias, "store.jks").certificate(ecdsaOnly(tc.sni))
			got := ""
			if err == nil {
				got = c.Leaf.Subject.CommonName
			} else if !strings.Contains(err.Error(), "store.jks") {
				t.Errorf("error %q does not name the store", err)
			}
			if got != tc.want {
				t.Errorf("served %q (err %v), want %q", got, err, tc.want)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("err = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

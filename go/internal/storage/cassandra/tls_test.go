package cassandra

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

func tlsTestdata(name string) string {
	return filepath.Join("..", "..", "management", "tlsstore", "testdata", name)
}

// javaOpts builds JAVA_OPTS from javax.net.ssl properties: name, value, name, value...
func javaOpts(kv ...string) string {
	var b strings.Builder
	for i := 0; i < len(kv); i += 2 {
		b.WriteString(" -Djavax.net.ssl." + kv[i] + "=" + kv[i+1])
	}
	return b.String()
}

// What the JDK (17) does with the same flags and files was read with SSLContext.getDefault() and
// the default TrustManagerFactory; the deviations are in tls.go's table.
func TestTLSFromJavaOpts_stores(t *testing.T) {
	jksTrust, p12Trust := tlsTestdata("truststore.jks"), tlsTestdata("truststore.p12")
	jksKey, p12Key := tlsTestdata("keystore.jks"), tlsTestdata("keystore.p12")
	const pw = "changeit"
	for _, c := range []struct {
		name, opts string
		certs      int
		err        string // "" accepts
	}{
		{"no flags", "-Xmx1g", 0, ""},
		{"JKS trust", javaOpts("trustStore", jksTrust, "trustStorePassword", pw), 0, ""},
		{"JKS trust, no password", javaOpts("trustStore", jksTrust), 0, ""},
		{"PKCS12 trust", javaOpts("trustStore", p12Trust, "trustStorePassword", pw), 0, ""},
		{"PKCS12 trust, no password", javaOpts("trustStore", p12Trust), 0, "trustStorePassword is not set"},
		{"JKS file as PKCS12", javaOpts("trustStore", jksTrust, "trustStorePassword", pw, "trustStoreType", "pkcs12"), 0, ""},
		{"PKCS12 file as JKS", javaOpts("trustStore", p12Trust, "trustStorePassword", pw, "trustStoreType", "jks"), 0, ""},
		{"trust of another type", javaOpts("trustStore", jksTrust, "trustStoreType", "BCFKS"), 0, `store type "BCFKS" is not supported`},
		{"missing trust", javaOpts("trustStore", "/nope.jks"), 0, "/nope.jks"},
		{"trust NONE", javaOpts("trustStore", "NONE"), 0, "NONE"},
		{"JKS key", javaOpts("keyStore", jksKey, "keyStorePassword", pw), 1, ""},
		{"PKCS12 key", javaOpts("keyStore", p12Key, "keyStorePassword", pw, "keyStoreType", "PKCS12"), 1, ""},
		{"key store without a key", javaOpts("keyStore", jksTrust, "keyStorePassword", pw), 0, ""},
		{"key, no password", javaOpts("keyStore", jksKey), 0, "needs javax.net.ssl.keyStorePassword"},
		{"key of another type", javaOpts("keyStore", jksKey, "keyStorePassword", pw, "keyStoreType", "p12"), 0, `store type "p12" is not supported`},
		{"missing key", javaOpts("keyStore", "/nope.p12", "keyStorePassword", pw), 0, "/nope.p12"},
	} {
		cfg, err := TLSFromJavaOpts(c.opts)
		switch {
		case c.err == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.err != "" && (err == nil || !strings.HasPrefix(err.Error(), "JAVA_OPTS: javax.net.ssl.") || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%s: err = %v, want it to hold %q", c.name, err, c.err)
		case err == nil && len(cfg.Certificates) != c.certs:
			t.Errorf("%s: %d client certificates, want %d", c.name, len(cfg.Certificates), c.certs)
		}
	}
}

func TestTLSFromJavaOpts_wrongPassword(t *testing.T) {
	for _, file := range []string{"keystore.jks", "keystore.p12"} {
		path := tlsTestdata(file)
		for _, store := range []string{"trustStore", "keyStore"} {
			_, err := TLSFromJavaOpts(javaOpts(store, path, store+"Password", "s3cr3t"))
			if err == nil || !strings.Contains(err.Error(), store) || !strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "s3cr3t") {
				t.Errorf("%s as %s: err = %v, want the property and the file, not the password", file, store, err)
			}
		}
	}
}

// The chain is checked against the trustStore, or the system's CAs without one; the name is not.
func TestTLSFromJavaOpts_chain(t *testing.T) {
	leaf := func(name string) tls.ConnectionState {
		b, err := os.ReadFile(tlsTestdata(name))
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode(b)
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return tls.ConnectionState{ServerName: "127.0.0.1", PeerCertificates: []*x509.Certificate{cert}}
	}
	trust := javaOpts("trustStore", tlsTestdata("truststore.jks"), "trustStorePassword", "changeit")
	for _, c := range []struct {
		opts, cert string
		ok         bool
	}{
		{trust, "server.pem", true},
		{trust, "wrong.pem", true}, // for wrong.example
		{trust, "other-server.pem", false},
		{"", "server.pem", false},
	} {
		cfg, err := TLSFromJavaOpts(c.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := cfg.VerifyConnection(leaf(c.cert)); (err == nil) != c.ok {
			t.Errorf("%s with %q: %v, want accepted=%v", c.cert, c.opts, err, c.ok)
		}
	}
}

// The test node requires a client certificate and shows one for wrong.example.
func TestNewSession_tls(t *testing.T) {
	host, portText, err := net.SplitHostPort(cassandratest.TLSAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Cassandra{ContactPoints: []config.ContactPoint{{Host: host, Port: port}}, LocalDataCenter: "dc1", SSL: true}
	trust := javaOpts("trustStore", tlsTestdata("truststore.jks"), "trustStorePassword", "changeit")
	key := javaOpts("keyStore", tlsTestdata("keystore.p12"), "keyStorePassword", "changeit")
	for _, c := range []struct {
		name, opts, err string
	}{
		{"trusted, with a client certificate", trust + key, ""},
		{"no client certificate", trust, "certificate"},
		{"untrusted", key + javaOpts("trustStore", tlsTestdata("other-truststore.jks"), "trustStorePassword", "changeit"), "unknown authority"},
		{"system CAs", key, "certificate"},
	} {
		tlsConfig, err := TLSFromJavaOpts(c.opts)
		if err != nil {
			t.Fatal(err)
		}
		session, err := NewSession(cfg, SessionOptions{NoKeyspace: true, TLS: tlsConfig})
		if c.err != "" {
			if err == nil {
				session.Close()
			}
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%s: err = %v, want it to hold %q", c.name, err, c.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		var version string
		if err := session.Query("SELECT release_version FROM system.local").Scan(&version); err != nil || version == "" {
			t.Errorf("%s: %q, %v", c.name, version, err)
		}
		session.Close()
	}
}

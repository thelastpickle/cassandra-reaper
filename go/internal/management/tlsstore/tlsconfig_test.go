package tlsstore

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pavlo-v-chernykh/keystore-go/v4"
	"software.sslmate.com/src/go-pkcs12"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// mTLSServer starts an HTTPS server that requires a client certificate signed by testdata/ca.pem.
// serverCert names the testdata PEM pair it serves; "" keeps httptest's self-signed certificate.
func mTLSServer(t *testing.T, serverCert string) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "no client cert", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, r.TLS.PeerCertificates[0].Subject.CommonName)
	}))
	pool := x509.NewCertPool()
	pool.AddCert(testCert(t, "ca.pem"))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	if serverCert != "" {
		srv.TLS.Certificates = []tls.Certificate{testKeyPair(t, serverCert)}
	}
	srv.Config.ErrorLog = loggingtest.ServerErrorLog()
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// get does one request through cfg and returns the body (the client cert's CN).
func get(t *testing.T, srv *httptest.Server, cfg *tls.Config) (string, error) {
	t.Helper()
	tr := &http.Transport{TLSClientConfig: cfg}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr}).Get(srv.URL)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func mustConfig(t *testing.T, s Settings, cluster string) *tls.Config {
	t.Helper()
	cfg, err := ClientTLSConfig(s, cluster)
	if err != nil {
		t.Fatal(err)
	}
	if cfg == nil {
		t.Fatal("ClientTLSConfig returned nil")
	}
	return cfg
}

func TestClientTLSConfig_mTLS(t *testing.T) {
	srv := mTLSServer(t, "server")
	cmJKSKeystore, cmJKSTruststore := certManagerJKS(t, t.TempDir())
	cmP12Keystore, cmP12Truststore := certManagerPKCS12(t, t.TempDir(), pkcs12.Modern2023)
	for _, tc := range []struct {
		name string
		s    Settings
	}{
		{"keytool JKS", Settings{Keystore: keystoreTestdata("keystore.jks"), Truststore: keystoreTestdata("truststore.jks")}},
		{"keytool PKCS12", Settings{Keystore: keystoreTestdata("keystore.p12"), Truststore: keystoreTestdata("truststore.p12")}},
		{"cert-manager JKS", Settings{Keystore: cmJKSKeystore, Truststore: cmJKSTruststore}},
		{"cert-manager PKCS12", Settings{Keystore: cmP12Keystore, Truststore: cmP12Truststore}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := get(t, srv, mustConfig(t, tc.s, "any"))
			if err != nil {
				t.Fatal(err)
			}
			if got != "reaper-client" {
				t.Errorf("server saw client %q, want reaper-client", got)
			}
		})
	}
}

var globalJKS = Settings{Keystore: keystoreTestdata("keystore.jks"), Truststore: keystoreTestdata("truststore.jks")}

// Java: hostnameVerifier((hostname, session) -> true). A cert for wrong.example signed by the
// CA is accepted at 127.0.0.1.
func TestClientTLSConfig_hostnameNotVerified(t *testing.T) {
	srv := mTLSServer(t, "wrong")
	if _, err := get(t, srv, mustConfig(t, globalJKS, "")); err != nil {
		t.Fatal(err)
	}
}

// The chain is still verified: a self-signed cert and a cert from another CA are refused.
func TestClientTLSConfig_untrustedRefused(t *testing.T) {
	for name, cert := range map[string]string{"self-signed": "", "other CA": "other-server"} {
		t.Run(name, func(t *testing.T) {
			srv := mTLSServer(t, cert)
			_, err := get(t, srv, mustConfig(t, globalJKS, ""))
			if err == nil {
				t.Fatal("request succeeded, want a certificate error")
			}
			if !strings.Contains(err.Error(), "certificate") {
				t.Errorf("error %q is not a certificate error", err)
			}
		})
	}
}

func TestClientTLSConfig_noTLS(t *testing.T) {
	for _, s := range []Settings{{}, {Truststore: keystoreTestdata("truststore.jks")}} {
		cfg, err := ClientTLSConfig(s, "prod")
		if cfg != nil || err != nil {
			t.Errorf("ClientTLSConfig(%+v) = %v, %v; want nil, nil", s, cfg, err)
		}
	}
}

func TestClientTLSConfig_keystoreWithoutKey(t *testing.T) {
	s := Settings{Keystore: keystoreTestdata("truststore.jks"), Truststore: keystoreTestdata("truststore.jks")}
	_, err := ClientTLSConfig(s, "")
	if err == nil || !strings.Contains(err.Error(), s.Keystore) {
		t.Fatalf("err = %v, want an error naming %s", err, s.Keystore)
	}
}

func TestClientTLSConfig_emptyTruststore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.jks")
	writeJKS(t, keystore.New(), path)
	s := Settings{Keystore: keystoreTestdata("keystore.jks"), Truststore: path}
	_, err := ClientTLSConfig(s, "")
	if err == nil || !strings.Contains(err.Error(), "no trusted certificates in "+path) {
		t.Fatalf("err = %v, want no trusted certificates in %s", err, path)
	}
}

func TestClientTLSConfig_perCluster(t *testing.T) {
	dir := t.TempDir()
	copyFile(t, keystoreTestdata("keystore.jks"), filepath.Join(dir, "prod-keystore.jks"))
	copyFile(t, keystoreTestdata("truststore.jks"), filepath.Join(dir, "prod-truststore.jks"))
	// The global stores are unusable, so success proves the per-cluster files were used.
	s := Settings{Keystore: "/nonexistent/ks.jks", Truststore: "/nonexistent/ts.jks", TruststoresDir: dir}

	srv := mTLSServer(t, "server")
	if _, err := get(t, srv, mustConfig(t, s, "prod")); err != nil {
		t.Fatal(err)
	}
	if _, err := ClientTLSConfig(s, "staging"); err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "staging-truststore.jks")) {
		t.Errorf("staging: err = %v, want an error naming the missing per-cluster truststore", err)
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	data, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, bytes.Clone(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

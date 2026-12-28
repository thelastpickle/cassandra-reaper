package tlsstore

// The client skips only the host name check (Java parity). These tests pin the checks that
// remain: validity window, server-auth key usage, intermediates and a missing certificate.

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/pavlo-v-chernykh/keystore-go/v4"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// issued is a generated certificate with its key.
type issued struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// leafSpec parameterises the server leaf of a generated chain.
type leafSpec struct {
	notBefore, notAfter time.Time
	extKeyUsage         []x509.ExtKeyUsage
	intermediate        bool // issue the leaf from an intermediate CA instead of the root
}

// chain is a root CA, an optional intermediate and a server leaf.
type chain struct {
	root         *issued
	intermediate *issued // nil without leafSpec.intermediate
	leaf         *issued
}

// issue signs a certificate for template with parent (nil parent: self-signed).
func issue(t *testing.T, template *x509.Certificate, parent *issued) *issued {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template.SerialNumber = big.NewInt(time.Now().UnixNano())
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &issued{cert: cert, key: key}
}

func caTemplate(cn string) *x509.Certificate {
	now := time.Now()
	return &x509.Certificate{
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-24 * time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
}

func newChain(t *testing.T, spec leafSpec) chain {
	t.Helper()
	c := chain{root: issue(t, caTemplate("verify-root"), nil)}
	parent := c.root
	if spec.intermediate {
		c.intermediate = issue(t, caTemplate("verify-intermediate"), c.root)
		parent = c.intermediate
	}
	c.leaf = issue(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "verify-leaf"},
		NotBefore:   spec.notBefore,
		NotAfter:    spec.notAfter,
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: spec.extKeyUsage,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}, parent)
	return c
}

// validLeaf is a leaf valid now with the server-auth key usage.
func validLeaf() leafSpec {
	now := time.Now()
	return leafSpec{
		notBefore:   now.Add(-time.Hour),
		notAfter:    now.Add(time.Hour),
		extKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
}

// serve starts an HTTPS server presenting the leaf, followed by the intermediate when sendIntermediate is true.
// It does not ask for a client certificate: only the client's verification of the server is tested.
func serve(t *testing.T, c chain, sendIntermediate bool) *httptest.Server {
	t.Helper()
	presented := tls.Certificate{Certificate: [][]byte{c.leaf.cert.Raw}, PrivateKey: c.leaf.key}
	if sendIntermediate {
		presented.Certificate = append(presented.Certificate, c.intermediate.cert.Raw)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{presented}}
	srv.Config.ErrorLog = loggingtest.ServerErrorLog()
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// chainConfig builds a client config whose truststore holds only c's root CA.
func chainConfig(t *testing.T, c chain) *tls.Config {
	t.Helper()
	ts := keystore.New()
	err := ts.SetTrustedCertificateEntry("root", keystore.TrustedCertificateEntry{
		CreationTime: time.Now(),
		Certificate:  keystore.Certificate{Type: "X509", Content: c.root.cert.Raw},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "truststore.jks")
	writeJKS(t, ts, path)
	return mustConfig(t, Settings{Keystore: keystoreTestdata("keystore.jks"), Truststore: path}, "")
}

// TestClientTLSConfig_refusedChecks: each broken leaf is refused with the typed x509 error.
func TestClientTLSConfig_refusedChecks(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name   string
		mutate func(*leafSpec)
		reason x509.InvalidReason
	}{
		{"expired", func(s *leafSpec) { s.notBefore, s.notAfter = now.Add(-2*time.Hour), now.Add(-time.Hour) }, x509.Expired},
		{"not yet valid", func(s *leafSpec) { s.notBefore, s.notAfter = now.Add(time.Hour), now.Add(2*time.Hour) }, x509.Expired},
		{"client auth only", func(s *leafSpec) { s.extKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth} }, x509.IncompatibleUsage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := validLeaf()
			tc.mutate(&spec)
			c := newChain(t, spec)
			_, err := get(t, serve(t, c, false), chainConfig(t, c))
			var invalid x509.CertificateInvalidError
			if !errors.As(err, &invalid) {
				t.Fatalf("err = %v, want an x509.CertificateInvalidError", err)
			}
			if !invalid.Cert.Equal(c.leaf.cert) {
				t.Errorf("refused certificate is not the leaf")
			}
			if invalid.Reason != tc.reason {
				t.Errorf("reason = %v, want %v", invalid.Reason, tc.reason)
			}
		})
	}
}

// root -> intermediate -> leaf, truststore holds only the root: the server must send the
// intermediate, and then the chain verifies.
func TestClientTLSConfig_intermediateAccepted(t *testing.T) {
	spec := validLeaf()
	spec.intermediate = true
	c := newChain(t, spec)
	if _, err := get(t, serve(t, c, true), chainConfig(t, c)); err != nil {
		t.Fatal(err)
	}
}

func TestClientTLSConfig_intermediateMissingRefused(t *testing.T) {
	spec := validLeaf()
	spec.intermediate = true
	c := newChain(t, spec)
	_, err := get(t, serve(t, c, false), chainConfig(t, c))
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v, want an x509.UnknownAuthorityError", err)
	}
}

func TestClientTLSConfig_noPeerCertificate(t *testing.T) {
	cfg := mustConfig(t, globalJKS, "")
	err := cfg.VerifyConnection(tls.ConnectionState{})
	if err == nil || err.Error() != "tls: server sent no certificate" {
		t.Fatalf("err = %v, want %q", err, "tls: server sent no certificate")
	}
}

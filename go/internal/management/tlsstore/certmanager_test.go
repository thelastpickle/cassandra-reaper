package tlsstore

// Builders for stores laid out the way cert-manager writes them (keystores.jks / keystores.pkcs12
// in a Certificate's spec), which is what k8ssandra-operator mounts. cert-manager uses the same
// libraries at the same versions: keystore-go v4.6.0 and go-pkcs12 v0.8.0.

import (
	"bytes"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pavlo-v-chernykh/keystore-go/v4"
	"software.sslmate.com/src/go-pkcs12"
)

// testCert reads a PEM certificate from testdata.
func testCert(t *testing.T, name string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("no PEM block in %s", name)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// testKeyPair reads testdata/<name>.pem and testdata/<name>-key.pem.
func testKeyPair(t *testing.T, name string) tls.Certificate {
	t.Helper()
	kp, err := tls.LoadX509KeyPair(filepath.Join("testdata", name+".pem"), filepath.Join("testdata", name+"-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	return kp
}

// certManagerJKS writes keystore.jks (PrivateKeyEntry "certificate" with the chain, plus
// TrustedCertificateEntry "ca") and truststore.jks (TrustedCertificateEntry "ca") to dir.
func certManagerJKS(t *testing.T, dir string) (keystorePath, truststorePath string) {
	t.Helper()
	client := testKeyPair(t, "client")
	ca := testCert(t, "ca.pem")
	keyDER, err := x509.MarshalPKCS8PrivateKey(client.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caEntry := keystore.TrustedCertificateEntry{CreationTime: now, Certificate: keystore.Certificate{Type: "X509", Content: ca.Raw}}

	ks := keystore.New()
	if err := ks.SetPrivateKeyEntry("certificate", keystore.PrivateKeyEntry{
		CreationTime: now,
		PrivateKey:   keyDER,
		CertificateChain: []keystore.Certificate{
			{Type: "X509", Content: client.Certificate[0]},
		},
	}, []byte(Password)); err != nil {
		t.Fatal(err)
	}
	if err := ks.SetTrustedCertificateEntry("ca", caEntry); err != nil {
		t.Fatal(err)
	}
	keystorePath = filepath.Join(dir, "keystore.jks")
	writeJKS(t, ks, keystorePath)

	ts := keystore.New()
	if err := ts.SetTrustedCertificateEntry("ca", caEntry); err != nil {
		t.Fatal(err)
	}
	truststorePath = filepath.Join(dir, "truststore.jks")
	writeJKS(t, ts, truststorePath)
	return keystorePath, truststorePath
}

func writeJKS(t *testing.T, ks keystore.KeyStore, path string) {
	t.Helper()
	var buf bytes.Buffer
	if err := ks.Store(&buf, []byte(Password)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// certManagerPKCS12 writes keystore.p12 (key, leaf and the CA as chain, encoded with enc) and
// truststore.p12 (the CA, Modern2023.EncodeTrustStore) to dir.
func certManagerPKCS12(t *testing.T, dir string, enc *pkcs12.Encoder) (keystorePath, truststorePath string) {
	t.Helper()
	client := testKeyPair(t, "client")
	ca := testCert(t, "ca.pem")
	ksData, err := enc.Encode(client.PrivateKey.(crypto.Signer), client.Leaf, []*x509.Certificate{ca}, Password)
	if err != nil {
		t.Fatal(err)
	}
	tsData, err := pkcs12.Modern2023.EncodeTrustStore([]*x509.Certificate{ca}, Password)
	if err != nil {
		t.Fatal(err)
	}
	keystorePath = filepath.Join(dir, "keystore.p12")
	truststorePath = filepath.Join(dir, "truststore.p12")
	if err := os.WriteFile(keystorePath, ksData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(truststorePath, tsData, 0o600); err != nil {
		t.Fatal(err)
	}
	return keystorePath, truststorePath
}

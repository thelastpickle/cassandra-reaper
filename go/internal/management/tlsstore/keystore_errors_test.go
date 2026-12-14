package tlsstore

import (
	"crypto/ecdh"
	"crypto/rand"
	"crypto/x509"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pavlo-v-chernykh/keystore-go/v4"
)

// TestLoadStore_badJKSEntries checks that a JKS whose store password is right but whose entries
// cannot be used fails to load, naming the file and the entry.
func TestLoadStore_badJKSEntries(t *testing.T) {
	client := testKeyPair(t, "client")
	keyDER, err := x509.MarshalPKCS8PrivateKey(client.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	x25519, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	x25519DER, err := x509.MarshalPKCS8PrivateKey(x25519)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	clientChain := []keystore.Certificate{{Type: "X509", Content: client.Certificate[0]}}
	wrongChain := []keystore.Certificate{{Type: "X509", Content: testCert(t, "wrong.pem").Raw}}
	garbage := []byte("not DER")

	keyEntry := func(key []byte, chain []keystore.Certificate, keyPassword string) func(keystore.KeyStore) error {
		return func(ks keystore.KeyStore) error {
			return ks.SetPrivateKeyEntry("certificate", keystore.PrivateKeyEntry{
				CreationTime: now, PrivateKey: key, CertificateChain: chain,
			}, []byte(keyPassword))
		}
	}
	cases := map[string]struct {
		add  func(keystore.KeyStore) error
		want string
	}{
		"key password differs from the store's": {add: keyEntry(keyDER, clientChain, "other"), want: `entry "certificate"`},
		"private key is not PKCS8":              {add: keyEntry(garbage, clientChain, Password), want: `entry "certificate"`},
		"chain certificate is not DER":          {add: keyEntry(keyDER, []keystore.Certificate{{Type: "X509", Content: garbage}}, Password), want: `entry "certificate"`},
		"chain does not match the key":          {add: keyEntry(keyDER, wrongChain, Password), want: "no certificate matches the private key"},
		"key cannot sign":                       {add: keyEntry(x25519DER, clientChain, Password), want: "unsupported private key type *ecdh.PrivateKey"},
		"trusted certificate is not DER": {
			add: func(ks keystore.KeyStore) error {
				return ks.SetTrustedCertificateEntry("ca", keystore.TrustedCertificateEntry{
					CreationTime: now, Certificate: keystore.Certificate{Type: "X509", Content: garbage},
				})
			},
			want: `entry "ca"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ks := keystore.New()
			if err := tc.add(ks); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "store.jks")
			writeJKS(t, ks, path)
			s, err := LoadStore(path, Password)
			if err == nil {
				t.Fatalf("LoadStore = %+v, want an error", s)
			}
			if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %q, want one naming %s and containing %q", err, path, tc.want)
			}
		})
	}
}

func TestClientTLSConfig_missingStores(t *testing.T) {
	dir := t.TempDir()
	missingKeystore := filepath.Join(dir, "missing-keystore.jks")
	cases := map[string]struct {
		s    Settings
		want string
	}{
		"truststore loads, keystore missing": {
			s:    Settings{Keystore: missingKeystore, Truststore: keystoreTestdata("truststore.jks")},
			want: missingKeystore,
		},
		"no global truststore": {
			s:    Settings{Keystore: keystoreTestdata("keystore.jks")},
			want: "no global truststore.jks path configured",
		},
		"no global keystore": {
			s:    Settings{TruststoresDir: dir, Truststore: keystoreTestdata("truststore.jks")},
			want: "no global keystore.jks path configured",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg, err := ClientTLSConfig(tc.s, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ClientTLSConfig = %v, %v; want an error containing %q", cfg, err, tc.want)
			}
		})
	}
}

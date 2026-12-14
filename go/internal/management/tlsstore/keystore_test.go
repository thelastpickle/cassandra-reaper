package tlsstore

import (
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"software.sslmate.com/src/go-pkcs12"
)

func TestLoadStore(t *testing.T) {
	ca := testCert(t, "ca.pem")
	client := testCert(t, "client.pem")

	cmDir := t.TempDir()
	cmJKSKeystore, cmJKSTruststore := certManagerJKS(t, cmDir)
	modernDir, legacyDir := t.TempDir(), t.TempDir()
	cmModernKeystore, cmModernTruststore := certManagerPKCS12(t, modernDir, pkcs12.Modern2023)
	cmLegacyKeystore, _ := certManagerPKCS12(t, legacyDir, pkcs12.LegacyRC2)

	keystores := map[string]string{
		"keytool JKS":                keystoreTestdata("keystore.jks"),
		"keytool PKCS12":             keystoreTestdata("keystore.p12"),
		"cert-manager JKS":           cmJKSKeystore,
		"cert-manager PKCS12 modern": cmModernKeystore,
		"cert-manager PKCS12 legacy": cmLegacyKeystore,
	}
	for name, path := range keystores {
		t.Run("keystore/"+name, func(t *testing.T) {
			s, err := LoadStore(path, Password)
			if err != nil {
				t.Fatal(err)
			}
			if len(s.Certificates) != 1 {
				t.Fatalf("got %d certificates, want 1", len(s.Certificates))
			}
			c := s.Certificates[0]
			if c.PrivateKey == nil || c.Leaf == nil || !c.Leaf.Equal(client) {
				t.Fatalf("certificate = %+v, want the client key pair", c)
			}
			if !contains(s.Trusted, client) {
				t.Error("Trusted lacks the key entry's chain[0] (the client cert)")
			}
			if !contains(s.Trusted, ca) {
				t.Error("Trusted lacks the CA")
			}
		})
	}

	truststores := map[string]string{
		"keytool JKS":                keystoreTestdata("truststore.jks"),
		"keytool PKCS12":             keystoreTestdata("truststore.p12"),
		"cert-manager JKS":           cmJKSTruststore,
		"cert-manager PKCS12 modern": cmModernTruststore,
	}
	for name, path := range truststores {
		t.Run("truststore/"+name, func(t *testing.T) {
			s, err := LoadStore(path, Password)
			if err != nil {
				t.Fatal(err)
			}
			if len(s.Certificates) != 0 {
				t.Errorf("got %d certificates, want 0", len(s.Certificates))
			}
			if len(s.Trusted) != 1 || !s.Trusted[0].Equal(ca) {
				t.Errorf("Trusted = %d certs, want only the CA", len(s.Trusted))
			}
		})
	}

	dir := t.TempDir()
	jks, _ := os.ReadFile(keystoreTestdata("keystore.jks"))
	p12, _ := os.ReadFile(keystoreTestdata("keystore.p12"))
	bad := map[string]struct {
		path, password string
		data           []byte
		want           string
	}{
		"JKS wrong password":    {password: "wrong", data: jks},
		"PKCS12 wrong password": {password: "wrong", data: p12},
		"JKS truncated":         {data: jks[:len(jks)/2]},
		"PKCS12 truncated":      {data: p12[:len(p12)/2]},
		"random bytes":          {data: []byte("this is not a keystore at all")},
		"empty":                 {data: []byte{}},
		"JCEKS":                 {data: append([]byte{0xCE, 0xCE, 0xCE, 0xCE}, jks[4:]...), want: "JCEKS keystores are not supported"},
		"missing":               {},
	}
	for name, tc := range bad {
		t.Run("error/"+name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(name, " ", "_"))
			if tc.data != nil {
				if err := os.WriteFile(path, tc.data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			pw := tc.password
			if pw == "" {
				pw = Password
			}
			s, err := LoadStore(path, pw)
			if err == nil {
				t.Fatalf("LoadStore = %+v, want an error", s)
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error %q does not name %s", err, path)
			}
			if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func keystoreTestdata(name string) string { return filepath.Join("testdata", name) }

func contains(certs []*x509.Certificate, c *x509.Certificate) bool {
	for _, x := range certs {
		if x.Equal(c) {
			return true
		}
	}
	return false
}

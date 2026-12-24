package tlsstore

import (
	"bytes"
	"crypto/x509"
	"encoding/asn1"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"software.sslmate.com/src/go-pkcs12"
)

// connectorTestdata is a store built for the server connector tests (CFG-08).
func connectorTestdata(name string) string {
	return filepath.Join("..", "..", "api", "testdata", "connectors", name)
}

// The JDK reports JKS aliases and PKCS12 friendly names lower-cased (keytool -list shows
// "server-upper" for upper-alias.p12's "Server-Upper").
func TestLoadStore_Aliases(t *testing.T) {
	cmModern, _ := certManagerPKCS12(t, t.TempDir(), pkcs12.Modern2023)
	cases := map[string]struct {
		path string
		want []string
	}{
		"keytool JKS":            {keystoreTestdata("keystore.jks"), []string{"client"}},
		"keytool PKCS12":         {keystoreTestdata("keystore.p12"), []string{"client"}},
		"JKS two keys":           {connectorTestdata("two-keys.jks"), []string{"server", "wrong"}},
		"JKS key order":          {connectorTestdata("key-order1.jks"), []string{"alpha", "key1"}},
		"PKCS12 one key":         {connectorTestdata("server.p12"), []string{"server"}},
		"PKCS12 with trusted ca": {connectorTestdata("server-ca.p12"), []string{"server"}},
		"openssl mixed case":     {connectorTestdata("upper-alias.p12"), []string{"server-upper"}},
		"no friendly name":       {cmModern, []string{""}},
		"truststore":             {keystoreTestdata("truststore.jks"), nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := LoadStore(tc.path, Password)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(s.Aliases, tc.want) {
				t.Errorf("Aliases = %q, want %q", s.Aliases, tc.want)
			}
			if len(s.Aliases) != len(s.Certificates) {
				t.Errorf("%d aliases for %d certificates", len(s.Aliases), len(s.Certificates))
			}
		})
	}
}

func TestLoadStore_AliasesMatchCertificates(t *testing.T) {
	s, err := LoadStore(connectorTestdata("two-keys.jks"), Password)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"127.0.0.1", "wrong.example"} {
		if got := s.Certificates[i].Leaf.Subject.CommonName; got != want {
			t.Errorf("Certificates[%d] (%s) is CN=%s, want %s", i, s.Aliases[i], got, want)
		}
	}
}

// Java's KeyStore.load(in, null): a JKS store is read without its integrity check and trusts
// its certificates; a keytool PKCS12 store's certificates are encrypted, so it trusts nothing
// (captured: need-truststore-no-password, need-p12-truststore-no-password).
func TestLoadStore_noPassword(t *testing.T) {
	ca := testCert(t, "ca.pem")
	client := testCert(t, "client.pem")
	cases := map[string]struct {
		path    string
		trusted []*x509.Certificate
	}{
		"JKS truststore":   {keystoreTestdata("truststore.jks"), []*x509.Certificate{ca}},
		"JKS keystore":     {keystoreTestdata("keystore.jks"), []*x509.Certificate{ca, client}},
		"PKCS12 keystore":  {keystoreTestdata("keystore.p12"), nil},
		"PKCS12 trusstore": {keystoreTestdata("truststore.p12"), nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := LoadStore(tc.path, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(s.Certificates) != 0 || len(s.Aliases) != 0 {
				t.Errorf("got %d keys, want none without a password", len(s.Certificates))
			}
			if len(s.Trusted) != len(tc.trusted) {
				t.Fatalf("Trusted = %d certificates, want %d", len(s.Trusted), len(tc.trusted))
			}
			for _, c := range tc.trusted {
				if !contains(s.Trusted, c) {
					t.Errorf("Trusted lacks %s", c.Subject)
				}
			}
		})
	}
	t.Run("JKS truncated", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "truncated.jks")
		writeTruncated(t, keystoreTestdata("truststore.jks"), path)
		if _, err := LoadStore(path, ""); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("err = %v, want one naming %s", err, path)
		}
	})
}

func writeTruncated(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data[:len(data)/2], 0o600); err != nil {
		t.Fatal(err)
	}
}

// Deviation: go-pkcs12 decodes one key per PKCS12 file; Java serves several.
func TestLoadStore_pkcs12SeveralKeys(t *testing.T) {
	path := connectorTestdata("two-keys.p12")
	_, err := LoadStore(path, Password)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "PKCS12 key stores holding several keys are not supported") {
		t.Errorf("err = %v", err)
	}
}

// emptyChainJKS is a JKS store with one key entry and no certificate chain (and a wrong digest,
// which a password-less load does not check).
func emptyChainJKS() []byte {
	var b bytes.Buffer
	w32 := func(v uint32) { _ = binary.Write(&b, binary.BigEndian, v) }
	w32(0xFEEDFEED)
	w32(2) // version
	w32(1) // entries
	w32(1) // private key entry
	_ = binary.Write(&b, binary.BigEndian, uint16(1))
	b.WriteString("k")
	_ = binary.Write(&b, binary.BigEndian, uint64(0)) // timestamp
	w32(1)
	b.WriteByte(0) // encrypted key
	w32(0)         // chain length
	b.Write(make([]byte, 20))
	return b.Bytes()
}

func TestLoadStore_noPasswordEmptyChain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty-chain.jks")
	if err := os.WriteFile(path, emptyChainJKS(), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := LoadStore(path, "")
	if err == nil {
		t.Fatalf("LoadStore = %+v, want an error", s)
	}
	if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), `entry "k": no certificate chain`) {
		t.Errorf("err = %v", err)
	}
}

func TestPKCS12KeyAliases_unreadable(t *testing.T) {
	signed, err := asn1.Marshal(p12PFX{Version: 3, AuthSafe: p12ContentInfo{ContentType: asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 7, 2}}})
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"signedData": signed, "garbage": []byte("nope")} {
		if got := pkcs12KeyAliases(data); got != nil {
			t.Errorf("%s: %q, want nil", name, got)
		}
	}
}

func TestFriendlyName(t *testing.T) {
	attr := func(tag int, value []byte) []p12BagAttribute {
		v, err := asn1.Marshal(asn1.RawValue{Tag: tag, Bytes: value})
		if err != nil {
			t.Fatal(err)
		}
		return []p12BagAttribute{
			{ID: asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 21}, Values: asn1.RawValue{Bytes: v}}, // localKeyId: skipped
			{ID: oidFriendlyName, Values: asn1.RawValue{Bytes: v}},
		}
	}
	cases := map[string]struct {
		attrs []p12BagAttribute
		want  string
	}{
		"BMPString":  {attr(asn1.TagBMPString, []byte{0, 'K', 0, 'e', 0, 'Y'}), "key"},
		"UTF8String": {attr(asn1.TagUTF8String, []byte("key")), ""},
		"odd length": {attr(asn1.TagBMPString, []byte{0, 'k', 0}), ""},
		"unreadable": {[]p12BagAttribute{{ID: oidFriendlyName, Values: asn1.RawValue{Bytes: []byte{0xff}}}}, ""},
		"none":       {nil, ""},
	}
	for name, tc := range cases {
		if got := friendlyName(tc.attrs); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

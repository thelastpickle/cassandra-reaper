package tlsstore

// Parity: Java opens every store with KeyStore.getInstance(KeyStore.getDefaultType()) (PKCS12 on
// Java 17, with JKS auto-detection) and the fixed password KEYSTORE_PASSWORD for the store and
// the keys. LoadStore detects JKS or PKCS12 by magic bytes, and builds the client certificates a
// KeyManagerFactory would offer and the trust set a TrustManagerFactory would use.

import (
	"bytes"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"github.com/pavlo-v-chernykh/keystore-go/v4"
	"software.sslmate.com/src/go-pkcs12"
)

// Password opens every keystore and truststore and every key in them.
//
// Java: HttpManagementConnectionFactory.KEYSTORE_PASSWORD
const Password = "changeit"

// Store component names, appended to "<cluster>-" in the truststores dir.
//
// Java: HttpManagementConnectionFactory.KEYSTORE_COMPONENT_NAME, TRUSTSTORE_COMPONENT_NAME
const (
	KeystoreComponent   = "keystore.jks"
	TruststoreComponent = "truststore.jks"
)

// Store is the content of a keystore or truststore.
type Store struct {
	// Certificates holds one entry per private-key entry, in alias order, with Leaf set.
	Certificates []tls.Certificate
	// Aliases are the aliases of Certificates, index for index, lower-cased as the JDK reports
	// them (a PKCS12 key without a friendly name has "").
	Aliases []string
	// Trusted holds every trusted-certificate entry plus chain[0] of every private-key entry,
	// the set the JDK's TrustManagerFactory trusts.
	Trusted []*x509.Certificate
}

var (
	magicJKS   = []byte{0xFE, 0xED, 0xFE, 0xED}
	magicJCEKS = []byte{0xCE, 0xCE, 0xCE, 0xCE}
)

// LoadStore reads the JKS or PKCS12 store at path. Errors name the path.
//
// An empty password reads the store as Java's KeyStore.load(in, null) does: a JKS store without
// its integrity check, keeping its certificates and none of its keys; a PKCS12 store as one
// with no entries, since keytool encrypts PKCS12 certificates (Go Reaper reads no unencrypted
// certificate bags then; Java would).
//
// Java: HttpManagementConnectionFactory.getTrustManagers, createSslContext (KeyStore.load)
func LoadStore(path, password string) (*Store, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: a store path from the configuration, or one ComponentPath builds from a symbolic cluster name, which has no slash
	if err != nil {
		return nil, fmt.Errorf("read keystore %s: %w", path, err)
	}
	var s *Store
	switch {
	case bytes.HasPrefix(data, magicJKS) && password == "":
		s, err = loadJKSWithoutPassword(data)
	case bytes.HasPrefix(data, magicJKS):
		s, err = loadJKS(data, password)
	case bytes.HasPrefix(data, magicJCEKS):
		err = errors.New("JCEKS keystores are not supported")
	case len(data) > 0 && data[0] == 0x30 && password == "":
		s = &Store{}
	case len(data) > 0 && data[0] == 0x30:
		s, err = loadPKCS12(data, password)
	default:
		err = errors.New("not a JKS or PKCS12 keystore")
	}
	if err != nil {
		return nil, fmt.Errorf("load keystore %s: %w", path, err)
	}
	return s, nil
}

func loadJKS(data []byte, password string) (*Store, error) {
	ks := keystore.New(keystore.WithOrderedAliases())
	if err := ks.Load(bytes.NewReader(data), []byte(password)); err != nil {
		return nil, err
	}
	s := &Store{}
	for _, alias := range ks.Aliases() {
		switch {
		case ks.IsPrivateKeyEntry(alias):
			e, err := ks.GetPrivateKeyEntry(alias, []byte(password))
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			key, err := x509.ParsePKCS8PrivateKey(e.PrivateKey)
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			chain := make([]*x509.Certificate, 0, len(e.CertificateChain))
			for _, c := range e.CertificateChain {
				cert, err := x509.ParseCertificate(c.Content)
				if err != nil {
					return nil, fmt.Errorf("entry %q: %w", alias, err)
				}
				chain = append(chain, cert)
			}
			tc, err := keyPair(key, chain)
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			s.Certificates = append(s.Certificates, tc)
			s.Aliases = append(s.Aliases, alias)
			s.Trusted = append(s.Trusted, tc.Leaf)
		case ks.IsTrustedCertificateEntry(alias):
			e, err := ks.GetTrustedCertificateEntry(alias)
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			cert, err := x509.ParseCertificate(e.Certificate.Content)
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			s.Trusted = append(s.Trusted, cert)
		}
	}
	return s, nil
}

// errJKSDigest is keystore-go's error for a JKS digest that does not match the password. Load
// has read every entry by then.
const errJKSDigest = "got invalid digest"

// loadJKSWithoutPassword reads a JKS store as KeyStore.load(in, null): no integrity check, so
// only the certificates (trusted entries and every key entry's chain[0]), never the keys.
func loadJKSWithoutPassword(data []byte) (*Store, error) {
	ks := keystore.New(keystore.WithOrderedAliases())
	if err := ks.Load(bytes.NewReader(data), nil); err != nil && err.Error() != errJKSDigest {
		return nil, err
	}
	s := &Store{}
	for _, alias := range ks.Aliases() {
		var der []byte
		switch {
		case ks.IsPrivateKeyEntry(alias):
			chain, err := ks.GetPrivateKeyEntryCertificateChain(alias)
			if err != nil || len(chain) == 0 {
				return nil, fmt.Errorf("entry %q: no certificate chain", alias)
			}
			der = chain[0].Content
		case ks.IsTrustedCertificateEntry(alias):
			e, err := ks.GetTrustedCertificateEntry(alias)
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", alias, err)
			}
			der = e.Certificate.Content
		default:
			continue
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, fmt.Errorf("entry %q: %w", alias, err)
		}
		s.Trusted = append(s.Trusted, cert)
	}
	return s, nil
}

// loadPKCS12 reads a certificate-only store (Java trust anchors) with DecodeTrustStore, and a
// store holding a key with DecodeChain. go-pkcs12 exposes no bag attributes for the latter, so
// every certificate in a store with a key is trusted, not only chain[0] and the trusted entries
// as in Java; and such a store must hold exactly one key.
func loadPKCS12(data []byte, password string) (*Store, error) {
	if certs, err := pkcs12.DecodeTrustStore(data, password); err == nil {
		return &Store{Trusted: certs}, nil
	}
	aliases := pkcs12KeyAliases(data)
	if len(aliases) > 1 {
		return nil, errors.New("PKCS12 key stores holding several keys are not supported")
	}
	key, leaf, others, err := pkcs12.DecodeChain(data, password)
	if err != nil {
		return nil, err
	}
	all := append([]*x509.Certificate{leaf}, others...)
	tc, err := keyPair(key, all)
	if err != nil {
		return nil, err
	}
	alias := ""
	if len(aliases) == 1 {
		alias = aliases[0]
	}
	return &Store{Certificates: []tls.Certificate{tc}, Aliases: []string{alias}, Trusted: all}, nil
}

// keyPair builds a tls.Certificate from key and certs: the leaf is the certificate whose public
// key matches key (the first one in a JKS chain; any one in a PKCS12 file, whose bag order is not
// fixed), followed by the others in order.
func keyPair(key any, certs []*x509.Certificate) (tls.Certificate, error) {
	signer, ok := key.(crypto.Signer)
	if !ok {
		return tls.Certificate{}, fmt.Errorf("unsupported private key type %T", key)
	}
	leafIdx := -1
	for i, c := range certs {
		if pub, ok := c.PublicKey.(interface{ Equal(crypto.PublicKey) bool }); ok && pub.Equal(signer.Public()) {
			leafIdx = i
			break
		}
	}
	if leafIdx < 0 {
		return tls.Certificate{}, errors.New("no certificate matches the private key")
	}
	tc := tls.Certificate{PrivateKey: key, Leaf: certs[leafIdx]}
	tc.Certificate = append(tc.Certificate, certs[leafIdx].Raw)
	for i, c := range certs {
		if i != leafIdx {
			tc.Certificate = append(tc.Certificate, c.Raw)
		}
	}
	return tc, nil
}

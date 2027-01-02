package tlsstore

// Parity: ClientTLSConfig is the SSLContext and OkHttp settings Java builds per node in
// connectImpl: the client key from the keystore, trust from the truststore, chain verified, host
// name not verified. It loads the stores on every call, so a call after a change (see Watcher)
// sees the new files, as Java's new SSLContext does.
//
// Deviations: an empty trust set and a keystore without a key are errors here; Java accepts both
// and every handshake fails later.

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
)

// ClientTLSConfig returns the TLS config for Management API connections to a node of
// clusterName, or nil, nil when s.UseTLS() is false (plain http).
//
// Java: HttpManagementConnectionFactory.connectImpl, getTrustManagers, createSslContext
func ClientTLSConfig(s Settings, clusterName string) (*tls.Config, error) {
	if !s.UseTLS() {
		return nil, nil
	}
	truststorePath, err := s.ComponentPath(clusterName, TruststoreComponent)
	if err != nil {
		return nil, err
	}
	keystorePath, err := s.ComponentPath(clusterName, KeystoreComponent)
	if err != nil {
		return nil, err
	}

	ts, err := LoadStore(truststorePath, Password)
	if err != nil {
		return nil, err
	}
	if len(ts.Trusted) == 0 {
		return nil, fmt.Errorf("no trusted certificates in %s", truststorePath)
	}
	roots := x509.NewCertPool()
	for _, c := range ts.Trusted {
		roots.AddCert(c)
	}

	ks, err := LoadStore(keystorePath, Password)
	if err != nil {
		return nil, err
	}
	if len(ks.Certificates) == 0 {
		return nil, fmt.Errorf("no private key in %s", keystorePath)
	}

	return &tls.Config{
		Certificates: ks.Certificates,
		// Java: hostnameVerifier((hostname, session) -> true)
		// Go cannot skip only the host name check, so the built-in verification is off and
		// VerifyConnection checks the chain against the truststore without a DNS name.
		InsecureSkipVerify: true, //nolint:gosec // chain verified in VerifyConnection
		VerifyConnection:   VerifyServerChain(roots),
	}, nil
}

// VerifyServerChain returns a tls.Config.VerifyConnection that checks the server's certificate
// chain against roots (nil: the system's CAs) and not its host name.
func VerifyServerChain(roots *x509.CertPool) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("tls: server sent no certificate")
		}
		intermediates := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			intermediates.AddCert(c)
		}
		_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		return err
	}
}

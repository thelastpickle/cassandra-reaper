package cassandra

// Java (JDK 17)                                                  | Go member         | Notes
// SSLContext.getDefault (dropwizard-cassandra's ssl type jdk)    | TLSFromJavaOpts   | Loaded once, before the sessions are built. Java master's type jdk fails to start: it names JdkSslHandlerFactory as the driver's SslEngineFactory, which it is not. The stores were compared with type default and no paths, which uses the same context.
// TrustStoreManager.TrustStoreDescriptor.createInstance          | trustRoots        | No trustStore: the system's CAs (the JDK: its own cacerts). Deviations: a trustStore that cannot be read is refused (the JDK falls back to its CAs in silence), and so is one without certificates (the JDK fails every handshake then); trustStorePassword without a trustStore is not read.
// SSLContextImpl.DefaultManagersHolder.getKeyManagers            | clientCertificates | A keyStore without a password fails, one without a key gives no client certificate, as in the JDK.
// KeyStore.getInstance(type)                                     | checkStoreType    | JKS and PKCS12 read either format, as the JDK's dual-format stores do. Deviation: other types and NONE are refused.
// javax.net.ssl.trustStoreProvider, keyStoreProvider             | dropped: JAVA_OPTS's warning names them |
// hostname verification                                          | dropped           | Never checked (spec decision; Java's type default checks it unless hostValidation is false); the chain always is.

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore"
)

// TLSFromJavaOpts returns the client TLS configuration that the -Djavax.net.ssl flags of
// JAVA_OPTS describe (config.ParseJavaOpts). Errors name the property and its file, never a
// password.
//
// Java: SSLContext.getDefault
func TLSFromJavaOpts(javaOpts string) (*tls.Config, error) {
	o, _ := config.ParseJavaOpts(javaOpts)
	roots, err := trustRoots(o)
	if err != nil {
		return nil, fmt.Errorf("JAVA_OPTS: javax.net.ssl.trustStore: %w", err)
	}
	certs, err := clientCertificates(o)
	if err != nil {
		return nil, fmt.Errorf("JAVA_OPTS: javax.net.ssl.keyStore: %w", err)
	}
	return &tls.Config{
		Certificates: certs,
		// Only the host name check is off: VerifyConnection checks the chain.
		InsecureSkipVerify: true, //nolint:gosec // chain verified in VerifyConnection
		VerifyConnection:   tlsstore.VerifyServerChain(roots),
	}, nil
}

// trustRoots is the trust set: the trustStore's certificates, or nil for the system's CAs.
func trustRoots(o config.JavaTLSOptions) (*x509.CertPool, error) {
	if o.TrustStore == "" {
		return nil, nil
	}
	store, err := loadStore(o.TrustStore, o.TrustStorePassword, o.TrustStoreType)
	if err != nil {
		return nil, err
	}
	if len(store.Trusted) == 0 {
		hint := ""
		if o.TrustStorePassword == "" {
			hint = " (javax.net.ssl.trustStorePassword is not set, and a PKCS12 store needs it)"
		}
		return nil, fmt.Errorf("no trusted certificates in %s%s", o.TrustStore, hint)
	}
	roots := x509.NewCertPool()
	for _, c := range store.Trusted {
		roots.AddCert(c)
	}
	return roots, nil
}

// clientCertificates are the keyStore's keys with their chains; none without a keyStore.
func clientCertificates(o config.JavaTLSOptions) ([]tls.Certificate, error) {
	if o.KeyStore == "" {
		return nil, nil
	}
	if o.KeyStorePassword == "" {
		return nil, fmt.Errorf("%s needs javax.net.ssl.keyStorePassword", o.KeyStore)
	}
	store, err := loadStore(o.KeyStore, o.KeyStorePassword, o.KeyStoreType)
	if err != nil {
		return nil, err
	}
	return store.Certificates, nil
}

func loadStore(path, password, storeType string) (*tlsstore.Store, error) {
	if path == "NONE" {
		return nil, errors.New("NONE (no store file) is not supported by Go Reaper")
	}
	if err := checkStoreType(storeType); err != nil {
		return nil, err
	}
	return tlsstore.LoadStore(path, password)
}

// checkStoreType refuses a store type other than JKS and PKCS12, in any case; "" is the JDK's
// default, PKCS12.
func checkStoreType(storeType string) error {
	if storeType == "" || strings.EqualFold(storeType, "JKS") || strings.EqualFold(storeType, "PKCS12") {
		return nil
	}
	return fmt.Errorf("store type %q is not supported by Go Reaper, which reads JKS and PKCS12", storeType)
}

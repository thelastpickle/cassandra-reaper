package tlsstore

// Parity: Settings carries the three REAPER_HTTP_MANAGEMENT_* paths. UseTLS is Java's useMtls
// rule and ComponentPath is getTruststoreComponentPath: same naming, no cluster-name
// normalisation, no fallback to the global stores when a per-cluster file is missing.

import (
	"errors"
	"fmt"
	"path/filepath"
)

// Settings are the store locations from config.HTTPManagement: Keystore
// (REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH), Truststore (REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH) and
// TruststoresDir (REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR). "" means unset.
type Settings struct {
	Keystore       string
	Truststore     string
	TruststoresDir string
}

// UseTLS reports whether Management API connections use mutual TLS: a keystore or a
// truststores dir is set. A truststore alone gives plain http, as in Java.
//
// Java: HttpManagementConnectionFactory.connectImpl (useMtls)
func (s Settings) UseTLS() bool {
	return s.Keystore != "" || s.TruststoresDir != ""
}

// ComponentPath returns the absolute path of component (KeystoreComponent or
// TruststoreComponent) for a node of clusterName: <TruststoresDir>/<clusterName>-<component>
// when both are set, otherwise the global Keystore or Truststore. The file may not exist.
// It errors when the global path it needs is unset (Java throws a NullPointerException).
//
// Java: HttpManagementConnectionFactory.getTruststoreComponentPath
func (s Settings) ComponentPath(clusterName, component string) (string, error) {
	var p string
	if clusterName == "" || s.TruststoresDir == "" {
		switch component {
		case TruststoreComponent:
			p = s.Truststore
		case KeystoreComponent:
			p = s.Keystore
		default:
			return "", fmt.Errorf("unknown store component %q", component)
		}
		if p == "" {
			return "", errors.New("no global " + component + " path configured for the Management API")
		}
	} else {
		p = filepath.Join(s.TruststoresDir, fmt.Sprintf("%s-%s", clusterName, component))
	}
	return filepath.Abs(p)
}

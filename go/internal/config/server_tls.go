package config

import "github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"

// httpsKeys are HttpsConnectorFactory's own properties.
var httpsKeys = []string{
	"keyStorePath", "keyStorePassword", "keyStoreType", "keyStoreProvider", "trustStorePath", "trustStorePassword",
	"trustStoreType", "trustStoreProvider", "keyManagerPassword", "needClientAuth", "wantClientAuth", "certAlias",
	"crlPath", "enableCRLDP", "enableOCSP", "maxCertPathLength", "ocspResponderUrl", "jceProvider", "validateCerts",
	"validatePeers", "supportedProtocols", "excludedProtocols", "supportedCipherSuites", "excludedCipherSuites",
	"allowRenegotiation", "endpointIdentificationAlgorithm", "disableSniHostCheck",
}

// httpsFields adds HttpsConnectorFactory's properties to fs (Task 3 binds them).
func httpsFields(_ *decoder, _ *HTTPSConnector, fs fields) {
	for _, k := range httpsKeys {
		fs[k] = func(*yamldoc.Node) {}
	}
}

// checkHTTPS runs HttpsConnectorFactory's validation (Task 3).
func checkHTTPS(_ *decoder, _ *yamldoc.Node, _ *HTTPSConnector) {}

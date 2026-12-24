package api

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore"
)

// connectorTLSConfig is the tls.Config of an https connector, as Dropwizard's
// HttpsConnectorFactory and Jetty's SslContextFactory.Server build it (Jetty 12.1.10, JDK 17;
// captures in testdata/connectors):
//
//   - The stores are read with their own passwords. keyStoreType and trustStoreType are not
//     checked: JDK 17 reads a JKS file as PKCS12 and the reverse (keystore.type.compat), so the
//     format is detected. With no trustStorePath the key store is the trust store; a trust store
//     with no password loads as tlsstore.LoadStore describes.
//   - The served key is chosen per handshake as Jetty and the JDK's SunX509 key manager choose
//     it (keySelector). A key store without a usable key, or a certAlias naming none, starts and
//     fails each handshake, as Java does.
//   - needClientAuth requires a client certificate the trust store vouches for; wantClientAuth
//     asks for one and refuses an untrusted one; needClientAuth wins when both are set.
//   - The TLS versions and the TLS 1.2 cipher suites are HTTPSConnector.TLSVersions and
//     CipherSuites.
//
// Deviation: disableSniHostCheck has nothing to disable. With it false, Jetty answers 400 to a
// request whose Host does not match the served certificate; Go has no such check and serves it.
//
// GoTLSDefaults (Docker mode until CFG-15) keeps the configuration Docker mode has always had.
func connectorTLSConfig(h *config.HTTPSConnector) (*tls.Config, error) {
	if h.GoTLSDefaults {
		return goDefaultsTLSConfig(h)
	}
	ks, err := tlsstore.LoadStore(h.KeyStorePath, h.KeyStorePassword)
	if err != nil {
		return nil, err
	}
	trust := ks
	if h.TrustStorePath != "" {
		if trust, err = tlsstore.LoadStore(h.TrustStorePath, h.TrustStorePassword); err != nil {
			return nil, err
		}
	}
	versions := h.TLSVersions()
	if len(versions) == 0 {
		return nil, fmt.Errorf("https connector with key store %s serves no TLS version", h.KeyStorePath)
	}
	pool := x509.NewCertPool()
	for _, c := range trust.Trusted {
		pool.AddCert(c)
	}
	tc := &tls.Config{
		MinVersion:     versions[0],
		MaxVersion:     versions[len(versions)-1],
		CipherSuites:   h.CipherSuites(),
		ClientCAs:      pool,
		ClientAuth:     tls.NoClientCert,
		GetCertificate: newKeySelector(ks, h.CertAlias, h.KeyStorePath).certificate,
	}
	switch {
	case h.NeedClientAuth:
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	case h.WantClientAuth:
		tc.ClientAuth = tls.VerifyClientCertIfGiven
	}
	return tc, nil
}

// goDefaultsTLSConfig is the https connector configure-server.sh writes, as Docker mode has
// always served it: every key of the key store (crypto/tls picks one by SNI), the trust store's
// certificates as client CAs only when a trust store is given, needClientAuth as
// RequireAndVerifyClientCert, crypto/tls's defaults with TLS 1.2 as the minimum.
func goDefaultsTLSConfig(h *config.HTTPSConnector) (*tls.Config, error) {
	ks, err := tlsstore.LoadStore(h.KeyStorePath, h.KeyStorePassword)
	if err != nil {
		return nil, err
	}
	if len(ks.Certificates) == 0 {
		return nil, fmt.Errorf("no private key in %s", h.KeyStorePath)
	}
	tc := &tls.Config{
		Certificates: ks.Certificates,
		MinVersion:   tls.VersionTLS12,
		ClientAuth:   tls.NoClientCert,
	}
	if h.TrustStorePath != "" {
		ts, err := tlsstore.LoadStore(h.TrustStorePath, h.TrustStorePassword)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		for _, cert := range ts.Trusted {
			pool.AddCert(cert)
		}
		tc.ClientCAs = pool
	}
	if h.NeedClientAuth {
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tc, nil
}

// keyEntry is one key of the key store.
type keyEntry struct {
	alias string
	cert  *tls.Certificate
	x509  *jettyX509 // nil for a CA certificate, which Jetty leaves out of SNI selection
}

// keySelector chooses the served key per handshake:
//
//  1. When Jetty selects by SNI (sni) and the client sends a name: the keys whose certificate
//     matches it (jettyX509.matches), preferring the fewest wildcard names. When none matches
//     but another key's certificate does (one the client cannot use), no key is served.
//  2. Otherwise the JDK's key manager: with certAlias, the key with exactly that alias (aliases
//     are lower-case); without, the first key in java.util.HashMap order of the aliases
//     (SunX509KeyManagerImpl's credentialsMap).
//
// Keys the client cannot use (ClientHelloInfo.SupportsCertificate, without its SNI check) are skipped, where the JDK
// asks for one key type at a time in the client's signature-scheme order.
//
// Java: SslContextFactory.Server.getKeyManagers and sniSelect, SniX509ExtendedKeyManager,
// AliasedX509ExtendedKeyManager, SunX509KeyManagerImpl.
type keySelector struct {
	entries   []keyEntry // in HashMap order
	sni       bool
	certAlias string
	path      string
}

func newKeySelector(ks *tlsstore.Store, certAlias, path string) *keySelector {
	k := &keySelector{certAlias: certAlias, path: path}
	hosts := map[string]bool{}
	wild := false
	for _, i := range javaHashMapOrder(ks.Aliases) {
		e := keyEntry{alias: ks.Aliases[i], cert: &ks.Certificates[i]}
		if leaf := e.cert.Leaf; leaf != nil && !isCertSign(leaf) {
			e.x509 = newJettyX509(leaf)
			for h := range e.x509.hosts {
				hosts[h] = true
			}
			wild = wild || len(e.x509.wilds) > 0
		}
		k.entries = append(k.entries, e)
	}
	// Jetty wraps the key manager for SNI only when a certificate has a wildcard, or the
	// certificates name more than one host, or one host and there are several certificates.
	named := 0
	for _, e := range k.entries {
		if e.x509 != nil {
			named++
		}
	}
	k.sni = wild || len(hosts) > 1 || (len(hosts) == 1 && named > 1)
	return k
}

func (k *keySelector) certificate(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
	// SupportsCertificate also checks the SNI name against the certificate, which Java does not.
	anyName := *chi
	anyName.ServerName = ""
	var usable []keyEntry
	for _, e := range k.entries {
		if anyName.SupportsCertificate(e.cert) == nil {
			usable = append(usable, e)
		}
	}
	if k.sni && chi.ServerName != "" {
		var best *keyEntry
		for i, e := range usable {
			if e.x509 != nil && e.x509.matches(chi.ServerName) && (best == nil || len(e.x509.wilds) < len(best.x509.wilds)) {
				best = &usable[i]
			}
		}
		if best != nil {
			return best.cert, nil
		}
		for _, e := range k.entries {
			if e.x509 != nil && e.x509.matches(chi.ServerName) {
				return nil, fmt.Errorf("no key of %s for SNI %q serves this client", k.path, chi.ServerName)
			}
		}
	}
	for _, e := range usable {
		if k.certAlias == "" || e.alias == k.certAlias {
			return e.cert, nil
		}
	}
	if k.certAlias != "" {
		return nil, fmt.Errorf("no key %q in %s serves this client", k.certAlias, k.path)
	}
	return nil, fmt.Errorf("no key in %s serves this client", k.path)
}

// jettyX509 is Jetty's X509: the names a certificate answers SNI for.
type jettyX509 struct {
	hosts, wilds map[string]bool // lower-case; a "*.d" name is the wildcard d
	addresses    []net.IP
}

// newJettyX509 takes the DNS and IP subject alternative names, and every CN (Jetty adds the CN
// whatever the SANs are).
func newJettyX509(c *x509.Certificate) *jettyX509 {
	x := &jettyX509{hosts: map[string]bool{}, wilds: map[string]bool{}}
	add := func(name string) {
		name = asciiLower(name)
		if d, ok := strings.CutPrefix(name, "*."); ok {
			x.wilds[d] = true
		} else {
			x.hosts[name] = true
		}
	}
	for _, n := range c.DNSNames {
		add(n)
	}
	x.addresses = append(x.addresses, c.IPAddresses...)
	for _, atv := range c.Subject.Names {
		if atv.Type.Equal(oidCommonName) {
			if s, ok := atv.Value.(string); ok {
				add(s)
			}
		}
	}
	return x
}

var oidCommonName = asn1.ObjectIdentifier{2, 5, 4, 3}

// Jetty's X509 IPV4_REGEXP and IPV6_REGEXP (the latter's lookahead "(?=.*:.*:)" is a check for two
// colons).
var (
	ipv4Like = regexp.MustCompile(`^([0-9]{1,3})(\.[0-9]{1,3}){3}$`)
	ipv6Like = regexp.MustCompile(`^([0-9a-fA-F:\[\]]+)(:([0-9]{1,3})(\.[0-9]{1,3}){3})?$`)
)

// matches is X509.matches: a host name, a wildcard's subdomain or the wildcard's domain itself,
// or an IP address.
func (x *jettyX509) matches(host string) bool {
	host = asciiLower(host)
	if x.hosts[host] || x.wilds[host] {
		return true
	}
	if dot := strings.IndexByte(host, '.'); dot >= 0 && x.wilds[host[dot+1:]] {
		return true
	}
	if ipv4Like.MatchString(host) || (strings.Count(host, ":") >= 2 && ipv6Like.MatchString(host)) {
		ip := net.ParseIP(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
		return ip != nil && slices.ContainsFunc(x.addresses, ip.Equal)
	}
	return false
}

// isCertSign is X509.isCertSign: the keyCertSign key usage.
func isCertSign(c *x509.Certificate) bool { return c.KeyUsage&x509.KeyUsageCertSign != 0 }

// asciiLower is Jetty's StringUtil.asciiToLowerCase.
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

// javaHashMapOrder is the order in which a java.util.HashMap, filled with keys in order,
// iterates them: by bucket of the spread String.hashCode in a table grown as HashMap grows it
// (16, doubled past a 0.75 load), keys in one bucket in insertion order. It returns indexes into
// keys. (HashMap turns a bucket of 8 or more into a tree; key stores do not get there.)
func javaHashMapOrder(keys []string) []int {
	size := uint32(16)
	for uint64(len(keys)) > uint64(size)*3/4 {
		size *= 2
	}
	bucket := func(s string) uint32 {
		var h int32
		for _, u := range utf16.Encode([]rune(s)) {
			h = 31*h + int32(u)
		}
		x := uint32(h)
		return (x ^ x>>16) & (size - 1)
	}
	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return int(bucket(keys[a])) - int(bucket(keys[b])) })
	return order
}

package config

import (
	"crypto/tls"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// HttpsConnectorFactory's keys, and JSSE's protocol and cipher-suite names as Go serves them.
//
// Jetty reads supportedProtocols, excludedProtocols, supportedCipherSuites and
// excludedCipherSuites as regular expressions matched against the whole name ("SSL.*",
// "TLSv1\\.1"; a plain name such as "TLSv1.2" matches itself). What Java serves is then what
// the JVM enables: on Java 17, TLSv1.2 and TLSv1.3, without RC4 or 3DES suites
// (jdk.tls.disabledAlgorithms). Go Reaper resolves the lists the same way over the names Go
// knows:
//
//   - Protocols: TLSv1.2 and TLSv1.3. An entry that matches neither (TLSv1, TLSv1.1, SSLv3, an
//     unknown name) is refused by name: Java 17 would not serve it either, so the file asks for
//     something neither can give. Lists that leave no protocol are refused.
//   - Cipher suites: every suite tls.CipherSuites and tls.InsecureCipherSuites name (IANA names,
//     which JSSE uses; JSSE's SSL_ aliases too), except RC4 and 3DES. An entry that matches none is
//     refused by name (TLS_DHE_* suites, which Go does not implement, among them). With
//     excludedCipherSuites absent, Jetty's own default exclusions apply.
//   - TLS 1.3 suites: Go always enables all three when TLS 1.3 is on and cannot be told
//     otherwise. Listing all of them, or none, is what Java serves by default; listing or
//     excluding only some is accepted with a warning (Go still offers the others, all strong).
//     When the suites leave no TLS 1.3 suite, Java cannot negotiate TLS 1.3: TLSVersions leaves
//     it out. When they leave no TLS 1.2 suite, TLSVersions leaves TLS 1.2 out.

// tlsVersion maps a JSSE protocol name Go Reaper serves to its crypto/tls version.
func tlsVersion(jsse string) (uint16, bool) {
	switch jsse {
	case "TLSv1.2":
		return tls.VersionTLS12, true
	case "TLSv1.3":
		return tls.VersionTLS13, true
	}
	return 0, false
}

// goSuites are every cipher suite crypto/tls knows, by IANA name.
var goSuites = func() map[string]*tls.CipherSuite {
	m := map[string]*tls.CipherSuite{}
	for _, s := range append(tls.CipherSuites(), tls.InsecureCipherSuites()...) {
		m[s.Name] = s
	}
	return m
}()

// goSuiteNames are goSuites' names, sorted.
var goSuiteNames = func() []string {
	names := make([]string, 0, len(goSuites))
	for n := range goSuites {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}()

// tlsCipherSuite maps a JSSE cipher-suite name (the IANA name, or its SSL_ alias) to the
// crypto/tls ID.
func tlsCipherSuite(jsse string) (uint16, bool) {
	if s, ok := goSuites[jsse]; ok {
		return s.ID, true
	}
	if rest, ok := strings.CutPrefix(jsse, "SSL_"); ok {
		if s, ok := goSuites["TLS_"+rest]; ok {
			return s.ID, true
		}
	}
	return 0, false
}

// servableSuite: Java 17 disables RC4 and 3DES suites; Go Reaper serves neither.
func servableSuite(name string) bool {
	return !strings.Contains(name, "_RC4_") && !strings.Contains(name, "_3DES_")
}

// tls13Suite: a suite only TLS 1.3 uses.
func tls13Suite(name string) bool {
	s := goSuites[name]
	return s != nil && slices.Equal(s.SupportedVersions, []uint16{tls.VersionTLS13})
}

// jettyCipherExcludes are SslContextFactory's default exclusions, used when excludedCipherSuites
// is absent (Jetty 12.1.10).
var jettyCipherExcludes = []string{`^.*_(MD5|SHA|SHA1)$`, `^TLS_RSA_.*$`, `^SSL_.*$`, `^.*_NULL_.*$`, `^.*_anon_.*$`}

// defaultExcludedProtocols is HttpsConnectorFactory.excludedProtocols' initializer.
var defaultExcludedProtocols = []string{"SSL.*", "TLSv1", `TLSv1\.1`}

// jettyPattern compiles a Jetty include or exclude entry: a regular expression on the whole name.
func jettyPattern(entry string) (*regexp.Regexp, error) {
	return regexp.Compile(`^(?:` + entry + `)$`)
}

// tlsProblem is a list entry (index >= 0) or a whole list (index -1) Go Reaper cannot honour.
type tlsProblem struct {
	key     string
	index   int
	message string
	warn    bool
}

// tlsResolution is what a connector serves.
type tlsResolution struct {
	versions []uint16
	suites   []uint16 // TLS 1.0–1.2 suites, in crypto/tls's order
	problems []tlsProblem
}

// TLSVersions are the TLS versions the connector serves, lowest first.
func (h *HTTPSConnector) TLSVersions() []uint16 { return resolveTLS(h).versions }

// CipherSuites are the TLS 1.2 cipher suites the connector serves (TLS 1.3's are not
// configurable in Go), for tls.Config.CipherSuites.
func (h *HTTPSConnector) CipherSuites() []uint16 { return resolveTLS(h).suites }

// matchAny reports whether name matches one of patterns; bad patterns match nothing.
func matchAny(patterns []*regexp.Regexp, name string) bool {
	return slices.ContainsFunc(patterns, func(p *regexp.Regexp) bool { return p != nil && p.MatchString(name) })
}

// compileList compiles a list's entries, recording an entry Go's regexp cannot read.
func compileList(r *tlsResolution, key string, entries []string) []*regexp.Regexp {
	out := make([]*regexp.Regexp, len(entries))
	for i, e := range entries {
		p, err := jettyPattern(e)
		if err != nil {
			r.problems = append(r.problems, tlsProblem{key: key, index: i, message: strconv.Quote(e) +
				" is not a pattern Go Reaper can read (Jetty reads these entries as regular expressions)"})
			continue
		}
		out[i] = p
	}
	return out
}

func resolveTLS(h *HTTPSConnector) tlsResolution {
	var r tlsResolution
	protocols := resolveProtocols(&r, h)
	excS, tls13 := resolveSuites(&r, h)
	if protocols["TLSv1.2"] && len(r.suites) > 0 {
		r.versions = append(r.versions, tls.VersionTLS12)
	}
	if protocols["TLSv1.3"] && tls13 > 0 {
		r.versions = append(r.versions, tls.VersionTLS13)
		if tls13 < tls13Total() {
			key := "supportedCipherSuites"
			if len(h.SupportedCipherSuites) == 0 || h.ExcludedCipherSuites != nil && tls13Excluded(excS) {
				key = "excludedCipherSuites"
			}
			r.problems = append(r.problems, tlsProblem{key: key, index: -1, warn: true,
				message: "Go enables every TLS 1.3 cipher suite with TLS 1.3, not only the ones listed"})
		}
	}
	if len(r.versions) == 0 && len(r.problems) == 0 {
		r.problems = append(r.problems, tlsProblem{key: emptyKey(h, protocols), index: -1,
			message: "leaves no protocol and cipher suite Go Reaper can serve together (TLSv1.2 or TLSv1.3); Java would serve no TLS either"})
	}
	return r
}

// servedProtocols are the protocols Go Reaper serves, as Java 17 does.
var servedProtocols = []string{"TLSv1.2", "TLSv1.3"}

// resolveProtocols returns which served protocols the lists leave on, recording entries that
// reach none.
func resolveProtocols(r *tlsResolution, h *HTTPSConnector) map[string]bool {
	incP := compileList(r, "supportedProtocols", h.SupportedProtocols)
	excP := compileList(r, "excludedProtocols", h.ExcludedProtocols)
	for i, p := range incP {
		if p != nil && !slices.ContainsFunc(servedProtocols, p.MatchString) {
			r.problems = append(r.problems, tlsProblem{key: "supportedProtocols", index: i, message: "protocol " +
				strconv.Quote(h.SupportedProtocols[i]) + " is not supported by Go Reaper, which serves TLSv1.2 and TLSv1.3 (as Java 17 does)"})
		}
	}
	on := map[string]bool{}
	for _, v := range servedProtocols {
		on[v] = (len(h.SupportedProtocols) == 0 || matchAny(incP, v)) && !matchAny(excP, v)
	}
	return on
}

// matchSuite reports whether a pattern list matches a suite by its IANA name or SSL_ alias.
func matchSuite(patterns []*regexp.Regexp, name string) bool {
	return matchAny(patterns, name) || matchAny(patterns, "SSL_"+strings.TrimPrefix(name, "TLS_"))
}

// resolveSuites fills r.suites with the TLS 1.2 suites left on, records entries that match no
// suite Go serves, and returns the compiled exclusions and how many TLS 1.3 suites are left.
func resolveSuites(r *tlsResolution, h *HTTPSConnector) ([]*regexp.Regexp, int) {
	incS := compileList(r, "supportedCipherSuites", h.SupportedCipherSuites)
	excList := h.ExcludedCipherSuites
	if excList == nil {
		excList = jettyCipherExcludes
	}
	excS := compileList(r, "excludedCipherSuites", excList)
	for i, p := range incS {
		one := []*regexp.Regexp{p}
		if p != nil && !slices.ContainsFunc(goSuiteNames, func(n string) bool { return servableSuite(n) && matchSuite(one, n) }) {
			r.problems = append(r.problems, tlsProblem{key: "supportedCipherSuites", index: i, message: "cipher suite " +
				strconv.Quote(h.SupportedCipherSuites[i]) + " is not supported by Go Reaper (Go has no such suite, or it is an RC4 or 3DES " +
				"suite, which Java 17 disables too)"})
		}
	}
	tls13 := 0
	for _, n := range goSuiteNames {
		in := len(h.SupportedCipherSuites) == 0 || matchSuite(incS, n)
		switch {
		case !servableSuite(n) || !in || matchAny(excS, n):
		case tls13Suite(n):
			tls13++
		default:
			r.suites = append(r.suites, goSuites[n].ID)
		}
	}
	slices.SortFunc(r.suites, func(a, b uint16) int { return suiteOrder(a) - suiteOrder(b) })
	return excS, tls13
}

// tls13Total is how many TLS 1.3 suites Go has.
func tls13Total() int {
	n := 0
	for _, name := range goSuiteNames {
		if tls13Suite(name) {
			n++
		}
	}
	return n
}

// emptyKey is the list to blame when nothing is left to serve.
func emptyKey(h *HTTPSConnector, protocols map[string]bool) string {
	switch {
	case !protocols["TLSv1.2"] && !protocols["TLSv1.3"]:
		if len(h.SupportedProtocols) > 0 && len(h.ExcludedProtocols) == 0 {
			return "supportedProtocols"
		}
		return "excludedProtocols"
	case len(h.SupportedCipherSuites) == 0:
		return "excludedCipherSuites"
	}
	return "supportedCipherSuites"
}

// tls13Excluded reports whether an exclusion pattern removes a TLS 1.3 suite.
func tls13Excluded(exc []*regexp.Regexp) bool {
	return slices.ContainsFunc(goSuiteNames, func(n string) bool { return tls13Suite(n) && matchAny(exc, n) })
}

// suiteOrder is a suite's place in crypto/tls's lists: secure suites first, in their order.
func suiteOrder(id uint16) int {
	for i, s := range append(tls.CipherSuites(), tls.InsecureCipherSuites()...) {
		if s.ID == id {
			return i
		}
	}
	return 1 << 16
}

// The reasons an HTTPS key is read and ignored.
const (
	reasonJCE           = "Go Reaper uses Go's crypto, not JCE providers"
	reasonValidateCerts = "Go Reaper does not check its own certificate at startup"
	reasonRenegotiation = "Go never renegotiates TLS as a server"
)

// msgRevocation ends the refusal of the client-certificate checks Go Reaper does not do.
const msgRevocation = "asks Jetty to check client certificates further than Go Reaper does (revocation lists, OCSP, " +
	"path length, peer validation, endpoint identification). Remove the key."

// httpsKey is what HttpsConnectorFactory's validation reads beyond the bound HTTPSConnector.
type httpsKey struct {
	path, password, keyType, trustType nullStr
	trustPath                          bool
	keyManager                         nullStr
}

// nullStr is a String property: its value and whether it is non-null.
type nullStr struct {
	v   string
	set bool
}

func (d *decoder) nullStr(dst *nullStr, alsoTo *string) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		dst.v, dst.set = d.str(n)
		if alsoTo != nil {
			*alsoTo = dst.v
		}
	}
}

// httpsFields adds HttpsConnectorFactory's own properties to fs, binding them into h, and
// returns the check to run once the connector is bound.
func httpsFields(d *decoder, h *HTTPSConnector, fs fields) func(n *yamldoc.Node) {
	k := &httpsKey{keyType: nullStr{"JKS", true}, trustType: nullStr{"JKS", true}}
	h.ExcludedProtocols = slices.Clone(defaultExcludedProtocols)
	refuseIf := func(s *shape, when func(n *yamldoc.Node) bool) func(*yamldoc.Node) {
		return func(n *yamldoc.Node) {
			d.check(n, s)
			if d.err == nil && !n.IsAbsent() && when(n) {
				d.refuse(n.Path, msgRevocation)
			}
		}
	}
	always := func(*yamldoc.Node) bool { return true }
	isTrue := func(n *yamldoc.Node) bool { v, _, _ := n.Bool(); return v }
	list := func(dst *[]string) func(*yamldoc.Node) {
		return func(n *yamldoc.Node) { *dst, _ = d.list(n) }
	}
	fs["keyStorePath"] = d.nullStr(&k.path, &h.KeyStorePath)
	fs["keyStorePassword"] = d.nullStr(&k.password, &h.KeyStorePassword)
	fs["keyStoreType"] = d.nullStr(&k.keyType, nil)
	fs["keyStoreProvider"] = d.warned(reasonJCE, d.shaped(&shape{read: "str"}))
	fs["trustStorePath"] = func(n *yamldoc.Node) {
		var s nullStr
		d.nullStr(&s, &h.TrustStorePath)(n)
		k.trustPath = s.set
	}
	fs["trustStorePassword"] = d.wrapStr(&h.TrustStorePassword)
	fs["trustStoreType"] = d.nullStr(&k.trustType, nil)
	fs["trustStoreProvider"] = d.warned(reasonJCE, d.shaped(&shape{read: "str"}))
	fs["keyManagerPassword"] = d.nullStr(&k.keyManager, nil)
	fs["needClientAuth"] = d.wrapBool(&h.NeedClientAuth)
	fs["wantClientAuth"] = d.wrapBool(&h.WantClientAuth)
	fs["certAlias"] = d.wrapStr(&h.CertAlias)
	fs["crlPath"] = refuseIf(&shape{read: "str"}, always)
	fs["enableCRLDP"] = refuseIf(&shape{read: "bool"}, isTrue)
	fs["enableOCSP"] = refuseIf(&shape{read: "bool"}, isTrue)
	fs["maxCertPathLength"] = refuseIf(&shape{read: "int"}, func(n *yamldoc.Node) bool { v, _, _ := n.Int(); return v != -1 })
	fs["ocspResponderUrl"] = func(n *yamldoc.Node) {
		if v, ok := d.str(n); ok && !javaURI(v) {
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("is not a URI")})
		}
		if d.err == nil && !n.IsAbsent() {
			d.refuse(n.Path, msgRevocation)
		}
	}
	fs["jceProvider"] = d.warned(reasonJCE, d.shaped(&shape{read: "str"}))
	fs["validateCerts"] = func(n *yamldoc.Node) {
		if v, _ := d.bool(n); v {
			d.warn(n.Path, reasonValidateCerts)
		}
	}
	fs["validatePeers"] = refuseIf(&shape{read: "bool"}, isTrue)
	fs["supportedProtocols"] = list(&h.SupportedProtocols)
	fs["excludedProtocols"] = list(&h.ExcludedProtocols)
	fs["supportedCipherSuites"] = list(&h.SupportedCipherSuites)
	fs["excludedCipherSuites"] = list(&h.ExcludedCipherSuites)
	fs["allowRenegotiation"] = func(n *yamldoc.Node) {
		if v, _ := d.bool(n); v {
			d.warn(n.Path, reasonRenegotiation)
		}
	}
	fs["endpointIdentificationAlgorithm"] = refuseIf(&shape{read: "str"}, always)
	fs["disableSniHostCheck"] = func(n *yamldoc.Node) { h.DisableSNIHostCheck, _ = d.bool(n) }
	return func(n *yamldoc.Node) { checkHTTPS(d, n, h, k) }
}

// checkHTTPS runs HttpsConnectorFactory's validation (@NotEmpty store types, the two
// @ValidationMethods), then refuses what Go Reaper cannot serve.
func checkHTTPS(d *decoder, n *yamldoc.Node, h *HTTPSConnector, k *httpsKey) {
	for _, st := range []struct {
		key string
		v   nullStr
	}{{"keyStoreType", k.keyType}, {"trustStoreType", k.trustType}} {
		if st.v.v == "" {
			d.violate(joinPath(n.Path, st.key), "must not be empty")
		}
	}
	if !k.keyType.set {
		return // Java's validation method fails on the null type (HV000090)
	}
	windows := strings.HasPrefix(k.keyType.v, "Windows-")
	if !windows && !k.path.set {
		d.violate("", "keyStorePath should not be null")
	}
	if !windows && k.password.v == "" {
		d.violate("", "keyStorePassword should not be null or empty")
	}
	h.KeyStoreType = strings.ToUpper(k.keyType.v)
	h.TrustStoreType = strings.ToUpper(k.trustType.v)
	refuseStoreType(d, joinPath(n.Path, "keyStoreType"), k.keyType)
	if k.trustPath || strings.HasPrefix(k.trustType.v, "Windows-") {
		refuseStoreType(d, joinPath(n.Path, "trustStoreType"), k.trustType)
	}
	if k.keyManager.set && k.keyManager.v != k.password.v {
		d.refuse(joinPath(n.Path, "keyManagerPassword"), "differs from keyStorePassword: Go Reaper opens the key with the key "+
			"store's password. Remove the key, or re-key the store with one password.")
	}
	for _, p := range resolveTLS(h).problems {
		path := joinPath(n.Path, p.key)
		if p.index >= 0 {
			path = joinPath(path, "["+strconv.Itoa(p.index)+"]")
		}
		if p.warn {
			d.warn(path, p.message)
		} else {
			d.refuse(path, p.message)
		}
	}
}

// refuseStoreType refuses a store type the JKS and PKCS12 readers cannot open, by name.
func refuseStoreType(d *decoder, path string, v nullStr) {
	if u := strings.ToUpper(v.v); v.v != "" && u != "JKS" && u != "PKCS12" {
		d.refuse(path, "store type "+strconv.Quote(v.v)+" is not supported by Go Reaper, which reads JKS and PKCS12 stores")
	}
}

// javaURI approximates java.net.URI's parser: it refuses the characters RFC 2396 excludes.
func javaURI(s string) bool {
	return !strings.ContainsAny(s, " \"<>\\^`{|}") && !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

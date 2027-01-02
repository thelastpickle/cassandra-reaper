package config

import (
	"fmt"
	"regexp"
	"strings"
)

// JavaTLSOptions are the javax.net.ssl properties the JVM builds its default SSL context from,
// "" when not set.
type JavaTLSOptions struct {
	TrustStore, TrustStorePassword, TrustStoreType string
	KeyStore, KeyStorePassword, KeyStoreType       string
}

// javaFlagRE matches the start of a -D or -X flag, up to its value.
var javaFlagRE = regexp.MustCompile(`^-[DX][A-Za-z0-9_.+-]+`)

// ParseJavaOpts reads JAVA_OPTS as the image's entrypoint.sh hands it to java: ${JAVA_OPTS} is
// unquoted, so blanks split it and quotes are plain characters. As in the JVM, the last -D of a
// property wins. It also returns the names of the other flags, in order and once each, without
// their values; arguments that are no -D or -X flag, which may be a piece of a value, are only
// counted.
func ParseJavaOpts(opts string) (JavaTLSOptions, []string) {
	var o JavaTLSOptions
	read := map[string]*string{
		"-Djavax.net.ssl.trustStore": &o.TrustStore, "-Djavax.net.ssl.trustStorePassword": &o.TrustStorePassword,
		"-Djavax.net.ssl.trustStoreType": &o.TrustStoreType,
		"-Djavax.net.ssl.keyStore":       &o.KeyStore, "-Djavax.net.ssl.keyStorePassword": &o.KeyStorePassword,
		"-Djavax.net.ssl.keyStoreType": &o.KeyStoreType,
	}
	var ignored []string
	seen := map[string]bool{}
	others := 0
	for _, arg := range strings.FieldsFunc(opts, func(r rune) bool { return r == ' ' || r == '\t' || r == '\n' }) {
		name, value, _ := strings.Cut(arg, "=")
		if dst, ok := read[name]; ok {
			*dst = value
			continue
		}
		flag := javaFlagRE.FindString(arg)
		switch {
		case flag == "":
			others++
		case !seen[flag]:
			seen[flag] = true
			ignored = append(ignored, flag)
		}
	}
	if others > 0 {
		ignored = append(ignored, fmt.Sprintf("%d other argument(s)", others))
	}
	return o, ignored
}

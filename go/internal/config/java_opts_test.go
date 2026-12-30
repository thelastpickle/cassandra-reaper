package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseJavaOpts(t *testing.T) {
	const p = "-Djavax.net.ssl."
	for _, c := range []struct {
		name, opts string
		want       JavaTLSOptions
		ignored    []string
	}{
		{"empty", "", JavaTLSOptions{}, nil},
		{"all, any order, any blank", p + "keyStoreType=JKS\t" + p + "trustStore=/t.jks \n" + p + "trustStorePassword=tp  " +
			p + "trustStoreType=PKCS12 " + p + "keyStore=/k.p12 " + p + "keyStorePassword=kp",
			JavaTLSOptions{"/t.jks", "tp", "PKCS12", "/k.p12", "kp", "JKS"}, nil},
		{"the last one wins", p + "trustStore=/a " + p + "trustStore=/b", JavaTLSOptions{TrustStore: "/b"}, nil},
		{"= in a value", p + "keyStorePassword=a=b=", JavaTLSOptions{KeyStorePassword: "a=b="}, nil},
		{"no value", p + "trustStore " + p + "keyStore=", JavaTLSOptions{}, nil},
		// entrypoint.sh: sh splits the unquoted ${JAVA_OPTS} and leaves its quotes in place.
		{"quotes are literal", p + `trustStore="/a" ` + p + `keyStorePassword=p'w`, JavaTLSOptions{TrustStore: `"/a"`, KeyStorePassword: "p'w"}, nil},
		{"a quoted blank splits", p + `trustStorePassword="my secret"`, JavaTLSOptions{TrustStorePassword: `"my`}, []string{"1 other argument(s)"}},
		{"others", "-Xmx1g -XX:+UseG1GC -Dfoo.bar=secret -Dfoo.bar=x -server --add-opens a " + p + "trustStoreProvider=P -javaagent:/x",
			JavaTLSOptions{}, []string{"-Xmx1g", "-XX", "-Dfoo.bar", p + "trustStoreProvider", "4 other argument(s)"}},
		{"property names are exact", "-Djavax.net.ssl.truststore=/a", JavaTLSOptions{}, []string{"-Djavax.net.ssl.truststore"}},
	} {
		got, ignored := ParseJavaOpts(c.opts)
		if got != c.want || !reflect.DeepEqual(ignored, c.ignored) {
			t.Errorf("%s: %+v, %q; want %+v, %q", c.name, got, ignored, c.want, c.ignored)
		}
		if strings.Contains(strings.Join(ignored, " "), "secret") {
			t.Errorf("%s: a value among the names: %q", c.name, ignored)
		}
	}
}

// With Cassandra TLS, JAVA_OPTS's warning names the flags Go ignores, if any.
func TestIgnoredVarWarnings_javaOptsWithCassandraTLS(t *testing.T) {
	plain, _ := mustLoad(t, cassandraEnv(nil))
	ssl, _ := mustLoad(t, cassandraEnv(map[string]string{"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED": "true"}))
	const store = "-Djavax.net.ssl.trustStore=/t -Djavax.net.ssl.trustStorePassword=s3cr3t"
	const unread = "JAVA_OPTS is set but ignored by Go Reaper (there is no JVM)"
	for _, c := range []struct {
		cfg        *Config
		opts, want string
	}{
		{plain, store, unread},
		{ssl, store, ""},
		{ssl, store + " -Xmx1g -Dp=s3cr3t s3cr3t", "JAVA_OPTS holds flags Go Reaper ignores (there is no JVM): -Xmx1g, -Dp, 1 other argument(s)"},
		{ssl, "", ""},
	} {
		got := ""
		for _, w := range IgnoredVarWarnings([]string{"JAVA_OPTS=" + c.opts}, c.cfg) {
			got += w.Message
		}
		if got != c.want {
			t.Errorf("%q: %q, want %q", c.opts, got, c.want)
		}
	}
}

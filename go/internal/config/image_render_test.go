package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

const imageCaseDir = "testdata/image"

// imageCase is one capture of testdata/image: the variables a case sets (absent means unset)
// and what the Java image's scripts rendered from them.
type imageCase struct {
	name string
	env  map[string]string
	out  []byte
}

func readImageCases(t testing.TB) []imageCase {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(imageCaseDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatalf("no cases in %s", imageCaseDir)
	}
	cases := make([]imageCase, 0, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var env map[string]string
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		out, err := os.ReadFile(strings.TrimSuffix(p, ".json") + ".out")
		if err != nil {
			t.Fatal(err)
		}
		cases = append(cases, imageCase{strings.TrimSuffix(filepath.Base(p), ".json"), env, out})
	}
	return cases
}

func readJavaTemplate(t testing.TB) []byte {
	t.Helper()
	b, err := os.ReadFile(javaImageTemplate)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// lineDiff describes the first line where got and want differ.
func lineDiff(got, want []byte) string {
	g := strings.SplitAfter(string(got), "\n")
	w := strings.SplitAfter(string(want), "\n")
	for i := 0; i < len(g) || i < len(w); i++ {
		var gl, wl string
		if i < len(g) {
			gl = g[i]
		}
		if i < len(w) {
			wl = w[i]
		}
		if gl != wl {
			return "line " + strconv.Itoa(i+1) + ":\n got " + strconv.Quote(gl) + "\nwant " + strconv.Quote(wl)
		}
	}
	return "no line differs"
}

func TestRenderImageConfig_golden(t *testing.T) {
	template := readJavaTemplate(t)
	for _, c := range readImageCases(t) {
		t.Run(c.name, func(t *testing.T) {
			got, err := RenderImageConfig(template, mapEnv(c.env))
			if err != nil {
				t.Fatalf("RenderImageConfig: %v", err)
			}
			if !bytes.Equal(got, c.out) {
				t.Errorf("differs from the Java capture at %s", lineDiff(got, c.out))
			}
		})
	}
}

// nodeAt follows a Jackson-form path (a.[0].b) from root; nil when a step is missing.
func nodeAt(root *yamldoc.Node, path string) *yamldoc.Node {
	n := root
	for step := range strings.SplitSeq(path, ".") {
		if strings.HasPrefix(step, "[") && strings.HasSuffix(step, "]") {
			i, err := strconv.Atoi(step[1 : len(step)-1])
			items := n.Items()
			if err != nil || i < 0 || i >= len(items) {
				return nil
			}
			n = items[i]
			continue
		}
		n = n.Get(step)
	}
	return n
}

// unparsedImageCases are the captures that are not a valid config, with the reason. Java fails
// on them too: the scripts paste values without YAML quoting.
var unparsedImageCases = map[string]string{
	"cassandra_mapping_backslash": `from: "a\" leaves the quoted scalar open`,
	"cassandra_mapping_quote":     `from: "a"x" has text after the closing quote`,
	"cassandra_values":            `sessionName: my: cluster is a mapping value inside a plain scalar`,
	"read_user_backslash":         `username: "a\\"b" has text after the closing quote`,
	"storage_glob":                "storageType: * is an alias without an anchor name",
	"read_user_dollar":            `${HOME} is undefined (the Java image's HOME is outside the case)`,
	"values_multiline":            `bindHost: a, then b at the mapping's indentation`,
}

func TestRenderImageConfig_goldenParses(t *testing.T) {
	template := readJavaTemplate(t)
	roots := map[string]*yamldoc.Node{}
	for _, c := range readImageCases(t) {
		out, err := RenderImageConfig(template, mapEnv(c.env))
		if err != nil {
			t.Fatalf("%s: RenderImageConfig: %v", c.name, err)
		}
		src, err := Substitute(DecodeSource(out), ImageEnv(mapEnv(c.env)))
		var root *yamldoc.Node
		if err == nil {
			root, err = yamldoc.Parse([]byte(src))
		}
		_, unparsed := unparsedImageCases[c.name]
		switch {
		case unparsed && err == nil:
			t.Errorf("%s: listed as not a valid config, but it loads", c.name)
		case !unparsed && err != nil:
			t.Errorf("%s: %v", c.name, err)
		}
		roots[c.name] = root
	}
	for name := range unparsedImageCases {
		if _, ok := roots[name]; !ok {
			t.Errorf("unparsedImageCases lists %s, which is not a case", name)
		}
	}

	scalar := func(c, path, want string) {
		t.Helper()
		n := nodeAt(roots[c], path)
		if n == nil || n.Kind != yamldoc.KindScalar || n.Value != want {
			t.Errorf("%s: %s = %+v, want %q", c, path, n, want)
		}
	}
	absent := func(c, path string) {
		t.Helper()
		if n := nodeAt(roots[c], path); n != nil {
			t.Errorf("%s: %s = %+v, want absent", c, path, n)
		}
	}
	null := func(c, path string) {
		t.Helper()
		if n := nodeAt(roots[c], path); n == nil || n.Kind != yamldoc.KindNull {
			t.Errorf("%s: %s = %+v, want null", c, path, n)
		}
	}

	scalar("defaults", "server.applicationConnectors.[0].type", "http")
	scalar("defaults", "server.applicationConnectors.[0].port", "8080")
	scalar("defaults", "server.adminConnectors.[0].port", "8081")
	scalar("defaults", "persistenceStoragePath", "/var/lib/cassandra-reaper/storage")
	scalar("defaults", "storageType", "memory")
	scalar("defaults", "accessControl.jwt.secret", "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm")
	scalar("defaults", "scheduleRetryDelay", "PT1H")
	absent("defaults", "accessControl.users.[1]")
	absent("defaults", "metrics")
	absent("defaults", "cassandra")

	scalar("tls_false", "server.applicationConnectors.[0].type", "https")
	null("tls_false", "server.applicationConnectors.[0].keyStorePath")
	scalar("tls_full", "server.applicationConnectors.[0].keyStorePath", "/etc/ssl/keystore.jks")
	scalar("tls_full", "server.applicationConnectors.[0].needClientAuth", "true")
	scalar("tls_full", "server.adminConnectors.[0].type", "http")

	scalar("read_user", "accessControl.users.[1].username", "reader")
	scalar("read_user", "accessControl.users.[1].password", "secret")
	if roles := nodeAt(roots["read_user"], "accessControl.users.[1].roles"); roles == nil {
		t.Error("read_user: no roles")
	} else if got, _, err := roles.StringList(); err != nil || !reflect.DeepEqual(got, []string{"user"}) {
		t.Errorf("read_user: roles = %q, %v; want [user]", got, err)
	}
	absent("read_user_no_password", "accessControl.users.[1]")
	scalar("read_user_quotes", "accessControl.users.[1].username", `a"b`)
	scalar("read_user_quotes", "accessControl.users.[1].password", `p"q"`)
	scalar("read_user_echo_options", "accessControl.users.[1].username", "")
	scalar("read_user_colon", "accessControl.users.[1].password", "p: q")

	absent("storage_empty", "persistenceStoragePath")
	absent("storage_empty", "cassandra")
	absent("storage_case", "persistenceStoragePath")
	scalar("memory_dir", "persistenceStoragePath", "/data")

	scalar("cassandra", "cassandra.type", "basic")
	absent("cassandra", "persistenceStoragePath")
	absent("cassandra", "cassandra.authProvider")
	scalar("cassandra_auth", "cassandra.authProvider.username", `u"x`)
	absent("cassandra_auth_True", "cassandra.authProvider")
	scalar("cassandra_ssl", "cassandra.ssl.type", "jdk")
	scalar("cassandra_translator_mapping", "cassandra.addressTranslator.ipTranslations.[1].to", "5.6.7.8")
	scalar("cassandra_mapping_edges", "cassandra.addressTranslator.ipTranslations.[4].from", "f")
	scalar("jmx_mapping", "jmxAddressTranslator.ipTranslations.[0].from", "10.0.0.1")
	absent("jmx_mapping_wrong_type", "jmxAddressTranslator.ipTranslations")

	scalar("metrics_true", "metrics.frequency", "1 minute")
	absent("metrics_capital_True", "metrics")
	scalar("metrics_values", "metrics.reporters.[0].type", "console")

	null("values_empty", "server.applicationConnectors.[0].port")
	scalar("values_empty", "accessControl.users.[0].username", "")
	scalar("values_placeholder", "server.applicationConnectors.[0].bindHost", "0.0.0.0")
	scalar("values_colon", "server.applicationConnectors.[0].bindHost", "::1")

	scalar("everything", "server.applicationConnectors.[0].type", "https")
	scalar("everything", "accessControl.users.[1].password", `p"w`)
	scalar("everything", "cassandra.authProvider.password", "cassandra")
	scalar("everything", "cassandra.addressTranslator.ipTranslations.[0].to", "1.2.3.4")
	scalar("everything", "jmxAddressTranslator.ipTranslations.[1].to", "5.6.7.8")
	scalar("operator_local", "storageType", "memory")
	scalar("operator_local", "accessControl.users.[0].username", "dropin-ui: admin")
	scalar("operator_local", "accessControl.users.[0].password", "p@ss: w#rd'x")
	scalar("operator_local", "httpManagement.enabled", "true")
	absent("operator_local", "cassandra")
	scalar("operator_cassandra", "cassandra.authProvider.password", `p@ss:w"rd`)
	scalar("operator_cassandra", "cassandra.contactPoints.[0].host", "dropin-dc1-service")
	scalar("matrix_logging", "logging.appenders.[0].logFormat", "%-5level %logger{10}: %msg%n")
	scalar("matrix_auth", "accessControl.users.[0].password", "s3cr3t: #1")
	if n := nodeAt(roots["matrix_repair"], "jmxPorts"); n == nil || n.Get("127.0.0.2") == nil || n.Get("127.0.0.2").Value != "7299" {
		t.Errorf("matrix_repair: jmxPorts = %+v, want 127.0.0.2: 7299", n)
	}
	if n := nodeAt(roots["everything"], "metrics.reporters"); n == nil || n.Kind != yamldoc.KindSequence || len(n.Items()) != 0 {
		t.Errorf("everything: metrics.reporters = %+v, want []", n)
	}
}

func TestShellQuoteEscape(t *testing.T) {
	// From the captures: read_user_quotes, read_user_echo_options{,2,3}, read_user_dash,
	// read_user_backslash, read_user_multiline, read_user_trailing_newlines, read_user_dollar,
	// cassandra_auth_echo.
	for _, tc := range []struct{ in, want string }{
		{`a"b`, `a\"b`},
		{`p"q"`, `p\"q\"`},
		{"-n", ""},
		{"-e", ""},
		{"-E", ""},
		{"-neE", ""},
		{"-nn", ""},
		{"-", "-"},
		{"--", "--"},
		{"-x", "-x"},
		{"-n x", "-n x"},
		{`a\"b`, `a\\"b`},
		{`x\ny`, `x\ny`},
		{"u\n\n\n", "u"},
		{"pw\n", "pw"},
		{"a\nb\n", "a\nb"},
		{"line1\nline2", "line1\nline2"},
		{"\"a\"\n\"b\"", "\\\"a\\\"\n\\\"b\\\""},
		{"${HOME}", "${HOME}"},
		{"p$$q`x`$(y)", "p$$q`x`$(y)"},
		{"", ""},
	} {
		if got := shellQuoteEscape(tc.in); got != tc.want {
			t.Errorf("shellQuoteEscape(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestSplitMappings(t *testing.T) {
	// From the captures: cassandra_mapping_* and jmx_mapping_edges.
	for _, tc := range []struct {
		in   string
		want [][2]string
	}{
		{"10.0.0.1:1.2.3.4,10.0.0.2:5.6.7.8", [][2]string{{"10.0.0.1", "1.2.3.4"}, {"10.0.0.2", "5.6.7.8"}}},
		{"a:b,,c:d,e,f:g:h,", [][2]string{{"a", "b"}, {"", ""}, {"c", "d"}, {"e", ""}, {"f", "g"}}},
		{" a : b , c:d ", [][2]string{{" a ", " b "}, {" c", "d "}}},
		{"a:b\nc:d", [][2]string{{"a", "b"}}},
		{`a"x:b`, [][2]string{{`a"x`, "b"}}},
		{",,a:b,,", [][2]string{{"", ""}, {"", ""}, {"a", "b"}, {"", ""}}},
		{"::,:b,a:,:", [][2]string{{"", ""}, {"", "b"}, {"a", ""}, {"", ""}}},
		{"\ta:b\t,\tc\t:\td", [][2]string{{"\ta", "b\t"}, {"\tc\t", "\td"}}},
		{`a\,b:c\:d`, [][2]string{{`a\`, ""}, {"b", `c\`}}},
		{",", [][2]string{{"", ""}}},
		{"\na:b", nil},
		{" a : b ,,c,d:e:f,\ng:h", [][2]string{{" a ", " b "}, {"", ""}, {"c", ""}, {"d", "e"}}},
	} {
		if got := splitMappings(tc.in); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("splitMappings(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRenderImageConfig_templateVerbatim(t *testing.T) {
	got, err := RenderImageConfig([]byte("users: []"), emptyEnv)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("users: []persistenceStoragePath: /var/lib/cassandra-reaper/storage\n")) {
		t.Errorf("a template without a final newline: got %q", got)
	}

	read := mapEnv(map[string]string{"REAPER_READ_USER": "r", "REAPER_READ_USER_PASSWORD": "p"})
	got, err = RenderImageConfig([]byte("users: []"), read)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("users: []    # Read-only user configured via environment variables\n")) {
		t.Errorf("a template without a final newline, read user: got %q", got)
	}

	empty, err := RenderImageConfig(nil, emptyEnv)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(empty, []byte("persistenceStoragePath: ")) || !bytes.HasSuffix(empty, []byte("    appenders: []\n")) {
		t.Errorf("an empty template: got %q", empty)
	}

	// The caller's environment may already be wrapped in ImageEnv: same result.
	tmpl := readJavaTemplate(t)
	a, _ := RenderImageConfig(tmpl, read)
	b, _ := RenderImageConfig(tmpl, ImageEnv(read))
	if !bytes.Equal(a, b) {
		t.Error("RenderImageConfig(env) differs from RenderImageConfig(ImageEnv(env))")
	}
}

func TestExpandHeredoc(t *testing.T) {
	get := func(name string) string { return map[string]string{"A": `x"${B}`, "B": "b"}[name] }
	for _, tc := range []struct{ in, want string }{
		{"${A}${B}", `x"${B}b`},
		{"k: ${A}\n", "k: x\"${B}\n"},
		{`"$(echo "${A}" | sed 's/"/\\"/g')"`, `"x\"${B}"`},
		{"$", "$"},
		{"a$b ${B", "a$b ${B"},
		{`$(echo "${A}"`, `$(echo "x"${B}"`},
		{"${}", ""},
	} {
		var b bytes.Buffer
		expandHeredoc(&b, tc.in, get)
		if b.String() != tc.want {
			t.Errorf("expandHeredoc(%q) = %q, want %q", tc.in, b.String(), tc.want)
		}
	}
}

// The image's template sets requestLog: appenders: [], so Docker mode writes no request log
// once it moves to FromYAML (CFG-15): every rendered case that loads has none (CFG-14).
func TestRenderImageConfig_noRequestLog(t *testing.T) {
	template := readJavaTemplate(t)
	loaded := 0
	for _, c := range readImageCases(t) {
		out, err := RenderImageConfig(template, mapEnv(c.env))
		if err != nil {
			t.Fatal(err)
		}
		src, err := Substitute(DecodeSource(out), ImageEnv(mapEnv(c.env)))
		if err != nil {
			continue
		}
		root, err := yamldoc.Parse([]byte(src))
		if err != nil {
			continue
		}
		cfg, _, err := FromYAML(root)
		if err != nil {
			continue
		}
		loaded++
		if rl := cfg.Server.RequestLog; rl.Type != "" || rl.Appenders != nil {
			t.Errorf("%s: request log %+v", c.name, rl)
		}
	}
	if loaded == 0 {
		t.Fatal("no case loads")
	}
}

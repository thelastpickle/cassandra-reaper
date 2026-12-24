package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// errText is the text of err, or "" for nil, so that two results can be compared by error text.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// FuzzParseFlowList checks that ParseFlowList never panics on a YAML flow list and that the same
// input gives the same items and the same error text twice.
func FuzzParseFlowList(f *testing.F) {
	for _, s := range []string{
		"[]", " [ ] ", "[ks1, ks2]", `["ks1","ks2"]`, `['a b', "c,d"]`, "[ ks1 ]", "[ks1, ks2,]",
		`['it''s', "q\"x\\y"]`, `["a\nb\tc\rd\0e\/f"]`,
		"", "ks1", "[ks1", `["a]`, "[a] b", "[a, , b]", `["a" b]`, "{}", `["a\qb"]`, `[a}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		l1, err1 := ParseFlowList(s)
		l2, err2 := ParseFlowList(s)
		if !reflect.DeepEqual(l1, l2) || errText(err1) != errText(err2) {
			t.Fatalf("ParseFlowList(%q) = (%q, %v) then (%q, %v)", s, l1, err1, l2, err2)
		}
	})
}

// FuzzParseFlowMap checks that ParseFlowMap never panics on a YAML flow map and that the same
// input gives the same entries, in the same order, and the same error text twice.
func FuzzParseFlowMap(f *testing.F) {
	for _, s := range []string{
		"{}", "{io.cassandrareaper: DEBUG}", `{"a.b": INFO, c: {level: DEBUG, appenders: []}}`,
		"{a: 'x, y', b: [1, 2]}",
		"", "{a", "a: b", "{a}", "{a: {b: c}", "[]", `{"k" x: v}`, `{k: "v\qx"}`, `{k: v, "a" b}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		m1, err1 := ParseFlowMap(s)
		m2, err2 := ParseFlowMap(s)
		if !reflect.DeepEqual(m1, m2) || errText(err1) != errText(err2) {
			t.Fatalf("ParseFlowMap(%q) = (%v, %v) then (%v, %v)", s, m1, err1, m2, err2)
		}
	})
}

// FuzzSubstitute checks DecodeSource and Substitute on any bytes, seeded with every Java capture
// input: they never panic, DecodeSource gives valid UTF-8 and keeps valid UTF-8 as it is, a text
// with no '$' comes back unchanged with no error, and when every variable is set nothing is
// reported undefined.
func FuzzSubstitute(f *testing.F) {
	ins, err := filepath.Glob(filepath.Join(substitutionDir, "*.in"))
	if err != nil || len(ins) == 0 {
		f.Fatalf("no seeds under %s: %v", substitutionDir, err)
	}
	for _, in := range ins {
		b, err := os.ReadFile(in)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	unset := func(string) (string, bool) { return "", false }
	set := func(string) (string, bool) { return "v", true }
	f.Fuzz(func(t *testing.T, b []byte) {
		src := DecodeSource(b)
		if !utf8.ValidString(src) || utf8.Valid(b) && src != string(b) {
			t.Fatalf("DecodeSource(%q) = %q", b, src)
		}
		got, err := Substitute(src, unset)
		if err != nil && got != "" {
			t.Fatalf("Substitute(%q) = (%q, %v): a result with an error", src, got, err)
		}
		if !strings.Contains(src, "$") && (err != nil || got != src) {
			t.Fatalf("Substitute(%q) = (%q, %v), want it unchanged", src, got, err)
		}
		var se *SubstitutionError
		if _, err := Substitute(src, set); errors.As(err, &se) {
			t.Fatalf("Substitute(%q) with every variable set: %v", src, err)
		}
	})
}

// FuzzFromYAML checks that FromYAML never panics on any document yamldoc parses, that it gives
// the same result twice, and that Validate never panics on what it accepts. Seeds: every capture.
func FuzzFromYAML(f *testing.F) {
	files, err := filepath.Glob("testdata/yaml/*.yml")
	if err != nil || len(files) == 0 {
		f.Fatalf("seeds: %v", err)
	}
	// The logging-* captures are seeds with the rest; the routing capture's whole config too.
	files = append(files, "testdata/yaml/logging-routing.yaml")
	for _, file := range files {
		src, err := os.ReadFile(file)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(src)
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		root, err := yamldoc.Parse(src)
		if err != nil {
			return
		}
		cfg1, w1, err1 := FromYAML(root)
		cfg2, w2, err2 := FromYAML(root)
		if !reflect.DeepEqual(cfg1, cfg2) || !reflect.DeepEqual(w1, w2) || errText(err1) != errText(err2) {
			t.Fatalf("FromYAML differs between two runs: %v, %v", err1, err2)
		}
		if err1 == nil {
			_ = Validate(cfg1)
		}
	})
}

// FuzzRenderImageConfig checks that RenderImageConfig never panics or fails, keeps the template
// as its first bytes, and gives the same bytes twice, for any template and any value of the
// variables its branches read.
func FuzzRenderImageConfig(f *testing.F) {
	template, err := os.ReadFile(javaImageTemplate)
	if err != nil {
		f.Fatal(err)
	}
	names := []string{
		"REAPER_READ_USER", "REAPER_SERVER_TLS_ENABLE", "REAPER_STORAGE_TYPE",
		"REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING", "REAPER_CASS_ADDRESS_TRANSLATOR_TYPE",
	}
	for _, c := range readImageCases(f) {
		f.Add(template, c.env[names[0]], c.env[names[1]], c.env[names[2]], c.env[names[3]], c.env[names[4]])
	}
	f.Add([]byte("users: []"), `-n`, "false", "cassandra", "a:b,,c", "multiIpPerNode")
	f.Fuzz(func(t *testing.T, tmpl []byte, readUser, tls, storage, mapping, typ string) {
		env := mapEnv(map[string]string{
			names[0]: readUser, "REAPER_READ_USER_PASSWORD": readUser, names[1]: tls, names[2]: storage,
			names[3]: mapping, names[4]: typ, "REAPER_CASS_ADDRESS_TRANSLATOR_ENABLED": "true",
			"JMX_ADDRESS_TRANSLATOR_TYPE": typ, "JMX_ADDRESS_TRANSLATOR_MAPPING": mapping,
			"REAPER_CASS_AUTH_ENABLED": "true", "REAPER_CASS_AUTH_USERNAME": readUser,
		})
		a, err := RenderImageConfig(tmpl, env)
		if err != nil {
			t.Fatalf("RenderImageConfig: %v", err)
		}
		if !bytes.HasPrefix(a, tmpl) {
			t.Fatalf("the output does not start with the template")
		}
		b, _ := RenderImageConfig(tmpl, env)
		if !bytes.Equal(a, b) {
			t.Fatalf("two renders differ")
		}
	})
}

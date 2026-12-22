package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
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

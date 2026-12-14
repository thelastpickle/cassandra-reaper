package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseFlowList(t *testing.T) {
	ok := []struct {
		in   string
		want []string
	}{
		{"[]", []string{}},
		{" [ ] ", []string{}},
		{"[ks1, ks2]", []string{"ks1", "ks2"}},
		{`["ks1","ks2"]`, []string{"ks1", "ks2"}},
		{`['a b', "c,d"]`, []string{"a b", "c,d"}},
		{"[ ks1 ]", []string{"ks1"}},
		{"[ks1, ks2,]", []string{"ks1", "ks2"}},
		{`['it''s', "q\"x\\y"]`, []string{"it's", `q"x\y`}},
	}
	for _, c := range ok {
		got, err := ParseFlowList(c.in)
		if err != nil {
			t.Errorf("ParseFlowList(%q): unexpected error %v", c.in, err)
			continue
		}
		if got == nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("ParseFlowList(%q) = %#v, want %#v", c.in, got, c.want)
		}
	}
	for _, in := range []string{"", "ks1", "[ks1", `["a]`, "[a] b", "[a, , b]", `["a" b]`, "{}"} {
		if got, err := ParseFlowList(in); err == nil {
			t.Errorf("ParseFlowList(%q) = %#v, want error", in, got)
		}
	}
}

func TestParseFlowMap(t *testing.T) {
	ok := []struct {
		in   string
		want []FlowEntry
	}{
		{"{}", []FlowEntry{}},
		{"{io.cassandrareaper: DEBUG}", []FlowEntry{{"io.cassandrareaper", "DEBUG"}}},
		{`{"a.b": INFO, c: {level: DEBUG, appenders: []}}`, []FlowEntry{
			{"a.b", "INFO"}, {"c", "{level: DEBUG, appenders: []}"},
		}},
		{"{a: 'x, y', b: [1, 2]}", []FlowEntry{{"a", "x, y"}, {"b", "[1, 2]"}}},
	}
	for _, c := range ok {
		got, err := ParseFlowMap(c.in)
		if err != nil {
			t.Errorf("ParseFlowMap(%q): unexpected error %v", c.in, err)
			continue
		}
		if got == nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("ParseFlowMap(%q) = %#v, want %#v", c.in, got, c.want)
		}
	}
	for _, in := range []string{"", "{a", "a: b", "{a}", "{a: {b: c}", "[]"} {
		if got, err := ParseFlowMap(in); err == nil {
			t.Errorf("ParseFlowMap(%q) = %#v, want error", in, got)
		}
	}
}

func TestFlowScalar_escapes(t *testing.T) {
	got, err := ParseFlowList(`["a\nb\tc\rd\0e\/f"]`)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a\nb\tc\rd\x00e/f"}; !reflect.DeepEqual(got, want) {
		t.Errorf("ParseFlowList = %q, want %q", got, want)
	}
}

func TestFlowScalar_errors(t *testing.T) {
	for in, want := range map[string]string{
		`"abc`:     "unterminated",
		`"a\qb"`:   `unsupported escape \q`,
		`"a" tail`: "text after closing quote",
	} {
		if got, err := flowScalar(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("flowScalar(%q) = %q, %v; want an error containing %q", in, got, err, want)
		}
	}
	for in, want := range map[string]string{
		`["a\qb"]`:      `unsupported escape \q`,
		`[a}`:           "mismatched brackets",
		`{"k" x: v}`:    "text after closing quote",
		`{k: "v\qx"}`:   `unsupported escape \q`,
		`{k: v, "a" b}`: `missing ": "`,
	} {
		var err error
		if strings.HasPrefix(in, "[") {
			_, err = ParseFlowList(in)
		} else {
			_, err = ParseFlowMap(in)
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("parse %q: err = %v, want one containing %q", in, err, want)
		}
	}
}

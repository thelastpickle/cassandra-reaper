package config

import (
	"reflect"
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

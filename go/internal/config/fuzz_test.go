package config

import (
	"reflect"
	"testing"
)

// errText is the text of err, or "" for nil, so that two results can be compared by error text.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// FuzzParseISODuration checks that ParseISODuration never panics on the configured duration text
// and that the same input gives the same value and the same error text twice.
func FuzzParseISODuration(f *testing.F) {
	for _, s := range []string{
		"PT15S", "PT10M", "PT1H", "P1D", "P1DT2H", "PT0.5S", "PT1.000000001S", "PT1,5S", "PT-0.5S",
		"-PT1H", "+PT1H", "pt15s", "PT1H-30M", "-P1DT-1H", "PT0S",
		"", "PT", "P", "P1W", "P1M", "P1Y", "15s", "PT1.5H", "PT9999999999H", "PT1.0000000001S",
		" PT1H", "P1DT", "PT1S1M",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d1, err1 := ParseISODuration(s)
		d2, err2 := ParseISODuration(s)
		if d1 != d2 || errText(err1) != errText(err2) {
			t.Fatalf("ParseISODuration(%q) = (%v, %v) then (%v, %v)", s, d1, err1, d2, err2)
		}
	})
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

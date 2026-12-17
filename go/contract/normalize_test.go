package contract

import (
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func mustNorm(t *testing.T, body string, opts CompareOpts) string {
	t.Helper()
	v, err := NormalizeJSON([]byte(body), opts)
	if err != nil {
		t.Fatalf("NormalizeJSON(%s): %v", body, err)
	}
	return Canonical(v)
}

func assertSame(t *testing.T, a, b string, opts CompareOpts) {
	t.Helper()
	na, nb := mustNorm(t, a, opts), mustNorm(t, b, opts)
	if na != nb {
		t.Errorf("want equal after normalisation:\n%s\n%s", na, nb)
	}
}

func assertDiffer(t *testing.T, a, b string, opts CompareOpts) {
	t.Helper()
	na, nb := mustNorm(t, a, opts), mustNorm(t, b, opts)
	if na == nb {
		t.Errorf("want different after normalisation, both:\n%s", na)
	}
}

func TestNormalize_keyOrderAndEscapes(t *testing.T) {
	assertSame(t, `{"a":1,"b":"x/y"}`, `{"b":"x\/y","a":1}`, CompareOpts{})
}

func TestNormalize_uuidInsideMessage(t *testing.T) {
	assertSame(t,
		`{"message":"run 5b6c1a80-dd5e-11ee-9b0c-0242ac120002 not found"}`,
		`{"message":"run 0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b not found"}`, CompareOpts{})
	assertDiffer(t,
		`{"message":"run 5b6c1a80-dd5e-11ee-9b0c-0242ac120002 not found"}`,
		`{"message":"run 0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b is gone"}`, CompareOpts{})
	if got := mustNorm(t, `"5B6C1A80-DD5E-11EE-9B0C-0242AC120002"`, CompareOpts{}); got != `"<uuid>"` {
		t.Errorf("upper-case UUID: got %s", got)
	}
}

func TestNormalize_times(t *testing.T) {
	for _, java := range []string{"2026-12-17T10:00:00Z", "2026-12-17T10:00:00.000Z", "2026-12-17T12:00:00+02:00", "2026-12-17T12:00:00.5+0200", "2026-12-17T10:00"} {
		assertSame(t, `{"x":"`+java+`"}`, `{"x":"2026-12-17T10:00:00.123Z"}`, CompareOpts{})
	}
	// A date inside a message is not a time value: it is compared.
	assertDiffer(t, `{"m":"too far: 2030-01-01T10:00:00+02:00"}`, `{"m":"too far: 2030-01-01T08:00:00Z"}`, CompareOpts{})
	assertDiffer(t, `{"x":"2026-12-17"}`, `{"x":"2026-12-18"}`, CompareOpts{})
}

func TestNormalize_numbers(t *testing.T) {
	assertSame(t, `{"n":3}`, `{"n":3.0}`, CompareOpts{})
	assertSame(t, `{"n":1e2}`, `{"n":100}`, CompareOpts{})
	assertSame(t, `[0.9]`, `[0.90]`, CompareOpts{})
	assertSame(t, `[170141183460469231731687303715884105727]`, `[170141183460469231731687303715884105727.0]`, CompareOpts{})
	assertDiffer(t, `{"n":1}`, `{"n":2}`, CompareOpts{})
	assertDiffer(t, `[170141183460469231731687303715884105727]`, `[170141183460469231731687303715884105726]`, CompareOpts{})
	assertDiffer(t, `{"n":1}`, `{"n":"1"}`, CompareOpts{})
}

func TestNormalize_unorderedKeys(t *testing.T) {
	assertSame(t, `{"nodes":["b","a"],"column_families":["t2","t1"],"errors":["y","x"]}`,
		`{"nodes":["a","b"],"column_families":["t1","t2"],"errors":["x","y"]}`, CompareOpts{})
	// Other arrays keep their order.
	assertDiffer(t, `{"segments":[1,2]}`, `{"segments":[2,1]}`, CompareOpts{})
	assertSame(t, `{"segments":[1,2]}`, `{"segments":[2,1]}`, CompareOpts{UnorderedKeys: []string{"segments"}})
	// Elements are normalised before sorting.
	assertSame(t, `{"nodes":[{"id":"5b6c1a80-dd5e-11ee-9b0c-0242ac120002","n":2},{"n":1.0}]}`,
		`{"nodes":[{"n":1},{"n":2,"id":"0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b"}]}`, CompareOpts{})
}

func TestNormalize_unorderedRoot(t *testing.T) {
	assertDiffer(t, `["2","1"]`, `["1","2"]`, CompareOpts{})
	assertSame(t, `["2","1"]`, `["1","2"]`, CompareOpts{UnorderedRoot: true})
	assertSame(t, `{"a":1}`, `{"a":1}`, CompareOpts{UnorderedRoot: true})
}

func TestNormalize_ignoreAndMaskKeys(t *testing.T) {
	assertSame(t, `{"a":1,"x":{"b":2,"c":3}}`, `{"a":1,"x":{"b":2}}`, CompareOpts{IgnoreKeys: []string{"c"}})
	assertSame(t, `{"a":1,"x":{"b":2}}`, `{"a":1,"x":{"b":3}}`, CompareOpts{MaskKeys: []string{"b"}})
	// Masked whatever the type, and null too.
	assertSame(t, `{"duration":null,"token":"abc","tokenRanges":[{"start":1}]}`,
		`{"duration":"2 seconds","token":"xyz","tokenRanges":[{"start":2}]}`, CompareOpts{})
	assertSame(t, `[{"startTime":1700000000000}]`, `[{"startTime":null}]`, CompareOpts{})
}

// Review Focus 1: fields later cases compare are not swallowed by masks.
func TestNormalize_doesNotOverMask(t *testing.T) {
	base := `{"id":"5b6c1a80-dd5e-11ee-9b0c-0242ac120002","state":"RUNNING","owner":"me","cluster_name":"c1","creation_time":"2026-12-17T10:00:00Z","intensity":0.9,"replicas":{"a":"dc1"}}`
	for old, repl := range map[string]string{
		`"RUNNING"`: `"PAUSED"`, `"me"`: `"you"`, `"c1"`: `"c2"`, `0.9`: `0.5`, `"dc1"`: `"dc2"`,
	} {
		assertDiffer(t, base, strings.Replace(base, old, repl, 1), CompareOpts{})
	}
}

func TestNormalize_invalidJSON(t *testing.T) {
	for _, b := range []string{`{"a":`, `<html>`, `{"a":1} trailing`, ``} {
		if _, err := NormalizeJSON([]byte(b), CompareOpts{}); err == nil {
			t.Errorf("NormalizeJSON(%q): want error", b)
		}
	}
}

func TestCanonical_prettySortedUnescaped(t *testing.T) {
	got := mustNorm(t, `{"b":"<x>/&","a":[1,2]}`, CompareOpts{})
	want := "{\n  \"a\": [\n    1,\n    2\n  ],\n  \"b\": \"<x>/&\"\n}"
	if got != want {
		t.Errorf("Canonical =\n%s\nwant\n%s", got, want)
	}
}

func TestMaskUUIDs(t *testing.T) {
	if got := MaskUUIDs("Run 5b6c1a80-dd5e-11ee-9b0c-0242ac120002 x"); got != "Run <uuid> x" {
		t.Errorf("MaskUUIDs = %q", got)
	}
}

func TestNormalizeHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("Content-Type", "application/json; charset=UTF-8")
	h.Set("Location", "http://127.0.0.1:12345/repair_run/abc?x=1")
	h.Set("Allow", "GET, POST,OPTIONS")
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Methods", "PUT, GET")
	h.Set("Vary", "Origin")
	h.Set("Date", "now")
	h.Set("Cache-Control", "no-cache")
	got := NormalizeHeaders(h, nil)
	want := map[string]string{
		"Content-Type":                 "application/json;charset=utf-8",
		"Location":                     "/repair_run/abc?x=1",
		"Allow":                        "GET,OPTIONS,POST",
		"Access-Control-Allow-Origin":  "*",
		"Access-Control-Allow-Methods": "GET,PUT",
	}
	if len(got) != len(want) {
		t.Errorf("NormalizeHeaders = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	if got := NormalizeHeaders(h, []string{"cache-control"}); got["Cache-Control"] != "no-cache" {
		t.Errorf("extra header: %v", got)
	}
	if got := NormalizeHeaders(http.Header{"Location": {"/a/b"}}, nil); got["Location"] != "/a/b" {
		t.Errorf("relative Location: %v", got)
	}
	// Each server has its own ids.
	loc := http.Header{"Location": {"http://h:1/repair_run/5b6c1a80-dd5e-11ee-9b0c-0242ac120002"}}
	if got := NormalizeHeaders(loc, nil); got["Location"] != "/repair_run/<uuid>" {
		t.Errorf("Location with a UUID: %v", got)
	}
}

func TestMediaType(t *testing.T) {
	for in, want := range map[string]bool{
		"application/json": true, "application/json; charset=utf-8": true, "Application/JSON": true,
		"text/plain": false, "": false, "application/problem+json": true,
	} {
		if got := isJSON(in); got != want {
			t.Errorf("isJSON(%q) = %v", in, got)
		}
	}
}

// DefaultMaskedKeys that come from the view models must still be keys the views write.
func TestDefaultMaskedKeys_existInViews(t *testing.T) {
	files, err := filepath.Glob("../internal/api/view/*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no view files: %v", err)
	}
	keyRE := regexp.MustCompile(`json:"([^",]+)|\bo\.[a-zA-Z]+\("([^"]+)"`)
	keys := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range keyRE.FindAllStringSubmatch(string(b), -1) {
			keys[m[1]+m[2]] = true
		}
	}
	for _, k := range viewMaskedKeys {
		if !keys[k] {
			t.Errorf("masked key %q is no longer written by internal/api/view", k)
		}
	}
	for _, k := range viewMaskedKeys {
		found := false
		for _, d := range DefaultMaskedKeys {
			found = found || d == k
		}
		if !found {
			t.Errorf("view key %q missing from DefaultMaskedKeys", k)
		}
	}
}

func TestNormalize_unmaskKeys(t *testing.T) {
	a := `{"baseRange":{"start":1,"end":2},"tokenRanges":[{"start":1,"end":2}],"startTime":5}`
	b := `{"baseRange":{"start":1,"end":3},"tokenRanges":[{"start":1,"end":3}],"startTime":6}`
	assertSame(t, a, b, CompareOpts{})
	assertDiffer(t, a, b, CompareOpts{UnmaskKeys: []string{"baseRange"}})
	assertDiffer(t, a, b, CompareOpts{UnmaskKeys: []string{"tokenRanges"}})
	// Only the named keys come back: startTime stays masked.
	assertSame(t, a, strings.Replace(b, "3", "2", 2), CompareOpts{UnmaskKeys: []string{"baseRange", "tokenRanges"}})
	// A key masked by the case itself stays masked.
	assertSame(t, `{"x":1}`, `{"x":2}`, CompareOpts{MaskKeys: []string{"x"}, UnmaskKeys: []string{"x"}})
}

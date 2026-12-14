package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const testSpec = `{
  "openapi": "3.0.1",
  "info": {"title": "t", "version": "1"},
  "paths": {
    "/a": {
      "get": {"operationId": "getA", "responses": {"200": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/A"}}}}}},
      "delete": {"operationId": "deleteA", "responses": {"204": {"description": "gone"}}}
    },
    "/d": {
      "put": {"operationId": "putD", "requestBody": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/D"}}}}, "responses": {"200": {"description": "ok"}}}
    }
  },
  "components": {
    "schemas": {
      "A": {"type": "object", "properties": {"bs": {"type": "array", "items": {"$ref": "#/components/schemas/B"}}}},
      "B": {"type": "string"},
      "C": {"type": "object"},
      "D": {"allOf": [{"$ref": "#/components/schemas/E"}]},
      "E": {"type": "object", "properties": {"n": {"type": "integer", "format": "int64"}}, "additionalProperties": {"type": "integer"}}
    }
  }
}`

func parse(t *testing.T) map[string]any {
	t.Helper()
	var spec map[string]any
	if err := json.Unmarshal([]byte(testSpec), &spec); err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestTrim_keepsListedOperationsAndReferencedSchemas(t *testing.T) {
	out, err := trim(parse(t), []string{"getA", "putD"})
	if err != nil {
		t.Fatal(err)
	}
	paths := out["paths"].(map[string]any)
	if got := slices.Sorted(maps.Keys(paths)); !slices.Equal(got, []string{"/a", "/d"}) {
		t.Errorf("paths = %v", got)
	}
	if got := slices.Sorted(maps.Keys(paths["/a"].(map[string]any))); !slices.Equal(got, []string{"get"}) {
		t.Errorf("/a methods = %v, want [get]", got)
	}
	schemas := out["components"].(map[string]any)["schemas"].(map[string]any)
	if got := slices.Sorted(maps.Keys(schemas)); !slices.Equal(got, []string{"A", "B", "D", "E"}) {
		t.Errorf("schemas = %v, want [A B D E]", got)
	}
	if out["openapi"] != "3.0.1" || out["info"] == nil {
		t.Errorf("top-level keys not copied: %v", out)
	}
}

func TestTrim_dropsEmptyPathItems(t *testing.T) {
	out, err := trim(parse(t), []string{"getA"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := out["paths"].(map[string]any)["/d"]; ok {
		t.Error("/d kept with no listed operation")
	}
	schemas := out["components"].(map[string]any)["schemas"].(map[string]any)
	if got := slices.Sorted(maps.Keys(schemas)); !slices.Equal(got, []string{"A", "B"}) {
		t.Errorf("schemas = %v, want [A B]", got)
	}
}

func TestTrim_missingOperation(t *testing.T) {
	_, err := trim(parse(t), []string{"getA", "nope"})
	if err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("err = %v, want one naming nope", err)
	}
}

func TestTrim_danglingRef(t *testing.T) {
	spec := parse(t)
	delete(spec["components"].(map[string]any)["schemas"].(map[string]any), "B")
	if _, err := trim(spec, []string{"getA"}); err == nil {
		t.Fatal("want error for a $ref to a missing schema")
	}
}

func TestRun_deterministic(t *testing.T) {
	var outs [2][]byte
	for i := range outs {
		b, err := run([]byte(testSpec), []string{"getA", "putD"}, []byte(testOverrides))
		if err != nil {
			t.Fatal(err)
		}
		outs[i] = b
	}
	if !bytes.Equal(outs[0], outs[1]) {
		t.Error("output differs between runs")
	}
	if !bytes.HasSuffix(outs[0], []byte("}\n")) {
		t.Error("output lacks trailing newline")
	}
}

func TestParseOps(t *testing.T) {
	got := parseOps([]byte("b\n\n# comment\na  # trailing\n"))
	if !slices.Equal(got, []string{"b", "a"}) {
		t.Errorf("parseOps = %v", got)
	}
}

const testOverrides = `{
  "E": {"reason": "server sends a string", "properties": {"n": {"type": "string"}}}
}`

func TestApplyOverrides(t *testing.T) {
	out, err := trim(parse(t), []string{"putD"})
	if err != nil {
		t.Fatal(err)
	}
	if err := applyOverrides(out, []byte(testOverrides)); err != nil {
		t.Fatal(err)
	}
	e := out["components"].(map[string]any)["schemas"].(map[string]any)["E"].(map[string]any)
	n := e["properties"].(map[string]any)["n"].(map[string]any)
	if len(n) != 1 || n["type"] != "string" {
		t.Errorf("E.n = %v, want {type: string} replacing the whole property", n)
	}
}

func TestApplyOverrides_unknownTargets(t *testing.T) {
	for name, ov := range map[string]string{
		"schema not kept":  `{"C": {"reason": "r", "properties": {"x": {"type": "string"}}}}`,
		"no such property": `{"A": {"reason": "r", "properties": {"nope": {"type": "string"}}}}`,
		"no reason":        `{"A": {"properties": {"bs": {"type": "string"}}}}`,
	} {
		out, err := trim(parse(t), []string{"getA"})
		if err != nil {
			t.Fatal(err)
		}
		if err := applyOverrides(out, []byte(ov)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

// writeFile writes body to name in dir and returns its path.
func writeFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRunMain_writesTrimmedSpec(t *testing.T) {
	dir := t.TempDir()
	in := writeFile(t, dir, "openapi.json", testSpec)
	ops := writeFile(t, dir, "ops.txt", "getA\nputD # the repair call\n")
	ovs := writeFile(t, dir, "overrides.json", testOverrides)
	out := filepath.Join(dir, "out.json")
	var stderr bytes.Buffer
	if code := runMain([]string{"-in", in, "-ops", ops, "-overrides", ovs, "-out", out}, &stderr); code != 0 {
		t.Fatalf("exit = %d, stderr: %s", code, stderr.String())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	want, err := run([]byte(testSpec), []string{"getA", "putD"}, []byte(testOverrides))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("output file =\n%s\nwant\n%s", got, want)
	}
}

func TestRunMain_withoutOverrides(t *testing.T) {
	dir := t.TempDir()
	in := writeFile(t, dir, "openapi.json", testSpec)
	ops := writeFile(t, dir, "ops.txt", "getA\n")
	out := filepath.Join(dir, "out.json")
	var stderr bytes.Buffer
	if code := runMain([]string{"-in", in, "-ops", ops, "-out", out}, &stderr); code != 0 {
		t.Fatalf("exit = %d, stderr: %s", code, stderr.String())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(got, []byte(`"getA"`)) || bytes.Contains(got, []byte(`"putD"`)) {
		t.Errorf("output does not hold just getA:\n%s", got)
	}
}

func TestRunMain_missingFlags(t *testing.T) {
	for name, args := range map[string][]string{
		"none":    nil,
		"no -out": {"-in", "a", "-ops", "b"},
		"no -ops": {"-in", "a", "-out", "c"},
		"no -in":  {"-ops", "b", "-out", "c"},
		"unknown": {"-bogus"},
	} {
		var stderr bytes.Buffer
		if code := runMain(args, &stderr); code != 2 {
			t.Errorf("%s: exit = %d, want 2", name, code)
		}
		if !strings.Contains(stderr.String(), "-ops") {
			t.Errorf("%s: stderr lacks usage:\n%s", name, stderr.String())
		}
	}
}

func TestRunMain_unreadableInputs(t *testing.T) {
	dir := t.TempDir()
	in := writeFile(t, dir, "openapi.json", testSpec)
	ops := writeFile(t, dir, "ops.txt", "getA\n")
	missing := filepath.Join(dir, "missing")
	out := filepath.Join(dir, "out.json")
	for name, args := range map[string][]string{
		"-in":        {"-in", missing, "-ops", ops, "-out", out},
		"-ops":       {"-in", in, "-ops", missing, "-out", out},
		"-overrides": {"-in", in, "-ops", ops, "-overrides", missing, "-out", out},
		"-out":       {"-in", in, "-ops", ops, "-out", filepath.Join(missing, "out.json")},
	} {
		var stderr bytes.Buffer
		if code := runMain(args, &stderr); code != 1 {
			t.Errorf("%s: exit = %d, want 1", name, code)
		}
		if !strings.Contains(stderr.String(), missing) {
			t.Errorf("%s: stderr %q does not name %s", name, stderr.String(), missing)
		}
	}
}

func TestRun_errors(t *testing.T) {
	cases := map[string]struct {
		src, overrides, want string
		ops                  []string
	}{
		"invalid spec JSON":      {src: `{"paths":`, ops: []string{"getA"}, want: "parse spec"},
		"invalid overrides JSON": {src: testSpec, ops: []string{"getA"}, overrides: `{"A":`, want: "parse overrides"},
		"unknown override field": {src: testSpec, ops: []string{"getA"}, overrides: `{"A": {"reason": "r", "props": {}}}`, want: "parse overrides"},
		"override on missing schema": {src: testSpec, ops: []string{"getA"},
			overrides: `{"Nope": {"reason": "r", "properties": {"x": {}}}}`, want: "override Nope: no such schema"},
		"override on missing property": {src: testSpec, ops: []string{"getA"},
			overrides: `{"A": {"reason": "r", "properties": {"nope": {}}}}`, want: "override A.nope: no such property"},
		"dangling $ref": {src: strings.Replace(testSpec, `"B": {"type": "string"},`, "", 1), ops: []string{"getA"},
			want: `"#/components/schemas/B": no such schema`},
		"non-schema $ref": {src: strings.Replace(testSpec, "#/components/schemas/B", "#/components/responses/B", 1), ops: []string{"getA"},
			want: `unsupported $ref "#/components/responses/B"`},
		"path item not an object": {src: `{"paths": {"/x": []}}`, ops: []string{"getA"}, want: "path /x: not an object"},
	}
	for name, tc := range cases {
		var ovs []byte
		if tc.overrides != "" {
			ovs = []byte(tc.overrides)
		}
		_, err := run([]byte(tc.src), tc.ops, ovs)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one containing %q", name, err, tc.want)
		}
	}
}

func TestTrim_keepsPathLevelKeysAndTheirRefs(t *testing.T) {
	spec := parse(t)
	a := spec["paths"].(map[string]any)["/a"].(map[string]any)
	a["parameters"] = []any{map[string]any{"name": "p", "schema": map[string]any{"$ref": "#/components/schemas/C"}}}
	out, err := trim(spec, []string{"getA"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := out["paths"].(map[string]any)["/a"].(map[string]any)["parameters"]; !ok {
		t.Error("path-level parameters dropped")
	}
	schemas := out["components"].(map[string]any)["schemas"].(map[string]any)
	if _, ok := schemas["C"]; !ok {
		t.Error("schema C referenced from path-level parameters dropped")
	}
}

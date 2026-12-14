package main

import (
	"bytes"
	"encoding/json"
	"maps"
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

// Command trim reduces the Management API OpenAPI document to the listed operations and the
// component schemas they reference, so that the generated client holds only what Reaper calls.
//
//	go run ./internal/management/mgmtapi/gen/trim -in openapi.json -ops operations.txt -out openapi.trimmed.json
//
// The output has sorted keys and a trailing newline, so repeated runs are byte-identical.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
)

const schemaRefPrefix = "#/components/schemas/"

// httpMethods are the OpenAPI 3.0 path item keys that hold an operation.
var httpMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

func main() {
	in := flag.String("in", "", "input OpenAPI JSON")
	opsFile := flag.String("ops", "", "file with one operationId per line")
	out := flag.String("out", "", "output file")
	flag.Parse()
	if *in == "" || *opsFile == "" || *out == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := runFiles(*in, *opsFile, *out); err != nil {
		fmt.Fprintln(os.Stderr, "trim:", err)
		os.Exit(1)
	}
}

func runFiles(in, opsFile, out string) error {
	src, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	opsData, err := os.ReadFile(opsFile)
	if err != nil {
		return err
	}
	b, err := run(src, parseOps(opsData))
	if err != nil {
		return err
	}
	return os.WriteFile(out, b, 0o644)
}

// parseOps reads one operationId per line. Text after '#' and blank lines are ignored.
func parseOps(data []byte) []string {
	var ops []string
	for line := range strings.Lines(string(data)) {
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		if line = strings.TrimSpace(line); line != "" {
			ops = append(ops, line)
		}
	}
	return ops
}

// run trims the JSON document src and returns it indented with sorted keys.
func run(src []byte, ops []string) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber() // keep numbers exactly as written
	var spec map[string]any
	if err := dec.Decode(&spec); err != nil {
		return nil, fmt.Errorf("parse spec: %w", err)
	}
	trimmed, err := trim(spec, ops)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(trimmed); err != nil { // Encode sorts map keys and ends with '\n'
		return nil, err
	}
	return buf.Bytes(), nil
}

// trim keeps the path item operations whose operationId is in ops, drops path items left
// empty, and keeps the component schemas reachable through "$ref" from the kept operations.
// Other top-level keys are copied unchanged. It fails if an operationId in ops is missing or a
// "$ref" points at a schema that does not exist.
func trim(spec map[string]any, ops []string) (map[string]any, error) {
	want := map[string]bool{}
	for _, op := range ops {
		want[op] = true
	}
	found := map[string]bool{}

	paths, _ := spec["paths"].(map[string]any)
	keptPaths := map[string]any{}
	var refs []string
	for p, raw := range paths {
		item, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("path %s: not an object", p)
		}
		kept := map[string]any{}
		for _, m := range httpMethods {
			op, ok := item[m].(map[string]any)
			if !ok {
				continue
			}
			id, _ := op["operationId"].(string)
			if !want[id] {
				continue
			}
			found[id] = true
			kept[m] = op
			refs = collectRefs(op, refs)
		}
		if len(kept) == 0 {
			continue
		}
		// Path-level keys that are not operations (summary, parameters, ...) stay.
		for k, v := range item {
			if !slices.Contains(httpMethods, k) {
				kept[k] = v
				refs = collectRefs(v, refs)
			}
		}
		keptPaths[p] = kept
	}
	var missing []string
	for _, op := range ops {
		if !found[op] {
			missing = append(missing, op)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("operationIds not in spec: %s", strings.Join(missing, ", "))
	}

	components, _ := spec["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	keptSchemas := map[string]any{}
	for len(refs) > 0 {
		ref := refs[len(refs)-1]
		refs = refs[:len(refs)-1]
		name, ok := strings.CutPrefix(ref, schemaRefPrefix)
		if !ok {
			return nil, fmt.Errorf("unsupported $ref %q", ref)
		}
		if _, done := keptSchemas[name]; done {
			continue
		}
		s, ok := schemas[name]
		if !ok {
			return nil, fmt.Errorf("$ref %q: no such schema", ref)
		}
		keptSchemas[name] = s
		refs = collectRefs(s, refs)
	}

	out := map[string]any{}
	for k, v := range spec {
		out[k] = v
	}
	out["paths"] = keptPaths
	if components != nil {
		c := map[string]any{}
		for k, v := range components {
			c[k] = v
		}
		c["schemas"] = keptSchemas
		out["components"] = c
	}
	return out, nil
}

// collectRefs appends every "$ref" string found anywhere in v to refs. Walking the whole value
// covers properties, items, allOf/oneOf/anyOf, additionalProperties, request bodies and
// responses alike.
func collectRefs(v any, refs []string) []string {
	switch v := v.(type) {
	case map[string]any:
		for k, child := range v {
			if s, ok := child.(string); ok && k == "$ref" {
				refs = append(refs, s)
				continue
			}
			refs = collectRefs(child, refs)
		}
	case []any:
		for _, child := range v {
			refs = collectRefs(child, refs)
		}
	}
	return refs
}

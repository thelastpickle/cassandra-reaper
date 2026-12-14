// Command trim reduces the Management API OpenAPI document to the listed operations and the
// component schemas they reference, so that the generated client holds only what Reaper calls.
//
//	go run ./internal/management/mgmtapi/gen/trim -in openapi.json -ops operations.txt \
//		-overrides overrides.json -out openapi.trimmed.json
//
// The optional overrides file corrects property schemas that disagree with what the server
// actually sends (see applyOverrides).
//
// The output has sorted keys and a trailing newline, so repeated runs are byte-identical.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

const schemaRefPrefix = "#/components/schemas/"

// httpMethods are the OpenAPI 3.0 path item keys that hold an operation.
var httpMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

func main() {
	os.Exit(runMain(os.Args[1:], os.Stderr))
}

// runMain parses the flags, trims the spec and returns the exit code: 2 for bad or missing
// flags, 1 when a file cannot be read, parsed or written, 0 on success.
func runMain(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("trim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "", "input OpenAPI JSON")
	opsFile := fs.String("ops", "", "file with one operationId per line")
	overrides := fs.String("overrides", "", "optional JSON file of property schema overrides")
	out := fs.String("out", "", "output file")
	if err := fs.Parse(args); err != nil {
		return 2 // the flag package already printed the error and usage
	}
	if *in == "" || *opsFile == "" || *out == "" {
		fs.Usage()
		return 2
	}
	if err := runFiles(*in, *opsFile, *overrides, *out); err != nil {
		fmt.Fprintln(stderr, "trim:", err)
		return 1
	}
	return 0
}

func runFiles(in, opsFile, overridesFile, out string) error {
	src, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	opsData, err := os.ReadFile(opsFile)
	if err != nil {
		return err
	}
	var overrides []byte
	if overridesFile != "" {
		if overrides, err = os.ReadFile(overridesFile); err != nil {
			return err
		}
	}
	b, err := run(src, parseOps(opsData), overrides)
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

// run trims the JSON document src, applies overrides (may be nil) and returns the result
// indented with sorted keys.
func run(src []byte, ops []string, overrides []byte) ([]byte, error) {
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
	if overrides != nil {
		if err := applyOverrides(trimmed, overrides); err != nil {
			return nil, err
		}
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

// override replaces whole property schemas of one component schema.
type override struct {
	Reason     string                     `json:"reason"`
	Properties map[string]json.RawMessage `json:"properties"`
}

// applyOverrides replaces property schemas in the trimmed spec. data maps a schema name to
// {"reason": "...", "properties": {"prop": <schema>}}; each listed property schema is replaced
// as a whole. Every override needs a reason, and its schema and properties must exist in the
// trimmed spec, so that a spec upgrade that fixes or renames them fails loudly.
func applyOverrides(spec map[string]any, data []byte) error {
	var ovs map[string]override
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ovs); err != nil {
		return fmt.Errorf("parse overrides: %w", err)
	}
	components, _ := spec["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	for name, ov := range ovs {
		if strings.TrimSpace(ov.Reason) == "" {
			return fmt.Errorf("override %s: missing reason", name)
		}
		schema, ok := schemas[name].(map[string]any)
		if !ok {
			return fmt.Errorf("override %s: no such schema in the trimmed spec", name)
		}
		props, _ := schema["properties"].(map[string]any)
		for prop, raw := range ov.Properties {
			if _, ok := props[prop]; !ok {
				return fmt.Errorf("override %s.%s: no such property", name, prop)
			}
			pd := json.NewDecoder(bytes.NewReader(raw))
			pd.UseNumber()
			var v any
			if err := pd.Decode(&v); err != nil {
				return fmt.Errorf("override %s.%s: %w", name, prop, err)
			}
			props[prop] = v
		}
	}
	return nil
}

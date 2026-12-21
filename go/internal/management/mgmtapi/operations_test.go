package mgmtapi

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
)

// readList reads a list file with one entry per line. Text after '#' is a comment and
// blank lines are skipped.
func readList(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []string
	for line := range strings.Lines(string(data)) {
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}
	return out
}

func TestOperations_lists(t *testing.T) {
	kept := readList(t, "gen/operations.txt")
	dropped := readList(t, "gen/dropped.txt")

	if !slices.IsSorted(kept) {
		t.Errorf("gen/operations.txt is not sorted: %v", kept)
	}
	for _, k := range kept {
		if slices.Contains(dropped, k) {
			t.Errorf("%s is both kept and dropped", k)
		}
	}
}

func TestOperations_inSpec(t *testing.T) {
	data, err := os.ReadFile("openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Paths map[string]map[string]struct {
			OperationID string `json:"operationId"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, item := range spec.Paths {
		for _, op := range item {
			ids[op.OperationID] = true
		}
	}
	for _, op := range readList(t, "gen/operations.txt") {
		if !ids[op] {
			t.Errorf("operation %s not in openapi.json", op)
		}
	}
}

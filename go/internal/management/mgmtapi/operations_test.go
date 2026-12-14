package mgmtapi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// javaProxyDir holds the Java classes whose Management API calls this package must cover.
const javaProxyDir = "../../../../src/server/src/main/java/io/cassandrareaper/management/http"

var javaProxyFiles = []string{
	"HttpCassandraManagementProxy.java",
	"HttpManagementConnectionFactory.java",
}

var apiClientCall = regexp.MustCompile(`apiClient\.(\w+)\(`)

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

func javaCalls(t *testing.T) []string {
	t.Helper()
	set := map[string]bool{}
	for _, f := range javaProxyFiles {
		src, err := os.ReadFile(filepath.Join(javaProxyDir, f))
		if err != nil {
			t.Fatalf("read Java source: %v", err)
		}
		for _, m := range apiClientCall.FindAllStringSubmatch(string(src), -1) {
			set[m[1]] = true
		}
	}
	return slices.Sorted(func(yield func(string) bool) {
		for k := range set {
			if !yield(k) {
				return
			}
		}
	})
}

func TestOperations_matchJava(t *testing.T) {
	java := javaCalls(t)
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
	union := slices.Sorted(slices.Values(append(slices.Clone(kept), dropped...)))
	union = slices.Compact(union)
	if !slices.Equal(java, union) {
		t.Errorf("Java apiClient calls differ from operations.txt + dropped.txt\njava:   %v\nlisted: %v", java, union)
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

package contract

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestReport_writeFileRoundTrip(t *testing.T) {
	var rep Report
	rep.Add(CaseResult{Name: "a", Result: ResultPass,
		Java: Side{Status: 200, Headers: map[string]string{"Content-Type": "application/json"}, Body: "[]"},
		Go:   Side{Status: 200, Headers: map[string]string{"Content-Type": "application/json"}, Body: "[]"}})
	rep.Add(CaseResult{Name: "b", Result: ResultExpectedDifferent, Reason: "dropped: snapshots",
		Java: Side{Status: 200}, Go: Side{Status: 404}, Problems: []string{"p"}, Diff: "--- java\n+++ go\n"})
	path := filepath.Join(t.TempDir(), "sub", "contract-report.json")
	if err := rep.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var back Report
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back.Cases, rep.Cases) {
		t.Errorf("round trip:\n%+v\nwant\n%+v", back.Cases, rep.Cases)
	}
	var raw map[string][]map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	c := raw["cases"][1]
	for _, k := range []string{"name", "result", "reason", "java", "go", "diff", "problems"} {
		if _, ok := c[k]; !ok {
			t.Errorf("case lacks %q: %v", k, c)
		}
	}
	for _, k := range []string{"status", "headers", "body"} {
		if _, ok := raw["cases"][0]["java"].(map[string]any)[k]; !ok {
			t.Errorf("side lacks %q", k)
		}
	}
	if rep.Failed() != 0 {
		t.Errorf("Failed = %d", rep.Failed())
	}
	rep.Add(CaseResult{Name: "c", Result: ResultFail})
	if rep.Failed() != 1 {
		t.Errorf("Failed = %d", rep.Failed())
	}
}

func TestReport_writeFileError(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (&Report{}).WriteFile(filepath.Join(file, "x.json")); err == nil {
		t.Error("want error writing under a file")
	}
}

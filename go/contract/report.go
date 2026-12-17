package contract

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Case results.
const (
	ResultPass              = "pass"
	ResultFail              = "fail"
	ResultExpectedDifferent = "expected-different"
)

// Side is one server's answer as the report shows it.
type Side struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"` // the compared headers, normalised
	Body    string            `json:"body"`    // raw, truncated to 64 KiB
}

// CaseResult is the outcome of one case.
type CaseResult struct {
	Name     string   `json:"name"`
	Result   string   `json:"result"`
	Reason   string   `json:"reason,omitempty"` // of an expected difference
	Problems []string `json:"problems,omitempty"`
	Java     Side     `json:"java"`
	Go       Side     `json:"go"`
	Diff     string   `json:"diff,omitempty"` // unified diff of the normalised bodies
}

// String is the test-log form: result, problems and the diff.
func (r CaseResult) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s: %s", r.Name, r.Result)
	if r.Reason != "" {
		fmt.Fprintf(&b, " (%s)", r.Reason)
	}
	for _, p := range r.Problems {
		fmt.Fprintf(&b, "\n  %s", p)
	}
	if r.Diff != "" {
		b.WriteString("\n")
		b.WriteString(r.Diff)
	}
	return b.String()
}

// Report collects the results of a run; Add is safe for concurrent use.
type Report struct {
	mu    sync.Mutex
	Cases []CaseResult `json:"cases"`
}

// Add appends a result.
func (r *Report) Add(c CaseResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Cases = append(r.Cases, c)
}

// Failed counts the failed cases.
func (r *Report) Failed() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.Cases {
		if c.Result == ResultFail {
			n++
		}
	}
	return n
}

// WriteFile writes the report as indented JSON, creating the directory if needed.
func (r *Report) WriteFile(path string) error {
	r.mu.Lock()
	b, err := json.MarshalIndent(r, "", "  ")
	r.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

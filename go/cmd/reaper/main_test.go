package main

import (
	"bytes"
	"strings"
	"testing"
)

// validEnviron is the smallest environment the startup guards accept.
func validEnviron(t *testing.T) []string {
	return []string{"REAPER_HTTP_MANAGEMENT_ENABLE=true", "REAPER_MEMORY_STORAGE_DIRECTORY=" + t.TempDir()}
}

func TestRun_DefaultVersionIsDev(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(validEnviron(t), &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q", code, errOut.String())
	}
	if got, want := out.String(), "reaper dev\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestRun_PrintsInjectedVersion(t *testing.T) {
	old := version
	version = "1.2.3"
	t.Cleanup(func() { version = old })
	var out, errOut bytes.Buffer
	run(validEnviron(t), &out, &errOut)
	if got, want := out.String(), "reaper 1.2.3\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestRun_refusesJMX(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(nil, &out, &errOut); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if got := errOut.String(); !strings.HasPrefix(got, "reaper: REAPER_HTTP_MANAGEMENT_ENABLE:") || !strings.HasSuffix(got, "\n") {
		t.Errorf("stderr = %q, want the JMX refusal", got)
	}
	if got, want := out.String(), "reaper dev\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

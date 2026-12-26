package imagetest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func writeDockerfile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "Dockerfile")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDockerfileEnv(t *testing.T) {
	p := writeDockerfile(t, "FROM x\nRUN y\nENV A=1 \\\n    B=\"two words\" \\\n    C='' \\\n    D=x=y\nENV E=later\n")
	got, err := DockerfileEnv(p)
	if err != nil {
		t.Fatal(err)
	}
	want := [][2]string{{"A", "1"}, {"B", "two words"}, {"C", ""}, {"D", "x=y"}}
	if !slices.Equal(got, want) {
		t.Errorf("DockerfileEnv = %q, want %q (first block only, in order, unquoted)", got, want)
	}
}

func TestDockerfileEnv_errors(t *testing.T) {
	for body, want := range map[string]string{
		"FROM x\n":                "no ENV block",
		"ENV A=1 \\\n    B\n":     "ENV line without '='",
		"FROM x\nENV \\\n  A=1\n": "ENV line without '='",
	} {
		if _, err := DockerfileEnv(writeDockerfile(t, body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("DockerfileEnv(%q) = %v, want an error containing %q", body, err, want)
		}
	}
	if _, err := DockerfileEnv(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a missing Dockerfile: no error")
	}
}

func TestNewRunner_env(t *testing.T) {
	r, err := NewRunner(filepath.Dir(writeDockerfile(t, "ENV A=1 \\\n  B=2\n")))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Env(); len(got) != 2 || got["A"] != "1" || got["B"] != "2" {
		t.Errorf("Env = %v, want A=1 B=2", got)
	}
	if !filepath.IsAbs(r.dir) {
		t.Errorf("dir %q is not absolute", r.dir)
	}
}

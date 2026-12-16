package config

import (
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// dockerDir holds the Java image's Dockerfile, cassandra-reaper.yml and configure-*.sh.
const dockerDir = "../../../src/server/src/main/docker"

var dockerVarRE = regexp.MustCompile(`\b(REAPER_[A-Z0-9_]+|JWT_SECRET)\b`)

func TestKnownVars_dockerScripts(t *testing.T) {
	scripts, err := filepath.Glob(filepath.Join(dockerDir, "configure-*.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if len(scripts) == 0 {
		t.Fatalf("no configure-*.sh in %s", dockerDir)
	}
	files := append([]string{filepath.Join(dockerDir, "Dockerfile"), filepath.Join(dockerDir, "cassandra-reaper.yml")}, scripts...)
	unknown := map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		for _, name := range dockerVarRE.FindAllString(string(b), -1) {
			if !IsKnownVar(name) {
				unknown[name] = true
			}
		}
	}
	if len(unknown) > 0 {
		names := make([]string, 0, len(unknown))
		for n := range unknown {
			names = append(names, n)
		}
		sort.Strings(names)
		t.Errorf("unknown variables in the Docker scripts: %s; add to SupportedVars (RGO-02) or IgnoredVars (RGO-03)",
			strings.Join(names, ", "))
	}
}

// dockerfileEnv parses the Java image's Dockerfile ENV block into name -> unquoted value.
func dockerfileEnv(t *testing.T) map[string]string {
	t.Helper()
	return dockerfileEnvAt(t, filepath.Join(dockerDir, "Dockerfile"))
}

// dockerfileEnvAt parses the first ENV block of the Dockerfile at path (one NAME=value per
// line, joined with backslashes) into name -> unquoted value.
func dockerfileEnvAt(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	env := map[string]string{}
	in := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !in {
			if !strings.HasPrefix(line, "ENV ") {
				continue
			}
			in = true
			line = strings.TrimSpace(strings.TrimPrefix(line, "ENV "))
		}
		cont := strings.HasSuffix(line, `\`)
		line = strings.TrimSpace(strings.TrimSuffix(line, `\`))
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("%s: ENV line without '=': %q", path, line)
		}
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		env[name] = value
		if !cont {
			break
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if len(env) == 0 {
		t.Fatalf("no ENV block in %s", path)
	}
	return env
}

func TestKnownVars_imageDefaults(t *testing.T) {
	env := dockerfileEnv(t)
	for _, list := range [][]VarSpec{SupportedVars, IgnoredVars} {
		for _, v := range list {
			if v.Prefix {
				continue
			}
			if img, ok := env[v.Name]; ok && img != v.Default {
				t.Errorf("%s: table default %q, Dockerfile %q", v.Name, v.Default, img)
			}
		}
	}
	for name, img := range env {
		isPrefixed := slices.ContainsFunc(IgnoredVars, func(v VarSpec) bool { return v.Prefix && strings.HasPrefix(name, v.Name) })
		if !isPrefixed {
			continue
		}
		if def, ok := IgnoredPrefixDefaults[name]; !ok || def != img {
			t.Errorf("%s: IgnoredPrefixDefaults %q (listed %v), Dockerfile %q", name, def, ok, img)
		}
	}
	for name := range IgnoredPrefixDefaults {
		if _, ok := env[name]; !ok {
			t.Errorf("%s: in IgnoredPrefixDefaults but not in the Dockerfile ENV block", name)
		}
	}
}

func TestKnownVars_noOverlap(t *testing.T) {
	seen := map[string]bool{}
	for _, v := range SupportedVars {
		if v.Prefix {
			t.Errorf("%s: supported entries must be exact names", v.Name)
		}
		if seen[v.Name] {
			t.Errorf("%s: listed twice in SupportedVars", v.Name)
		}
		seen[v.Name] = true
		if ignoredVar(v.Name) {
			t.Errorf("%s: both supported and ignored", v.Name)
		}
	}
	for _, v := range IgnoredVars {
		if v.Prefix && !strings.HasSuffix(v.Name, "_") {
			t.Errorf("%s: ignored prefix must end in _", v.Name)
		}
	}
}

func TestIsKnownVar(t *testing.T) {
	for _, n := range []string{"REAPER_STORAGE_TYPE", "JWT_SECRET", "REAPER_CASS_KEYSPACE", "JAVA_OPTS", "REAPER_SERVER_TLS_ENABLE"} {
		if !IsKnownVar(n) {
			t.Errorf("IsKnownVar(%q) = false", n)
		}
	}
	for _, n := range []string{"REAPER_NOPE", "REAPER_CASS", "PATH"} {
		if IsKnownVar(n) {
			t.Errorf("IsKnownVar(%q) = true", n)
		}
	}
	if !slices.ContainsFunc(SupportedVars, func(v VarSpec) bool { return v.Name == "REAPER_REPAIR_PARALELLISM" }) {
		t.Error("REAPER_REPAIR_PARALELLISM (sic) missing")
	}
}

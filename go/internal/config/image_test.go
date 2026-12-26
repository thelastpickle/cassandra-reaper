package config

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

const (
	javaImageDir      = "testdata/java-image"
	javaImageTemplate = javaImageDir + "/cassandra-reaper.yml"
	templateSourceTag = "# Source: src/server/src/main/docker/cassandra-reaper.yml, master 86623305"
)

func emptyEnv(string) (string, bool) { return "", false }

func mapEnv(m map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) { v, ok := m[name]; return v, ok }
}

func TestImageEnvDefaults_matchJavaDockerfile(t *testing.T) {
	want := dockerfileEnvAt(t, javaImageDir+"/Dockerfile")
	if !maps.Equal(imageEnvDefaults, want) {
		for k, v := range want {
			if got, ok := imageEnvDefaults[k]; !ok || got != v {
				t.Errorf("%s: imageEnvDefaults %q (present %v), Java Dockerfile %q", k, got, ok, v)
			}
		}
		for k := range imageEnvDefaults {
			if _, ok := want[k]; !ok {
				t.Errorf("%s: in imageEnvDefaults, not in the Java Dockerfile", k)
			}
		}
	}
}

func TestImageEnvDefaults_matchGoDockerfile(t *testing.T) {
	want := dockerfileEnvAt(t, goDockerfile)
	want["JAVA_OPTS"] = ""
	if !maps.Equal(imageEnvDefaults, want) {
		t.Errorf("imageEnvDefaults differs from go/Dockerfile's ENV block plus JAVA_OPTS")
	}
}

func TestImageEnv(t *testing.T) {
	get := ImageEnv(mapEnv(map[string]string{"REAPER_STORAGE_TYPE": "cassandra", "REAPER_AUTH_USER": ""}))
	for _, tc := range []struct {
		name  string
		value string
		ok    bool
	}{
		{"REAPER_STORAGE_TYPE", "cassandra", true},
		{"REAPER_AUTH_USER", "", true},
		{"REAPER_SERVER_APP_PORT", "8080", true},
		{"REAPER_JMX_PORTS", "{}", true},
		{"REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT", `"%-6level [%d] [%t] %logger{5} - %msg %n"`, true},
		{"JWT_SECRET", "", false},
		{"REAPER_SCHEDULE_RETRY_DELAY", "", false},
		{"REAPER_SCHEDULE_RETRY_ON_ERROR", "", false},
		{"REAPER_SERVER_TLS_ENABLE", "", false},
		{"JMX_ADDRESS_TRANSLATOR_TYPE", "", false},
	} {
		if v, ok := get(tc.name); v != tc.value || ok != tc.ok {
			t.Errorf("%s = %q, %v; want %q, %v", tc.name, v, ok, tc.value, tc.ok)
		}
	}

	// Set to "" wins over the default; unset takes it.
	if v, ok := ImageEnv(mapEnv(map[string]string{"REAPER_STORAGE_TYPE": ""}))("REAPER_STORAGE_TYPE"); v != "" || !ok {
		t.Errorf(`REAPER_STORAGE_TYPE="" gives %q, %v`, v, ok)
	}
	if v, ok := ImageEnv(emptyEnv)("REAPER_STORAGE_TYPE"); v != "memory" || !ok {
		t.Errorf("unset REAPER_STORAGE_TYPE gives %q, %v", v, ok)
	}
	if v, ok := ImageEnv(emptyEnv)("REAPER_AUTH_USER"); v != "" || !ok {
		t.Errorf("unset REAPER_AUTH_USER gives %q, %v", v, ok)
	}
}

func TestEmbeddedTemplate_matchesJava(t *testing.T) {
	java, err := os.ReadFile(javaImageTemplate)
	if err != nil {
		t.Fatal(err)
	}
	var kept [][]byte
	var source []byte
	for _, line := range bytes.SplitAfter(embeddedTemplate, []byte("\n")) {
		if bytes.HasPrefix(line, []byte(templateSourceTag)) {
			if source != nil {
				t.Fatal("two source lines in the embedded template")
			}
			source = line
			continue
		}
		kept = append(kept, line)
	}
	if source == nil {
		t.Fatal("the embedded template has no source line")
	}
	if bytes.Contains(source, []byte("${")) {
		t.Errorf("the source line holds ${, which substitution would read: %q", source)
	}
	if got := bytes.Join(kept, nil); !bytes.Equal(got, java) {
		t.Errorf("the embedded template, without its source line, differs from %s", javaImageTemplate)
	}
	out, err := Substitute(DecodeSource(embeddedTemplate), ImageEnv(emptyEnv))
	if err != nil {
		t.Fatalf("Substitute: %v", err)
	}
	if _, err := yamldoc.Parse([]byte(out)); err != nil {
		t.Fatalf("Parse: %v", err)
	}
}

func TestLoadImageTemplate(t *testing.T) {
	dir := t.TempDir()

	file := filepath.Join(dir, "cassandra-reaper.yml")
	content := []byte("a: 1\nb: [x]") // no final newline
	if err := os.WriteFile(file, content, 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadImageTemplate(file); err != nil || !bytes.Equal(got, content) {
		t.Errorf("LoadImageTemplate(file) = %q, %v; want the file verbatim", got, err)
	}

	empty := filepath.Join(dir, "empty.yml")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadImageTemplate(empty); err != nil || len(got) != 0 {
		t.Errorf("LoadImageTemplate(empty file) = %q, %v; want empty", got, err)
	}

	if got, err := LoadImageTemplate(filepath.Join(dir, "missing.yml")); err != nil || !bytes.Equal(got, embeddedTemplate) {
		t.Errorf("LoadImageTemplate(missing) = %d bytes, %v; want the embedded template", len(got), err)
	}
	if got, err := LoadImageTemplate(filepath.Join(dir, "nodir", "x.yml")); err != nil || !bytes.Equal(got, embeddedTemplate) {
		t.Errorf("LoadImageTemplate(missing dir) = %d bytes, %v; want the embedded template", len(got), err)
	}

	if _, err := LoadImageTemplate(dir); err == nil || !strings.Contains(err.Error(), dir) {
		t.Errorf("LoadImageTemplate(directory) error = %v; want one naming %s", err, dir)
	}

	if os.Geteuid() != 0 {
		locked := filepath.Join(dir, "locked.yml")
		if err := os.WriteFile(locked, content, 0o000); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadImageTemplate(locked); err == nil || !strings.Contains(err.Error(), locked) {
			t.Errorf("LoadImageTemplate(mode 000) error = %v; want one naming %s", err, locked)
		}
	}
}

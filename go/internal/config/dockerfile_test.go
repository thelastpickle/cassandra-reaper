package config

import (
	"reflect"
	"testing"
)

// The image's ENV block (go/Dockerfile) must stay in step with the Go defaults: every variable
// known, no ignored-variable warning, and the same Config as an empty environment.
const goDockerfile = "../../Dockerfile"

func TestDockerfileEnv_knownAndDefault(t *testing.T) {
	env := dockerfileEnvAt(t, goDockerfile)
	supported := map[string]string{}
	for _, v := range SupportedVars {
		supported[v.Name] = v.Default
	}
	for name, value := range env {
		if !IsKnownVar(name) {
			t.Errorf("%s: unknown to Go Reaper", name)
			continue
		}
		if def, ok := supported[name]; ok && value != def {
			t.Errorf("%s = %q, Go default is %q", name, value, def)
		}
	}

	lookup := func(name string) (string, bool) { v, ok := env[name]; return v, ok }
	got, _, err := Load(lookup)
	if err != nil {
		t.Fatalf("Load(Dockerfile env): %v", err)
	}
	want, _, err := Load(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("Load(empty env): %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Load(Dockerfile env) differs from the defaults:\n got %+v\nwant %+v", got, want)
	}

	environ := make([]string, 0, len(env))
	for k, v := range env {
		environ = append(environ, k+"="+v)
	}
	if w := IgnoredVarWarnings(environ, got); len(w) != 0 {
		t.Errorf("ignored-variable warnings for the image's own ENV: %+v", w)
	}
}

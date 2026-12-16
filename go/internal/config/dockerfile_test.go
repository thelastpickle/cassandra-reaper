package config

import (
	"reflect"
	"testing"
)

// The image's ENV block (go/Dockerfile) must stay in step with the Java image's and with the
// Go defaults: every variable known, Java's value for each, no ignored-variable warning, and
// the same Config as an empty environment.
const goDockerfile = "../../Dockerfile"

// javaOnlyVars are the Java image's ENV variables the Go image leaves out on purpose.
var javaOnlyVars = map[string]string{
	"JAVA_OPTS": "no JVM",
}

func TestDockerfileEnv_matchesJavaImage(t *testing.T) {
	goEnv := dockerfileEnvAt(t, goDockerfile)
	javaEnv := dockerfileEnv(t)
	for name, want := range javaEnv {
		if _, skip := javaOnlyVars[name]; skip {
			if _, ok := goEnv[name]; ok {
				t.Errorf("%s: set in go/Dockerfile but left out on purpose (%s)", name, javaOnlyVars[name])
			}
			continue
		}
		got, ok := goEnv[name]
		if !ok {
			t.Errorf("%s: in the Java image's ENV but not in go/Dockerfile", name)
			continue
		}
		if got != want {
			t.Errorf("%s = %q, Java image has %q", name, got, want)
		}
	}
	for name := range goEnv {
		if _, ok := javaEnv[name]; !ok {
			t.Errorf("%s: in go/Dockerfile but not in the Java image's ENV", name)
		}
	}
}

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

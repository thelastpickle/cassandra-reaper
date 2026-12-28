package config

import (
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/imagetest"
)

// imageScripts are the scripts render.sh runs, in its order; they read their variables when
// they run (their heredocs are unquoted), the template's are read later by Substitute.
var imageScripts = []string{
	"configure-authentication.sh",
	"configure-persistence.sh",
	"configure-metrics.sh",
	"configure-server.sh",
}

// imageMatrixOut are the names TestImageCases_coverEveryVariable does not require a case to
// set, with the reason.
var imageMatrixOut = map[string]string{
	// The scripts' own variables, not the environment's.
	"mapping":  "a configure-persistence.sh loop variable",
	"mappings": "a configure-persistence.sh array",
	// Read only by configure-jmx-credentials.sh, which render.sh leaves out (the spec leaves
	// JMX credentials out of Docker mode). That script also reads
	// CRYPTO_SYSTEM_PROPERTY_SECRET, which is not in the ENV block.
	"REAPER_JMX_CREDENTIALS":   "read only by configure-jmx-credentials.sh",
	"REAPER_JMX_AUTH_USERNAME": "read only by configure-jmx-credentials.sh",
	"REAPER_JMX_AUTH_PASSWORD": "read only by configure-jmx-credentials.sh",
}

var (
	templateVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	scriptVarRe   = regexp.MustCompile(`\$\{?([A-Za-z_][A-Za-z0-9_]*)`)
)

// imageVar is what a variable reads as in the Java image when no case sets it: the ENV block's
// value, or the template's ${X:-d} defaults (JWT_SECRET has two, one in a comment). Empty
// defs means unset.
type imageVar struct {
	defs []string
}

// imageVariables returns every variable the Java template and the four scripts read, and every
// name of the Java Dockerfile's ENV block, each with its defaults.
func imageVariables(t *testing.T) map[string]imageVar {
	t.Helper()
	vars := map[string]imageVar{}
	add := func(name, def string, ok bool) {
		v := vars[name]
		if ok && !slices.Contains(v.defs, def) {
			v.defs = append(v.defs, def)
		}
		vars[name] = v
	}
	env := dockerfileEnvAt(t, filepath.Join(javaImageDir, "Dockerfile"))
	for name, v := range env {
		add(name, v, true)
	}
	src := string(readJavaTemplate(t))
	for _, m := range templateVarRe.FindAllStringSubmatchIndex(src, -1) {
		name := src[m[2]:m[3]]
		_, inEnv := env[name]
		add(name, src[max(m[4], 0):max(m[5], 0)], m[4] >= 0 && !inEnv)
	}
	for _, s := range imageScripts {
		b, err := os.ReadFile(filepath.Join(javaImageDir, s))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range scriptVarRe.FindAllStringSubmatch(string(b), -1) {
			add(m[1], "", false)
		}
	}
	return vars
}

// TestImageCases_coverEveryVariable checks that, for every variable the template and the
// scripts read (and every name of the ENV block), some case of testdata/image sets it to a
// value other than its default.
func TestImageCases_coverEveryVariable(t *testing.T) {
	vars := imageVariables(t)
	for name := range imageMatrixOut {
		if _, ok := vars[name]; !ok {
			t.Errorf("imageMatrixOut lists %s, which no script, template or ENV line has", name)
		}
	}
	cases := readImageCases(t)
	var uncovered []string
	for name, v := range vars {
		if _, out := imageMatrixOut[name]; out {
			continue
		}
		covered := slices.ContainsFunc(cases, func(c imageCase) bool {
			got, set := c.env[name]
			return set && !slices.Contains(v.defs, got)
		})
		if !covered {
			uncovered = append(uncovered, name)
		}
	}
	slices.Sort(uncovered)
	for _, name := range uncovered {
		t.Errorf("no case sets %s to a value other than its defaults %q", name, vars[name].defs)
	}
	for _, want := range []string{"REAPER_SERVER_APP_PORT", "JWT_SECRET", "REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING", "REAPER_SCHEDULE_RETRY_DELAY"} {
		if _, ok := vars[want]; !ok {
			t.Errorf("the variable scan missed %s", want)
		}
	}
	if v := vars["REAPER_SCHEDULE_RETRY_DELAY"]; !slices.Equal(v.defs, []string{"PT1H"}) {
		t.Errorf("REAPER_SCHEDULE_RETRY_DELAY defaults = %q, want the template's PT1H", v.defs)
	}
	if v := vars["REAPER_AUTH_USER"]; !slices.Equal(v.defs, []string{""}) {
		t.Errorf("REAPER_AUTH_USER defaults = %q, want the ENV block's empty value", v.defs)
	}
}

// TestImageCases_unreadVariables checks that matrix_unread sets only names the config-writing
// scripts and the template never read (entrypoint.sh's java command line, the unused REAPER_DB_*
// of the ENV block): the scripts render the defaults.
func TestImageCases_unreadVariables(t *testing.T) {
	var unread, defaults []byte
	for _, c := range readImageCases(t) {
		switch c.name {
		case "matrix_unread":
			unread = c.out
		case "defaults":
			defaults = c.out
		}
	}
	if unread == nil || defaults == nil {
		t.Fatal("matrix_unread or defaults is not a case")
	}
	if string(unread) != string(defaults) {
		t.Errorf("matrix_unread differs from defaults at %s", lineDiff(unread, defaults))
	}
}

// TestImageRunner_env checks that the container runner passes the same ENV block as ImageEnv
// layers under a case.
func TestImageRunner_env(t *testing.T) {
	r, err := imagetest.NewRunner(javaImageDir)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Env(); !maps.Equal(got, imageEnvDefaults) {
		t.Errorf("imagetest's ENV block differs from imageEnvDefaults:\n%v\n%v", got, imageEnvDefaults)
	}
	if _, err := imagetest.NewRunner(t.TempDir()); err == nil {
		t.Error("NewRunner on a directory without a Dockerfile: no error")
	}
}

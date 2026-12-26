package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

const substitutionDir = "testdata/substitution"

// substitutionCase is one Java capture of testdata/substitution.
type substitutionCase struct {
	name string
	in   []byte
	env  map[string]string
	out  []byte // the .out file: "OK\n<bytes>" or "ERROR\n<class>\n<message>"
}

// readEnvFile reads one NAME=value per line, split at the first '='.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSuffix(line, "\n")
		if line == "" {
			continue
		}
		name, value, _ := strings.Cut(line, "=")
		env[name] = value
	}
	return env
}

func substitutionCases(t *testing.T) []substitutionCase {
	t.Helper()
	ins, err := filepath.Glob(filepath.Join(substitutionDir, "*.in"))
	if err != nil || len(ins) == 0 {
		t.Fatalf("no captures under %s: %v", substitutionDir, err)
	}
	shared := readEnvFile(t, filepath.Join(substitutionDir, "env"))
	var cases []substitutionCase
	for _, in := range ins {
		base := strings.TrimSuffix(in, ".in")
		c := substitutionCase{name: filepath.Base(base), env: shared}
		if c.in, err = os.ReadFile(in); err != nil {
			t.Fatal(err)
		}
		if c.out, err = os.ReadFile(base + ".out"); err != nil {
			t.Fatalf("%s: no capture: %v", c.name, err)
		}
		if _, err := os.Stat(base + ".env"); err == nil {
			c.env = readEnvFile(t, base+".env")
		}
		cases = append(cases, c)
	}
	return cases
}

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
}

// TestSubstitute_captures runs every Java capture: DecodeSource then Substitute must give Java's
// bytes, or Java's exception message byte for byte.
func TestSubstitute_captures(t *testing.T) {
	for _, c := range substitutionCases(t) {
		t.Run(c.name, func(t *testing.T) {
			got, err := Substitute(DecodeSource(c.in), mapLookup(c.env))
			if want, ok := bytes.CutPrefix(c.out, []byte("OK\n")); ok {
				if err != nil {
					t.Fatalf("error %q, want OK", err)
				}
				if got != string(want) {
					t.Fatalf("got\n%q\nwant\n%q", got, want)
				}
				return
			}
			rest, ok := bytes.CutPrefix(c.out, []byte("ERROR\n"))
			if !ok {
				t.Fatalf("malformed capture %q", c.out)
			}
			class, msg, _ := bytes.Cut(rest, []byte("\n"))
			if err == nil {
				t.Fatalf("got %q, want %s %q", got, class, msg)
			}
			if got != "" {
				t.Errorf("got %q with an error, want \"\"", got)
			}
			if string(class) == "IllegalStateException" {
				msg = redactedCycle(t, msg)
			}
			if err.Error() != string(msg) {
				t.Fatalf("error\n%q\nwant\n%q", err.Error(), msg)
			}
			var se *SubstitutionError
			isUndefined := string(class) == "UndefinedEnvironmentVariableException"
			if errors.As(err, &se) != isUndefined {
				t.Fatalf("errors.As(*SubstitutionError) = %v for %s", !isUndefined, class)
			}
			if isUndefined {
				want := strings.TrimSuffix(strings.TrimPrefix(string(msg), "Cannot resolve variable '"),
					"' (enableSubstitutionInVariables=false).")
				if se.Name != want {
					t.Fatalf("Name = %q, want %q", se.Name, want)
				}
			}
		})
	}
}

// TestSubstitute_lookupCalls: an undefined variable with a default is still looked up, and text
// with no '$' makes no lookup at all.
func TestSubstitute_lookupCalls(t *testing.T) {
	var names []string
	record := func(name string) (string, bool) {
		names = append(names, name)
		return "", false
	}
	got, err := Substitute("k: ${UNSET:-def}\n", record)
	if err != nil || got != "k: def\n" {
		t.Fatalf("got (%q, %v)", got, err)
	}
	// Once per pass: the second pass sees no variable.
	if !slices.Equal(names, []string{"UNSET"}) {
		t.Fatalf("lookups %q, want [UNSET]", names)
	}
	names = nil
	if got, err := Substitute("k: v\n# {x}\n", record); err != nil || got != "k: v\n# {x}\n" {
		t.Fatalf("got (%q, %v)", got, err)
	}
	if len(names) != 0 {
		t.Fatalf("lookups %q, want none", names)
	}
}

// redactedCycle is the cycle message Go gives for Java's: Java's with " of <text>" cut, since
// the text can hold substituted secrets (deviation, spec anti-goal). The names follow the last
// ": " (the captures' names hold none).
func redactedCycle(t *testing.T, msg []byte) []byte {
	t.Helper()
	const prefix = "Infinite loop in property interpolation of "
	if !bytes.HasPrefix(msg, []byte(prefix)) {
		t.Fatalf("unexpected cycle message %q", msg)
	}
	names := msg[bytes.LastIndex(msg, []byte(": "))+2:]
	return append([]byte("Infinite loop in property interpolation: "), names...)
}

// TestSubstitute_noSecretsInErrors: no error text holds an environment value used in its case,
// a cycle met by the second pass included (cyc_second_pass), where Java's message would.
func TestSubstitute_noSecretsInErrors(t *testing.T) {
	for _, c := range substitutionCases(t) {
		_, err := Substitute(DecodeSource(c.in), mapLookup(c.env))
		if err == nil {
			continue
		}
		for name, value := range c.env {
			if len(value) < 3 || !strings.Contains(string(c.in), name) {
				continue
			}
			if strings.Contains(err.Error(), value) && !strings.Contains(string(c.in), value) {
				t.Errorf("%s: error %q holds the value of %s", c.name, err, name)
			}
		}
	}
	if _, err := Substitute("p: ${SECRET}\nk: ${UNSET}\n", mapLookup(map[string]string{"SECRET": "s3cr3t-value"})); err == nil ||
		strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("error %v", err)
	}
}

// TestDecodeSource_valid: valid UTF-8 comes back unchanged, and the result is always valid UTF-8.
func TestDecodeSource_valid(t *testing.T) {
	for _, s := range []string{"", "k: v\n", "é€😀\uFEFF", "\x00\x7f", "\U0010FFFF\uE000\uD7FF"} {
		if got := DecodeSource([]byte(s)); got != s {
			t.Errorf("DecodeSource(%q) = %q", s, got)
		}
	}
	if got := DecodeSource([]byte("\xed\xa0\x80\xf4\x90\x80\x80")); !utf8.ValidString(got) {
		t.Fatalf("invalid result %q", got)
	}
}

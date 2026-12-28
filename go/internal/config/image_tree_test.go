package config

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// loadRendered substitutes a rendered file with env and parses it.
func loadRendered(rendered []byte, env map[string]string) (*yamldoc.Node, error) {
	src, err := Substitute(DecodeSource(rendered), mapEnv(env))
	if err != nil {
		return nil, err
	}
	return yamldoc.Parse([]byte(src))
}

// treeDiff describes the first difference between two parsed documents (kind, path, scalar
// value and quoting, key order, items), or returns "". Lines are not compared.
func treeDiff(got, want *yamldoc.Node) string {
	if got == nil || want == nil {
		if got == want {
			return ""
		}
		return fmt.Sprintf("one side is nil: got %+v, want %+v", got, want)
	}
	at := want.Path
	if at == "" {
		at = "(root)"
	}
	switch {
	case got.Kind != want.Kind:
		return fmt.Sprintf("%s: kind %v, want %v", at, got.Kind, want.Kind)
	case got.Path != want.Path:
		return fmt.Sprintf("%s: path %q", at, got.Path)
	case got.Value != want.Value || got.Quoted != want.Quoted:
		return fmt.Sprintf("%s: value %q (quoted %v), want %q (quoted %v)", at, got.Value, got.Quoted, want.Value, want.Quoted)
	}
	ge, we := got.Entries(), want.Entries()
	if len(ge) != len(we) {
		return fmt.Sprintf("%s: %d keys, want %d", at, len(ge), len(we))
	}
	for i := range we {
		if ge[i].Key != we[i].Key {
			return fmt.Sprintf("%s: key %d is %q, want %q", at, i, ge[i].Key, we[i].Key)
		}
		if d := treeDiff(ge[i].Node, we[i].Node); d != "" {
			return d
		}
	}
	gi, wi := got.Items(), want.Items()
	if len(gi) != len(wi) {
		return fmt.Sprintf("%s: %d items, want %d", at, len(gi), len(wi))
	}
	for i := range wi {
		if d := treeDiff(gi[i], wi[i]); d != "" {
			return d
		}
	}
	return ""
}

func TestTreeDiff(t *testing.T) {
	parse := func(src string) *yamldoc.Node {
		t.Helper()
		n, err := yamldoc.Parse([]byte(src))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	base := "a: 1\nb:\n  - x\n  - {c: \"y\"}\n"
	if d := treeDiff(parse(base), parse("\n\n"+base)); d != "" {
		t.Errorf("lines differ only: %s", d)
	}
	for _, tc := range []struct{ other, want string }{
		{"b:\n  - x\n  - {c: \"y\"}\na: 1\n", "(root): key 0 is \"b\", want \"a\""},
		{"a: 2\nb:\n  - x\n  - {c: \"y\"}\n", `a: value "2"`},
		{"a: 1\nb:\n  - x\n  - {c: y}\n", "b.[1].c: value \"y\" (quoted false)"},
		{"a: 1\nb:\n  - x\n", "b: 1 items, want 2"},
		{"a: 1\nb:\n  - x\n  - {c: \"y\", d: 1}\n", "b.[1]: 2 keys, want 1"},
		{"a: 1\nb: x\n", "b: kind scalar, want sequence"},
		{"a: ~\nb:\n  - x\n  - {c: \"y\"}\n", "a: kind null, want scalar"},
	} {
		if d := treeDiff(parse(tc.other), parse(base)); !strings.HasPrefix(d, tc.want) {
			t.Errorf("treeDiff(%q) = %q, want prefix %q", tc.other, d, tc.want)
		}
	}
}

func TestLoadRendered(t *testing.T) {
	root, err := loadRendered([]byte("k: ${A}\nh: ${HOME}\n"), map[string]string{"A": "a$${B}", "B": "b", "HOME": "/root"})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(root.Get("k").Value, " ", root.Get("h").Value); got != "ab /root" {
		t.Errorf("loadRendered = %q, want \"ab /root\"", got)
	}
	if _, err := loadRendered([]byte("k: ${NOPE}\n"), nil); err == nil {
		t.Error("an undefined variable loads")
	}
}

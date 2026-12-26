package yamldoc

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// errText is the text of err, or "" for nil, so that two results can be compared by error text.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// FuzzParseISODuration checks that ParseISODuration never panics on the configured duration text
// and that the same input gives the same value and the same error text twice.
func FuzzParseISODuration(f *testing.F) {
	for _, s := range []string{
		"PT15S", "PT10M", "PT1H", "P1D", "P1DT2H", "PT0.5S", "PT1.000000001S", "PT1,5S", "PT-0.5S",
		"-PT1H", "+PT1H", "pt15s", "PT1H-30M", "-P1DT-1H", "PT0S",
		"", "PT", "P", "P1W", "P1M", "P1Y", "15s", "PT1.5H", "PT9999999999H", "PT1.0000000001S",
		" PT1H", "P1DT", "PT1S1M",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d1, err1 := ParseISODuration(s)
		d2, err2 := ParseISODuration(s)
		if d1 != d2 || errText(err1) != errText(err2) {
			t.Fatalf("ParseISODuration(%q) = (%v, %v) then (%v, %v)", s, d1, err1, d2, err2)
		}
	})
}

// FuzzParse checks that Parse never panics, and that on success every typed read of every
// node never panics and every node's path is its keys and indexes from the root (so only the
// root, and keys "" under it, have an empty path). It is seeded with every capture.
func FuzzParse(f *testing.F) {
	files, err := filepath.Glob("testdata/jackson/*.yml")
	if err != nil || len(files) == 0 {
		f.Fatalf("no seeds: %v", err)
	}
	for _, file := range files {
		src, err := os.ReadFile(file)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(src)
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		root, err := Parse(src)
		if err != nil {
			var pe *PathError
			if !errors.As(err, &pe) {
				t.Fatalf("Parse error %T is not a *PathError: %v", err, err)
			}
			return
		}
		if root.Path != "" || root.Kind != KindMapping {
			t.Fatalf("root = %+v", root)
		}
		walk(t, root, "")
	})
}

func walk(t *testing.T, n *Node, path string) {
	if n.Path != path {
		t.Fatalf("path %q, want %q", n.Path, path)
	}
	_, _, _ = n.Str()
	_, _, _ = n.Int()
	_, _, _ = n.Long()
	_, _, _ = n.Float()
	_, _, _ = n.Bool()
	_, _, _ = n.Level()
	_, _, _ = n.ISODuration()
	_, _, _ = n.DWDuration()
	_, _, _ = n.DataSize()
	_, _, _ = n.StringList()
	_, _, _ = n.StringMap()
	_ = n.CheckKeys("a")
	for _, e := range n.Entries() {
		walk(t, e.Node, joinKey(path, e.Key))
	}
	for i, it := range n.Items() {
		walk(t, it, path+".["+strconv.Itoa(i)+"]")
	}
}

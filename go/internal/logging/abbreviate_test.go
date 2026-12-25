package logging

import (
	"strconv"
	"strings"
	"testing"
)

// The abbreviation table (Review Focus 2): every abbr-N capture with a numeric target, for every
// event's logger name (1 to 6 segments, one-letter segments, a trailing and a leading dot, a
// name shorter than the target), against abbreviate directly.
func TestAbbreviate(t *testing.T) {
	java := readCapture(t, "UTC")
	events := readEvents(t)
	n := 0
	for _, p := range readPatterns(t) {
		opt, ok := strings.CutPrefix(p.pattern, "[%logger{")
		if !ok {
			continue
		}
		target, err := strconv.Atoi(strings.TrimSuffix(opt, "}]"))
		if err != nil || target < 0 {
			continue // not a target: TestParsePattern_captures covers them
		}
		for i, e := range events {
			name := e.logger
			if name == "" {
				name = "ROOT"
			}
			want := java[p.name].lines[i]
			want = want[1:strings.Index(want, "]")]
			if got := abbreviate(name, target); got != want {
				t.Errorf("abbreviate(%q, %d) = %q, want %q", name, target, got, want)
			}
			n++
		}
	}
	if n < 10*len(events) {
		t.Fatalf("only %d abbreviations checked", n)
	}
}

// Lengths count UTF-16 code units; a cut through a surrogate pair prints '?', as Java does.
func TestAbbreviate_utf16(t *testing.T) {
	for _, c := range []struct {
		name   string
		target int
		want   string
	}{
		{"😀.b.Class", 9, "?.b.Class"}, // 10 units; the low surrogate is trimmed
		{"😀😀.b.Class", 8, "?.b.Class"},
		{"é.bé.Class", 8, "é.b.Class"},
		{"a.b", 4, "a.b"},
		{"a.b", 3, "a.b"},
		{"abc", 1, "abc"},
		{"", 1, ""},
		{"", 0, ""},
		{"abc", 0, "abc"},
		{"a.b.", 0, ""},
	} {
		if got := abbreviate(c.name, c.target); got != c.want {
			t.Errorf("abbreviate(%q, %d) = %q, want %q", c.name, c.target, got, c.want)
		}
	}
	for _, c := range []struct {
		s    string
		max  int
		left bool
		want string
	}{
		{"abcdef", 3, true, "def"},
		{"abcdef", 3, false, "abc"},
		{"é😀x", 2, true, "?x"},
		{"é😀x", 2, false, "é?"},
		{"é😀x", 3, true, "😀x"},
		{"é😀x", 3, false, "é😀"},
	} {
		if got := truncate(c.s, c.max, c.left); got != c.want {
			t.Errorf("truncate(%q, %d, %v) = %q, want %q", c.s, c.max, c.left, got, c.want)
		}
	}
	if n := utf16Len("aé😀"); n != 4 {
		t.Errorf("utf16Len = %d, want 4", n)
	}
	if s := fromUTF16([]uint16{0xDC00, 'a', 0xD800}); s != "?a?" {
		t.Errorf("fromUTF16 of lone surrogates = %q", s)
	}
}

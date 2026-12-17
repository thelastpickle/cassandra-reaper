package contract

import (
	"strings"
	"testing"
)

func TestUnifiedDiff_equal(t *testing.T) {
	if got := UnifiedDiff("a\nb\nc", "a\nb\nc", "java", "go"); got != "" {
		t.Errorf("equal inputs: got %q", got)
	}
}

func TestUnifiedDiff_threeLines(t *testing.T) {
	got := UnifiedDiff("a\nb\nc", "a\nB\nc", "java", "go")
	want := "--- java\n+++ go\n@@ -1,3 +1,3 @@\n a\n-b\n+B\n c\n"
	if got != want {
		t.Errorf("UnifiedDiff =\n%s\nwant\n%s", got, want)
	}
}

func TestUnifiedDiff_separateHunksAndContext(t *testing.T) {
	var a, b []string
	for i := 1; i <= 20; i++ {
		s := string(rune('a' + i - 1))
		a = append(a, s)
		switch i {
		case 2:
			b = append(b, "X")
		case 18:
			// deleted on the b side
		default:
			b = append(b, s)
		}
	}
	b = append(b, "tail")
	got := UnifiedDiff(strings.Join(a, "\n"), strings.Join(b, "\n"), "java", "go")
	want := "--- java\n+++ go\n" +
		"@@ -1,5 +1,5 @@\n a\n-b\n+X\n c\n d\n e\n" +
		"@@ -15,6 +15,6 @@\n o\n p\n q\n-r\n s\n t\n+tail\n"
	if got != want {
		t.Errorf("UnifiedDiff =\n%s\nwant\n%s", got, want)
	}
}

func TestUnifiedDiff_emptySides(t *testing.T) {
	got := UnifiedDiff("", "x", "java", "go")
	want := "--- java\n+++ go\n@@ -0,0 +1,1 @@\n+x\n"
	if got != want {
		t.Errorf("UnifiedDiff =\n%q\nwant\n%q", got, want)
	}
}

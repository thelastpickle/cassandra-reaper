package management

import "testing"

// Expected values come from the DataStax Java driver 4.17.0's Version.parse(a).compareTo(b),
// run against the jar on 2026-12-14.
func TestVersionCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"4.0.0", "3.11.17", 1},
		{"3.11.17", "4.0.0", -1},
		{"4.1.5", "4.1.5", 0},
		{"5.0-beta1", "4.0.0", 1},
		{"4.0.0-beta1", "4.0.0", -1},
		{"4.0.0", "4.0.0-beta1", 1},
		{"4.0-beta1", "4.0-rc1", -16}, // String.compareTo: 'b' - 'r'
		{"4.0-beta1", "4.0-beta10", -1},
		{"4.0.0", "4.0", 0},
		{"4.0.0.1", "4.0.0", 1},
		{"4.0-a-b", "4.0-a", 1},
		{"4.0+b1", "4.0+b2", 0},
		{"4.0~x", "4.0-x", 0},
		{"4.0.0-SNAPSHOT", "4.0.0", -1},
		// Branches below follow Version.compareTo's source (Integer.compare on the dse patch and
		// on the pre-release count), not a run of the jar.
		{"4.1.5", "4.1.6", -1},
		{"4.2.0", "4.1.9", 1},
		{"4.0.0", "4.0.0.1", -1},
		{"4.0.0.2", "4.0.0.1", 1},
		{"4.0.0.1", "4.0.0.2", -1},
		{"4.0.0.1", "4.0.0.1", 0},
		{"4.0-a", "4.0-a-b", -1},
		{"4.0-rc1", "4.0-rc1+build", 0},
	}
	for _, c := range cases {
		got, err := VersionCompare(c.a, c.b)
		if err != nil {
			t.Errorf("VersionCompare(%q, %q): %v", c.a, c.b, err)
			continue
		}
		if got != c.want {
			t.Errorf("VersionCompare(%q, %q) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func TestVersionCompare_invalid(t *testing.T) {
	for _, s := range []string{"foo", "4", "4.0.0.0.0", "99999999999.0", "4.0-", "4.0+", "", " 4.0",
		// Integer.parseInt overflow in each numeric part.
		"4.99999999999", "4.0.99999999999", "4.0.0.99999999999"} {
		if _, err := VersionCompare(s, "4.0.0"); err == nil {
			t.Errorf("VersionCompare(%q, 4.0.0) succeeded, want error", s)
		} else if want := "Invalid version number: " + s; err.Error() != want {
			t.Errorf("error = %q, want %q", err, want)
		}
		if _, err := VersionCompare("4.0.0", s); err == nil {
			t.Errorf("VersionCompare(4.0.0, %q) succeeded, want error", s)
		}
	}
}

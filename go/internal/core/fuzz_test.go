package core

import "testing"

// FuzzParseUUID checks that ParseUUID never panics on untrusted input (API path parameters) and
// that every accepted string round-trips through String.
func FuzzParseUUID(f *testing.F) {
	for _, s := range []string{
		"123e4567-e89b-12d3-a456-426614174000", "1-2-3-4-5", "g-2-3-4-5", "", "----",
		"FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF", "123456789-2-3-4-5",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		u, err := ParseUUID(s)
		if err != nil {
			return
		}
		back, err := ParseUUID(u.String())
		if err != nil || back != u {
			t.Fatalf("ParseUUID(%q) = %s, which re-parses to (%s, %v)", s, u, back, err)
		}
	})
}

// FuzzParseRingRangeList checks that ParseRingRangeList never panics on the stored token_ranges
// text and that every accepted value round-trips through WriteTokenRangesTxt.
func FuzzParseRingRangeList(f *testing.F) {
	for _, s := range []string{
		`[{"start":-9223372036854775808,"end":-3074457345618258603}]`,
		`[{"start":"5","end":"10"}]`, `[{"start":"5","end":10}]`, `[{"start":1.5,"end":3}]`,
		`[{"start":113427455640312821154458202477256070485,"end":0}]`, `null`, `[]`, ``, `[{`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		ranges, err := ParseRingRangeList(s)
		if err != nil || len(ranges) == 0 {
			return
		}
		text := WriteTokenRangesTxt(ranges)
		back, err := ParseRingRangeList(text)
		if err != nil || WriteTokenRangesTxt(back) != text {
			t.Fatalf("ParseRingRangeList(%q) wrote %q, which re-parses to (%v, %v)", s, text, back, err)
		}
	})
}

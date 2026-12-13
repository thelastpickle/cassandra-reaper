package core

import (
	"math/big"
	"testing"
)

const (
	goldenMurmur     = `[{"start":-9223372036854775808,"end":-3074457345618258603},{"start":-3074457345618258603,"end":3074457345618258602}]`
	goldenWrapping   = `[{"start":3074457345618258602,"end":-9223372036854775808}]`
	goldenRandomPart = `[{"start":113427455640312821154458202477256070485,"end":0}]`
)

func mustRange(t *testing.T, s, e string) RingRange {
	t.Helper()
	r, err := ParseRingRange(s, e)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestWriteTokenRangesTxt_JavaGolden(t *testing.T) {
	tests := []struct {
		name   string
		ranges []RingRange
		want   string
	}{
		{"murmur3", []RingRange{
			mustRange(t, "-9223372036854775808", "-3074457345618258603"),
			mustRange(t, "-3074457345618258603", "3074457345618258602"),
		}, goldenMurmur},
		{"wrapping", []RingRange{mustRange(t, "3074457345618258602", "-9223372036854775808")}, goldenWrapping},
		{"randomPartitioner", []RingRange{mustRange(t, "113427455640312821154458202477256070485", "0")}, goldenRandomPart},
		{"empty", []RingRange{}, "[]"},
		{"nil", nil, "[]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := WriteTokenRangesTxt(tc.ranges); got != tc.want {
				t.Fatalf("got %s want %s", got, tc.want)
			}
		})
	}
}

func TestParseRingRangeList_GoldenRoundTrip(t *testing.T) {
	for _, g := range []string{goldenMurmur, goldenWrapping, goldenRandomPart, "[]"} {
		got, err := ParseRingRangeList(g)
		if err != nil {
			t.Fatalf("%s: %v", g, err)
		}
		if out := WriteTokenRangesTxt(got); out != g {
			t.Fatalf("round trip: got %s want %s", out, g)
		}
	}
	got, _ := ParseRingRangeList(goldenRandomPart)
	if len(got) != 1 || len(got[0].Start.String()) != 39 {
		t.Fatalf("RandomPartitioner start lost digits: %v", got)
	}
}

func TestParseRingRangeList_JavaForms(t *testing.T) {
	for _, in := range []string{
		`[{"start":"5","end":"10"}]`,
		`[{"end":10,"start":5}]`,
		` [ {"start" : 5 , "end":10} ] `,
		`[{"start":5,"end":10}] trailing garbage`,
	} {
		got, err := ParseRingRangeList(in)
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if len(got) != 1 || got[0].Start.Cmp(big.NewInt(5)) != 0 || got[0].End.Cmp(big.NewInt(10)) != 0 {
			t.Fatalf("%q: got %v", in, got)
		}
		if out := WriteTokenRangesTxt(got); out != `[{"start":5,"end":10}]` {
			t.Fatalf("%q: wrote %s", in, out)
		}
	}
	for _, in := range []string{"null", "[]"} {
		got, err := ParseRingRangeList(in)
		if err != nil || got != nil {
			t.Fatalf("%q: got %v, %v", in, got, err)
		}
	}
}

func TestParseRingRangeList_Rejects(t *testing.T) {
	for _, in := range []string{
		``,
		`[{"start":5}]`,
		`[{"end":5}]`,
		`[{"start":null,"end":3}]`,
		`[{"start":1.5,"end":3}]`,
		`[{"start":1e3,"end":3}]`,
		`[{"start":"abc","end":3}]`,
		`[{"start":5,"end":10,"wrapping":false}]`,
		`{"start":5,"end":10}`,
		`[null]`,
		`[{"start":5,"end":`,
	} {
		if got, err := ParseRingRangeList(in); err == nil {
			t.Errorf("%q: expected error, got %v", in, got)
		}
	}
}

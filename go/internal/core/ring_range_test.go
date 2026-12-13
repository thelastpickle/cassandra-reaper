package core

import (
	"math/big"
	"slices"
	"testing"
)

func rr(a, b int64) RingRange { return NewRingRange(big.NewInt(a), big.NewInt(b)) }

func TestRingRange_testSpan(t *testing.T) {
	ringSize200 := big.NewInt(200)
	if got := rr(0, 20).Span(ringSize200).Int64(); got != 20 {
		t.Errorf("span(0,20] = %d, want 20", got)
	}
	if got := rr(20, 0).Span(ringSize200).Int64(); got != 180 {
		t.Errorf("span(20,0] = %d, want 180", got)
	}
}

func TestRingRange_testEncloses(t *testing.T) {
	r0To20 := rr(0, 20)
	r5To15 := rr(5, 15)
	r5To25 := rr(5, 25)
	r190To25 := rr(190, 25)
	r0To15 := rr(0, 15)
	r190To15 := rr(190, 15)
	r190To0 := rr(190, 0)
	r15To20 := rr(15, 20)
	r20To25 := rr(20, 25)
	r190To20 := rr(190, 20)
	r200To10 := rr(200, 10)
	r0To2 := rr(0, 2)
	r5To190 := rr(5, 190)
	r15To5 := rr(15, 5)
	r0To0 := rr(0, 0)

	checks := []struct {
		name  string
		outer RingRange
		inner RingRange
		want  bool
	}{
		{"0_20 encloses 5_15", r0To20, r5To15, true},
		{"0_20 encloses 5_25", r0To20, r5To25, false},
		{"0_20 encloses 190_25", r0To20, r190To25, false},
		{"0_20 encloses 0_15", r0To20, r0To15, true},
		{"0_20 encloses 190_15", r0To20, r190To15, false},
		{"0_20 encloses 190_0", r0To20, r190To0, false},
		{"0_20 encloses 15_20", r0To20, r15To20, true},
		{"0_20 encloses 0_20", r0To20, r0To20, true},
		{"0_20 encloses 20_25", r0To20, r20To25, false},
		{"190_20 encloses 5_25", r190To20, r5To25, false},
		{"190_20 encloses 200_10", r190To20, r200To10, true},
		{"0_2 encloses 5_190", r0To2, r5To190, false},
		{"0_0 encloses 0_20", r0To0, r0To20, true},
		{"0_0 encloses 15_20", r0To0, r15To20, true},
		{"0_0 encloses 15_5", r0To0, r15To5, false},
		{"0_0 encloses 190_0", r0To0, r190To0, true},
		{"0_20 encloses 0_0", r0To20, r0To0, false},
		{"15_20 encloses 0_0", r15To20, r0To0, false},
		{"5_15 encloses 0_0", r5To15, r0To0, false},
		{"190_0 encloses 0_0", r190To0, r0To0, false},
	}
	for _, c := range checks {
		if got := c.outer.Encloses(c.inner); got != c.want {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestRingRange_isWrappingTest(t *testing.T) {
	if !rr(0, 0).IsWrapping() {
		t.Error("(0,0] should wrap")
	}
	if rr(0, 1).IsWrapping() {
		t.Error("(0,1] should not wrap")
	}
	if !rr(1, 0).IsWrapping() {
		t.Error("(1,0] should wrap")
	}
}

func TestRingRange_mergeTest(t *testing.T) {
	merged, err := MergeRingRanges([]RingRange{rr(30, 50), rr(10, 30), rr(80, 10)})
	if err != nil {
		t.Fatal(err)
	}
	if merged.Start.String() != "80" || merged.End.String() != "50" {
		t.Errorf("merged = %s, want (80,50]", merged)
	}
}

func TestRingRange_String(t *testing.T) {
	if got := rr(0, 10).String(); got != "(0,10]" {
		t.Errorf("got %q", got)
	}
	r := NewRingRange(big.NewInt(-5), big.NewInt(-9223372036854775808))
	if got := r.String(); got != "(-5,-9223372036854775808]" {
		t.Errorf("got %q", got)
	}
}

func TestParseRingRange(t *testing.T) {
	r, err := ParseRingRange("5", "10")
	if err != nil || r.String() != "(5,10]" {
		t.Errorf("got %v, %v", r, err)
	}
	big127 := "113427455640312821154458202477256070485"
	r, err = ParseRingRange(big127, "0")
	if err != nil || r.Start.String() != big127 || r.End.String() != "0" {
		t.Errorf("got %v, %v", r, err)
	}
	r, err = ParseRingRange("+5", "10")
	if err != nil || r.String() != "(5,10]" {
		t.Errorf("plus sign: got %v, %v", r, err)
	}
	for _, in := range [][2]string{{"abc", "1"}, {"1_0", "2"}, {" 5", "10"}, {"", "1"}, {"1", "x"}} {
		if _, err := ParseRingRange(in[0], in[1]); err == nil {
			t.Errorf("ParseRingRange(%q,%q) should fail", in[0], in[1])
		}
	}
}

func TestRingRange_SpanDoesNotMutate(t *testing.T) {
	r := rr(20, 0)
	s := r.Span(big.NewInt(200))
	if s.Int64() != 180 {
		t.Fatalf("span = %s", s)
	}
	if r.Start.Int64() != 20 || r.End.Int64() != 0 {
		t.Fatalf("range mutated: %s", r)
	}
	s.SetInt64(999)
	if r.Start.Int64() != 20 || r.End.Int64() != 0 {
		t.Fatalf("range aliased to span result: %s", r)
	}
	n := rr(0, 20)
	ns := n.Span(big.NewInt(200))
	ns.SetInt64(999)
	if n.Start.Int64() != 0 || n.End.Int64() != 20 {
		t.Fatalf("non-wrapping range aliased: %s", n)
	}
}

func TestRingRange_MergeDoesNotReorderInput(t *testing.T) {
	in := []RingRange{rr(30, 50), rr(10, 30), rr(80, 10)}
	merged, err := MergeRingRanges(in)
	if err != nil {
		t.Fatal(err)
	}
	if merged.String() != "(80,50]" {
		t.Errorf("merged = %s", merged)
	}
	for i, want := range []string{"(30,50]", "(10,30]", "(80,10]"} {
		if in[i].String() != want {
			t.Errorf("input[%d] = %s, want %s", i, in[i], want)
		}
	}
}

func TestRingRange_MergeEmpty(t *testing.T) {
	if _, err := MergeRingRanges(nil); err == nil {
		t.Error("expected error for empty input")
	}
}

func TestRingRange_MergeContiguous(t *testing.T) {
	merged, err := MergeRingRanges([]RingRange{rr(10, 30), rr(0, 10)})
	if err != nil || merged.String() != "(0,30]" {
		t.Errorf("got %v, %v", merged, err)
	}
}

func TestCompareRingRangeStart(t *testing.T) {
	if got := CompareRingRangeStart(rr(5, 1), rr(7, 2)); got != -1 {
		t.Errorf("got %d, want -1", got)
	}
	if got := CompareRingRangeStart(rr(7, 1), rr(5, 2)); got != 1 {
		t.Errorf("got %d, want 1", got)
	}
	if got := CompareRingRangeStart(rr(5, 1), rr(5, 9)); got != 0 {
		t.Errorf("got %d, want 0", got)
	}
	s := []RingRange{rr(9, 1), rr(3, 1), rr(6, 1)}
	slices.SortFunc(s, CompareRingRangeStart)
	if s[0].Start.Int64() != 3 || s[1].Start.Int64() != 6 || s[2].Start.Int64() != 9 {
		t.Errorf("unsorted: %v", s)
	}
}

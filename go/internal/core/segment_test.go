package core

import (
	"math/big"
	"testing"
)

func mustBuild(t *testing.T, b SegmentBuilder) Segment {
	t.Helper()
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSegmentBuilder_BaseRangeDefaultsToFirst(t *testing.T) {
	s := mustBuild(t, NewSegmentBuilder().WithTokenRanges([]RingRange{rr(0, 10), rr(20, 30)}))
	if s.BaseRange.Start.Cmp(big.NewInt(0)) != 0 || s.BaseRange.End.Cmp(big.NewInt(10)) != 0 {
		t.Errorf("BaseRange = %s, want (0,10]", s.BaseRange)
	}
}

func TestSegmentBuilder_ExplicitBaseRange(t *testing.T) {
	s := mustBuild(t, NewSegmentBuilder().WithTokenRanges([]RingRange{rr(0, 10), rr(20, 30)}).WithBaseRange(rr(0, 30)))
	if s.BaseRange.End.Cmp(big.NewInt(30)) != 0 {
		t.Errorf("BaseRange = %s, want (0,30]", s.BaseRange)
	}
}

func TestSegmentBuilder_WithTokenRange(t *testing.T) {
	s := mustBuild(t, NewSegmentBuilder().WithTokenRange(rr(5, 6)))
	if len(s.TokenRanges) != 1 || s.BaseRange.Start.Cmp(big.NewInt(5)) != 0 {
		t.Errorf("got %v base %s", s.TokenRanges, s.BaseRange)
	}
}

func TestSegmentBuilder_EmptyFails(t *testing.T) {
	for _, b := range []SegmentBuilder{NewSegmentBuilder(), NewSegmentBuilder().WithTokenRanges(nil)} {
		_, err := b.Build()
		if err == nil || err.Error() != "tokenRanges must not be empty" {
			t.Errorf("err = %v", err)
		}
	}
}

func TestSegmentBuilder_CopiesInputs(t *testing.T) {
	in := []RingRange{rr(0, 10), rr(20, 30)}
	m := map[string]string{"a": "dc1"}
	b := NewSegmentBuilder().WithTokenRanges(in).WithReplicas(m)
	s1 := mustBuild(t, b)
	in[0] = rr(99, 100)
	m["b"] = "dc2"
	s2 := mustBuild(t, b)
	if s1.TokenRanges[0].Start.Int64() != 0 || len(s1.Replicas) != 1 {
		t.Errorf("segment changed after input mutation: %v %v", s1.TokenRanges, s1.Replicas)
	}
	s1.TokenRanges[1] = rr(7, 8)
	s1.Replicas["z"] = "x"
	if s2.TokenRanges[0].Start.Int64() != 0 || s2.TokenRanges[1].Start.Int64() != 20 || len(s2.Replicas) != 1 {
		t.Errorf("builds share storage: %v %v", s2.TokenRanges, s2.Replicas)
	}
}

func TestSegmentBuilder_EmptyReplicasAreNil(t *testing.T) {
	if s := mustBuild(t, NewSegmentBuilder().WithTokenRange(rr(0, 1))); s.Replicas != nil {
		t.Errorf("Replicas = %v, want nil", s.Replicas)
	}
	if s := mustBuild(t, NewSegmentBuilder().WithTokenRange(rr(0, 1)).WithReplicas(map[string]string{})); s.Replicas != nil {
		t.Errorf("Replicas = %v, want nil", s.Replicas)
	}
}

func TestSegment_CountTokens(t *testing.T) {
	size := big.NewInt(200)
	s := mustBuild(t, NewSegmentBuilder().WithTokenRanges([]RingRange{rr(0, 20), rr(190, 10)}))
	if got := s.CountTokens(size).Int64(); got != 40 {
		t.Errorf("CountTokens = %d, want 40", got)
	}
	if got := (Segment{}).CountTokens(size); got.Sign() != 0 {
		t.Errorf("CountTokens(empty) = %s, want 0", got)
	}
}

func TestSegment_CountTokensDoesNotMutate(t *testing.T) {
	s := mustBuild(t, NewSegmentBuilder().WithTokenRanges([]RingRange{rr(0, 20), rr(190, 10)}))
	s.CountTokens(big.NewInt(200))
	want := [][2]int64{{0, 20}, {190, 10}}
	for i, r := range s.TokenRanges {
		if r.Start.Int64() != want[i][0] || r.End.Int64() != want[i][1] {
			t.Errorf("range %d mutated: %s", i, r)
		}
	}
}

func TestCompareSegmentStart(t *testing.T) {
	a := mustBuild(t, NewSegmentBuilder().WithTokenRange(rr(5, 6)))
	b := mustBuild(t, NewSegmentBuilder().WithTokenRange(rr(7, 8)))
	if CompareSegmentStart(a, b) != -1 || CompareSegmentStart(b, a) != 1 {
		t.Error("unexpected ordering")
	}
}

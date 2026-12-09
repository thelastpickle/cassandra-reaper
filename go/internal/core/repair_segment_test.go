package core

import (
	"maps"
	"math/big"
	"testing"
	"time"
)

func repairSegmentTestSegment() Segment {
	r := RingRange{Start: big.NewInt(10), End: big.NewInt(20)}
	return Segment{
		BaseRange:   r,
		TokenRanges: []RingRange{r},
		Replicas:    map[string]string{"h1": "dc1", "h2": "dc1"},
	}
}

func repairSegmentBaseBuilder() RepairSegmentBuilder {
	return NewRepairSegmentBuilder(repairSegmentTestSegment(), NewTimeUUID()).WithRunID(NewTimeUUID())
}

func TestRepairSegmentBuilder_Defaults(t *testing.T) {
	seg := repairSegmentTestSegment()
	s, err := NewRepairSegmentBuilder(seg, NewTimeUUID()).WithRunID(NewTimeUUID()).Build()
	if err != nil {
		t.Fatal(err)
	}
	if s.State != SegmentStateNotStarted || s.FailCount != 0 {
		t.Errorf("state %v failCount %d", s.State, s.FailCount)
	}
	if !maps.Equal(s.Replicas, seg.Replicas) {
		t.Errorf("replicas %v", s.Replicas)
	}
	if s.StartToken().Cmp(big.NewInt(10)) != 0 || s.EndToken().Cmp(big.NewInt(20)) != 0 {
		t.Errorf("tokens %v %v", s.StartToken(), s.EndToken())
	}
	if s.HasStartTime() || s.HasEndTime() || !s.ID.IsZero() || !s.HostID.IsZero() {
		t.Errorf("unexpected set fields: %+v", s)
	}
}

func TestRepairSegmentBuilder_RequiresRunID(t *testing.T) {
	_, err := NewRepairSegmentBuilder(repairSegmentTestSegment(), NewTimeUUID()).Build()
	if err == nil {
		t.Fatal("want error")
	}
}

func TestRepairSegmentBuilder_RequiresRepairUnitID(t *testing.T) {
	_, err := NewRepairSegmentBuilder(repairSegmentTestSegment(), UUID{}).WithRunID(NewTimeUUID()).Build()
	if err == nil {
		t.Fatal("want error")
	}
	_, err = repairSegmentBaseBuilder().WithRepairUnitID(UUID{}).Build()
	if err == nil {
		t.Fatal("want error from WithRepairUnitID(zero)")
	}
}

func TestRepairSegmentBuilder_StrictChecks(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name string
		b    RepairSegmentBuilder
		want string
	}{
		{"end without start", repairSegmentBaseBuilder().WithState(SegmentStateDone).WithEndTime(now),
			"if endTime is set, so must startTime be set"},
		{"end with RUNNING", repairSegmentBaseBuilder().WithState(SegmentStateRunning).WithStartTime(now).WithEndTime(now),
			"endTime can only be set if segment is DONE"},
		{"RUNNING without start", repairSegmentBaseBuilder().WithState(SegmentStateRunning),
			"startTime must be set if segment is RUNNING or DONE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.b.Build()
			if err == nil || err.Error() != tc.want {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
	if _, err := repairSegmentBaseBuilder().WithState(SegmentStateDone).WithStartTime(now).WithEndTime(now).Build(); err != nil {
		t.Errorf("valid DONE segment: %v", err)
	}
}

func TestRepairSegmentBuilder_UnsetStartTimeWithEndTimeFails(t *testing.T) {
	now := time.Now()
	b := repairSegmentBaseBuilder().WithState(SegmentStateDone).WithStartTime(now).WithEndTime(now).WithStartTime(time.Time{})
	_, err := b.Build()
	want := "unsetting startTime only permitted if endTime unset"
	if err == nil || err.Error() != want {
		t.Errorf("got %v, want %q", err, want)
	}
}

func TestRepairSegmentBuilder_TruncatesToMillis(t *testing.T) {
	ts := time.Unix(100, 123456789)
	s, err := repairSegmentBaseBuilder().WithState(SegmentStateDone).WithStartTime(ts).WithEndTime(ts).Build()
	if err != nil {
		t.Fatal(err)
	}
	want := ts.Truncate(time.Millisecond)
	if !s.StartTime.Equal(want) || !s.EndTime.Equal(want) {
		t.Errorf("start %v end %v want %v", s.StartTime, s.EndTime, want)
	}
}

func TestRepairSegment_Reset(t *testing.T) {
	now := time.Now()
	done, err := repairSegmentBaseBuilder().WithState(SegmentStateDone).WithFailCount(3).
		WithStartTime(now).WithEndTime(now).Build()
	if err != nil {
		t.Fatal(err)
	}
	r, err := done.Reset().Build()
	if err != nil {
		t.Fatal(err)
	}
	if r.State != SegmentStateNotStarted || !r.StartTime.IsZero() || !r.EndTime.IsZero() || r.FailCount != 3 {
		t.Errorf("reset: %+v", r)
	}
	if !done.HasStartTime() || !done.HasEndTime() {
		t.Error("Reset mutated the original")
	}
}

func TestRepairSegment_ReplicasNotAliased(t *testing.T) {
	seg := repairSegmentTestSegment()
	in := map[string]string{"a": "dc1"}
	s1, err := repairSegmentBaseBuilder().WithReplicas(in).Build()
	if err != nil {
		t.Fatal(err)
	}
	in["b"] = "dc2"
	if len(s1.Replicas) != 1 {
		t.Errorf("input mutation leaked: %v", s1.Replicas)
	}
	b := s1.With()
	s1.Replicas["c"] = "dc3"
	s2, _ := b.Build()
	if len(s2.Replicas) != 1 {
		t.Errorf("segment mutation leaked into With(): %v", s2.Replicas)
	}
	s2.Replicas["d"] = "dc4"
	if _, ok := s1.Replicas["d"]; ok {
		t.Error("With() copy shares storage with original")
	}
	// builder from the segment's own replicas
	s3, _ := NewRepairSegmentBuilder(seg, NewTimeUUID()).WithRunID(NewTimeUUID()).Build()
	seg.Replicas["z"] = "dc9"
	if _, ok := s3.Replicas["z"]; ok {
		t.Error("NewRepairSegmentBuilder aliased tokenRange.Replicas")
	}
	// building twice from one builder yields independent maps
	bb := repairSegmentBaseBuilder()
	x, _ := bb.Build()
	y, _ := bb.Build()
	x.Replicas["q"] = "dc"
	if _, ok := y.Replicas["q"]; ok {
		t.Error("two Builds share a replicas map")
	}
}

func TestRepairSegment_TokenRangeNotAliased(t *testing.T) {
	seg := repairSegmentTestSegment()
	s, err := NewRepairSegmentBuilder(seg, NewTimeUUID()).WithRunID(NewTimeUUID()).Build()
	if err != nil {
		t.Fatal(err)
	}
	seg.TokenRanges[0] = RingRange{Start: big.NewInt(1), End: big.NewInt(2)}
	seg.Replicas["z"] = "dc9"
	if s.TokenRange.TokenRanges[0].Start.Cmp(big.NewInt(10)) != 0 {
		t.Error("TokenRanges slice aliased with input segment")
	}
	if _, ok := s.TokenRange.Replicas["z"]; ok {
		t.Error("TokenRange.Replicas aliased with input segment")
	}
	w := s.With()
	s.TokenRange.TokenRanges[0] = RingRange{Start: big.NewInt(5), End: big.NewInt(6)}
	s.TokenRange.Replicas["y"] = "dc"
	s2, _ := w.Build()
	if s2.TokenRange.TokenRanges[0].Start.Cmp(big.NewInt(10)) != 0 {
		t.Error("With() shares TokenRanges")
	}
	if _, ok := s2.TokenRange.Replicas["y"]; ok {
		t.Error("With() shares TokenRange.Replicas")
	}
}

func TestRepairSegmentBuilder_WithTruncatesStructTimes(t *testing.T) {
	ns := time.Date(2030, 1, 1, 12, 0, 0, 123456789, time.UTC)
	s, err := repairSegmentBaseBuilder().Build()
	if err != nil {
		t.Fatal(err)
	}
	s.State, s.StartTime, s.EndTime = SegmentStateDone, ns, ns
	s2, err := s.With().Build()
	if err != nil {
		t.Fatal(err)
	}
	if s2.StartTime.Nanosecond() != 123000000 || s2.EndTime.Nanosecond() != 123000000 {
		t.Errorf("not truncated: %v %v", s2.StartTime, s2.EndTime)
	}
}

func TestRepairSegmentBuilder_EmptyReplicasAreNil(t *testing.T) {
	s, err := NewRepairSegmentBuilder(Segment{}, NewTimeUUID()).WithRunID(NewTimeUUID()).WithReplicas(map[string]string{}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if s.Replicas != nil {
		t.Errorf("Replicas = %#v, want nil", s.Replicas)
	}
}

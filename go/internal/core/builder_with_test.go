package core

import (
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestRepairSegmentBuilder_withSetsOneField checks that each With* returns a builder differing
// from its receiver in that one field, and leaves the receiver as it was.
func TestRepairSegmentBuilder_withSetsOneField(t *testing.T) {
	base := repairSegmentBaseBuilder()
	want, err := base.Build()
	if err != nil {
		t.Fatal(err)
	}
	runID, unitID, id, hostID := NewTimeUUID(), NewTimeUUID(), NewTimeUUID(), NewTimeUUID()
	other := RingRange{Start: big.NewInt(30), End: big.NewInt(40)}
	otherSeg := Segment{BaseRange: other, TokenRanges: []RingRange{other}}

	cases := map[string]struct {
		with   func(RepairSegmentBuilder) RepairSegmentBuilder
		change func(*RepairSegment)
	}{
		"WithRunID": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithRunID(runID) },
			func(s *RepairSegment) { s.RunID = runID },
		},
		"WithRepairUnitID": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithRepairUnitID(unitID) },
			func(s *RepairSegment) { s.RepairUnitID = unitID },
		},
		"WithTokenRange": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithTokenRange(otherSeg) },
			func(s *RepairSegment) { s.TokenRange = otherSeg },
		},
		"WithCoordinatorHost": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithCoordinatorHost("10.0.0.1") },
			func(s *RepairSegment) { s.CoordinatorHost = "10.0.0.1" },
		},
		"WithID": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithID(id) },
			func(s *RepairSegment) { s.ID = id },
		},
		"WithHostID": {
			func(b RepairSegmentBuilder) RepairSegmentBuilder { return b.WithHostID(hostID) },
			func(s *RepairSegment) { s.HostID = hostID },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := tc.with(base).Build()
			if err != nil {
				t.Fatal(err)
			}
			changed := want
			tc.change(&changed)
			if !reflect.DeepEqual(got, changed) {
				t.Errorf("built %+v\nwant %+v", got, changed)
			}
			again, err := base.Build()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(again, want) {
				t.Errorf("receiver changed: built %+v, want %+v", again, want)
			}
		})
	}
}

func TestRepairSegmentBuilder_zeroIDsFailAtBuild(t *testing.T) {
	for name, b := range map[string]RepairSegmentBuilder{
		"runId must not be null":        repairSegmentBaseBuilder().WithRunID(UUID{}),
		"repairUnitId must not be null": repairSegmentBaseBuilder().WithRepairUnitID(UUID{}),
	} {
		if _, err := b.Build(); err == nil || err.Error() != name {
			t.Errorf("Build err = %v, want %q", err, name)
		}
	}
}

func TestRepairSegmentBuilder_withTokenRangeClones(t *testing.T) {
	seg := repairSegmentTestSegment()
	b := repairSegmentBaseBuilder().WithTokenRange(seg)
	// Tokens are immutable by convention (segment.go), so only the slice and map are mutated.
	seg.TokenRanges[0] = RingRange{Start: big.NewInt(1), End: big.NewInt(2)}
	seg.Replicas["h3"] = "dc2"
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if s.TokenRange.TokenRanges[0].Start.Cmp(big.NewInt(10)) != 0 {
		t.Errorf("builder shares the caller's token ranges: %v", s.TokenRange.TokenRanges)
	}
	if _, ok := s.TokenRange.Replicas["h3"]; ok {
		t.Errorf("builder shares the caller's replicas: %v", s.TokenRange.Replicas)
	}
}

func TestRepairRunBuilder_withCreationTime(t *testing.T) {
	base := NewRepairRunBuilder("c", NewTimeUUID()).
		WithIntensity(0.5).
		WithSegmentCount(1).
		WithRepairParallelism(RepairParallelismSequential).
		WithTables([]string{"t"})
	id := NewTimeUUID()
	want, err := base.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 14, 10, 0, 0, 123456789, time.UTC)
	got, err := base.WithCreationTime(at).Build(id)
	if err != nil {
		t.Fatal(err)
	}
	changed := want
	changed.CreationTime = at.Truncate(time.Millisecond)
	if !reflect.DeepEqual(got, changed) {
		t.Errorf("built %+v\nwant %+v", got, changed)
	}
	again, err := base.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again, want) {
		t.Errorf("receiver changed: built %+v, want %+v", again, want)
	}
}

func TestMustParseUUID(t *testing.T) {
	const s = "5f9d2ce0-1f5b-11ef-9c4b-0242ac120002"
	if got := MustParseUUID(s).String(); got != s {
		t.Errorf("MustParseUUID(%q) = %s", s, got)
	}
	defer func() {
		r := recover()
		err, ok := r.(error)
		if !ok || !strings.Contains(err.Error(), "not-a-uuid") {
			t.Errorf("recovered %v, want an error naming the input", r)
		}
	}()
	MustParseUUID("not-a-uuid")
	t.Error("MustParseUUID did not panic on bad input")
}

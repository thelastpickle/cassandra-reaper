package core

import "testing"

func TestEnumOrders(t *testing.T) {
	tests := []struct {
		got  int
		want int
		name string
		str  string
	}{
		{int(RunStateRunning), 0, "RUNNING", RunStateRunning.String()},
		{int(RunStatePaused), 1, "PAUSED", RunStatePaused.String()},
		{int(RunStateNotStarted), 2, "NOT_STARTED", RunStateNotStarted.String()},
		{int(RunStateError), 3, "ERROR", RunStateError.String()},
		{int(RunStateDone), 4, "DONE", RunStateDone.String()},
		{int(RunStateAborted), 5, "ABORTED", RunStateAborted.String()},
		{int(RunStateDeleted), 6, "DELETED", RunStateDeleted.String()},
		{int(SegmentStateNotStarted), 0, "NOT_STARTED", SegmentStateNotStarted.String()},
		{int(SegmentStateRunning), 1, "RUNNING", SegmentStateRunning.String()},
		{int(SegmentStateDone), 2, "DONE", SegmentStateDone.String()},
		{int(SegmentStateStarted), 3, "STARTED", SegmentStateStarted.String()},
		{int(ScheduleStateActive), 0, "ACTIVE", ScheduleStateActive.String()},
		{int(ScheduleStatePaused), 1, "PAUSED", ScheduleStatePaused.String()},
		{int(ScheduleStateDeleted), 2, "DELETED", ScheduleStateDeleted.String()},
		{int(ClusterStateUnknown), 0, "UNKNOWN", ClusterStateUnknown.String()},
		{int(ClusterStateActive), 1, "ACTIVE", ClusterStateActive.String()},
		{int(ClusterStateUnreachable), 2, "UNREACHABLE", ClusterStateUnreachable.String()},
		{int(RepairTypeSubrangeFull), 0, "SUBRANGE_FULL", RepairTypeSubrangeFull.String()},
		{int(RepairTypeIncremental), 1, "INCREMENTAL", RepairTypeIncremental.String()},
		{int(RepairTypeSubrangeIncremental), 2, "SUBRANGE_INCREMENTAL", RepairTypeSubrangeIncremental.String()},
		{int(RepairParallelismSequential), 0, "SEQUENTIAL", RepairParallelismSequential.String()},
		{int(RepairParallelismParallel), 1, "PARALLEL", RepairParallelismParallel.String()},
		{int(RepairParallelismDatacenterAware), 2, "DATACENTER_AWARE", RepairParallelismDatacenterAware.String()},
	}
	for _, tc := range tests {
		if tc.got != tc.want || tc.str != tc.name {
			t.Errorf("%s: ordinal %d (want %d), String %q", tc.name, tc.got, tc.want, tc.str)
		}
	}
	if got := RunState(99).String(); got != "RunState(99)" {
		t.Errorf("out of range: %q", got)
	}
	if got := RepairParallelism(-1).String(); got != "RepairParallelism(-1)" {
		t.Errorf("out of range: %q", got)
	}
}

func TestRunState_IsActiveIsTerminated(t *testing.T) {
	tests := []struct {
		s          RunState
		active, tm bool
	}{
		{RunStateRunning, true, false},
		{RunStatePaused, true, false},
		{RunStateNotStarted, false, false},
		{RunStateError, false, true},
		{RunStateDone, false, true},
		{RunStateAborted, false, true},
		{RunStateDeleted, false, true},
	}
	for _, tc := range tests {
		if tc.s.IsActive() != tc.active || tc.s.IsTerminated() != tc.tm {
			t.Errorf("%v: active=%v terminated=%v", tc.s, tc.s.IsActive(), tc.s.IsTerminated())
		}
	}
}

func TestRepairType_Helpers(t *testing.T) {
	tests := []struct {
		r               RepairType
		lower           string
		inc, full, subr bool
	}{
		{RepairTypeSubrangeFull, "subrange_full", false, true, true},
		{RepairTypeIncremental, "incremental", true, false, false},
		{RepairTypeSubrangeIncremental, "subrange_incremental", true, false, true},
	}
	for _, tc := range tests {
		if tc.r.LowerName() != tc.lower || tc.r.IsIncremental() != tc.inc ||
			tc.r.IsFull() != tc.full || tc.r.IsSubrange() != tc.subr {
			t.Errorf("%v: helpers mismatch", tc.r)
		}
	}
}

func TestParseEnums(t *testing.T) {
	for i := 0; i < 7; i++ {
		v := RunState(i)
		if got, err := ParseRunState(v.String()); err != nil || got != v {
			t.Errorf("RunState %v: %v %v", v, got, err)
		}
	}
	for i := 0; i < 4; i++ {
		v := SegmentState(i)
		if got, err := ParseSegmentState(v.String()); err != nil || got != v {
			t.Errorf("SegmentState %v: %v %v", v, got, err)
		}
	}
	for i := 0; i < 3; i++ {
		if v := ScheduleState(i); true {
			if got, err := ParseScheduleState(v.String()); err != nil || got != v {
				t.Errorf("ScheduleState %v: %v %v", v, got, err)
			}
		}
		if v := ClusterState(i); true {
			if got, err := ParseClusterState(v.String()); err != nil || got != v {
				t.Errorf("ClusterState %v: %v %v", v, got, err)
			}
		}
		if v := RepairType(i); true {
			if got, err := ParseRepairType(v.String()); err != nil || got != v {
				t.Errorf("RepairType %v: %v %v", v, got, err)
			}
		}
		if v := RepairParallelism(i); true {
			if got, err := ParseRepairParallelism(v.String()); err != nil || got != v {
				t.Errorf("RepairParallelism %v: %v %v", v, got, err)
			}
		}
	}
	if _, err := ParseRunState("running"); err == nil {
		t.Error("ParseRunState(running) should fail")
	}
	if _, err := ParseRunState(""); err == nil {
		t.Error("ParseRunState(\"\") should fail")
	}
	if got, err := ParseRepairType("incremental"); err != nil || got != RepairTypeIncremental {
		t.Errorf("ParseRepairType(incremental) = %v, %v", got, err)
	}
	if _, err := ParseRepairType("bogus"); err == nil {
		t.Error("ParseRepairType(bogus) should fail")
	}
}

func TestRepairParallelism_WireNames(t *testing.T) {
	cases := map[RepairParallelism]string{
		RepairParallelismSequential:      "sequential",
		RepairParallelismParallel:        "parallel",
		RepairParallelismDatacenterAware: "dc_parallel",
	}
	for p, name := range cases {
		if p.Name() != name {
			t.Errorf("%v.Name() = %q, want %q", p, p.Name(), name)
		}
		if got := RepairParallelismFromName(name); got != p {
			t.Errorf("FromName(%q) = %v, want %v", name, got, p)
		}
	}
	if got := RepairParallelism(9).Name(); got != "RepairParallelism(9)" {
		t.Errorf("out of range Name() = %q", got)
	}
	if got := RepairParallelismFromName("bogus"); got != RepairParallelismSequential {
		t.Errorf("FromName(bogus) = %v", got)
	}
}

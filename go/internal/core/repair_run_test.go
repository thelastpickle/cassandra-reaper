package core

import (
	"strings"
	"testing"
	"time"
)

func repairRunBaseBuilder() RepairRunBuilder {
	return NewRepairRunBuilder("test", NewTimeUUID()).
		WithRepairParallelism(RepairParallelismDatacenterAware).
		WithTables([]string{"table1"}).
		WithIntensity(1.0).
		WithSegmentCount(10)
}

func repairRunBuildErr(b RepairRunBuilder) error {
	_, err := b.Build(NewTimeUUID())
	return err
}

func TestRepairRun_testNotStartedWithStartTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateNotStarted).WithStartTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testNotStartedWithNoStartTime(t *testing.T) {
	r, err := repairRunBaseBuilder().WithRunState(RunStateNotStarted).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if r.RunState != RunStateNotStarted {
		t.Fatalf("RunState = %v", r.RunState)
	}
}

func TestRepairRun_testRunningWithNoStartTime(t *testing.T) {
	if repairRunBuildErr(repairRunBaseBuilder().WithRunState(RunStateRunning)) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testRunningWithStartTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateRunning).WithStartTime(time.Now())
	if err := repairRunBuildErr(b); err != nil {
		t.Fatal(err)
	}
}

func TestRepairRun_testRunningWithEndTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateRunning).WithStartTime(time.Now()).WithEndTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testRunningWithPauseTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateRunning).WithStartTime(time.Now()).WithPauseTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testPausedWithPauseTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStatePaused).WithStartTime(time.Now()).WithPauseTime(time.Now())
	if err := repairRunBuildErr(b); err != nil {
		t.Fatal(err)
	}
}

func TestRepairRun_testPausedWithNoPauseTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStatePaused).WithStartTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testPausedWithEndTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStatePaused).WithStartTime(time.Now()).
		WithPauseTime(time.Now()).WithEndTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testAbortedWithPauseTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateAborted).WithStartTime(time.Now()).
		WithPauseTime(time.Now()).WithEndTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testAborted(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateAborted).WithStartTime(time.Now()).WithEndTime(time.Now())
	if err := repairRunBuildErr(b); err != nil {
		t.Fatal(err)
	}
}

func TestRepairRun_testAbortedWithNoEndTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateAborted).WithStartTime(time.Now()).WithPauseTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testDoneWithPauseTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateDone).WithStartTime(time.Now()).
		WithPauseTime(time.Now()).WithEndTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRun_testDone(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateDone).WithStartTime(time.Now()).WithEndTime(time.Now())
	if err := repairRunBuildErr(b); err != nil {
		t.Fatal(err)
	}
}

func TestRepairRun_testDoneWithNoEndTime(t *testing.T) {
	b := repairRunBaseBuilder().WithRunState(RunStateDone).WithStartTime(time.Now()).WithPauseTime(time.Now())
	if repairRunBuildErr(b) == nil {
		t.Fatal("expected error")
	}
}

func TestRepairRunBuilder_MissingRequired(t *testing.T) {
	id := NewTimeUUID()
	cases := []struct {
		name string
		b    RepairRunBuilder
		want string
	}{
		{"repairParallelism", NewRepairRunBuilder("test", id).WithTables(nil).WithIntensity(1).WithSegmentCount(1),
			"repairParallelism(..) must be called before build(..)"},
		{"intensity", NewRepairRunBuilder("test", id).WithRepairParallelism(RepairParallelismParallel).WithTables(nil).WithSegmentCount(1),
			"intensity(..) must be called before build(..)"},
		{"segmentCount", NewRepairRunBuilder("test", id).WithRepairParallelism(RepairParallelismParallel).WithTables(nil).WithIntensity(1),
			"segmentCount(..) must be called before build(..)"},
		{"tables", NewRepairRunBuilder("test", id).WithRepairParallelism(RepairParallelismParallel).WithIntensity(1).WithSegmentCount(1),
			"tables(..) must be called before build(..)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := repairRunBuildErr(c.b)
			if err == nil || err.Error() != c.want {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
		})
	}
}

func TestRepairRunBuilder_StateMessages(t *testing.T) {
	err := repairRunBuildErr(repairRunBaseBuilder().WithRunState(RunStateRunning))
	if err == nil || !strings.HasPrefix(err.Error(), "startTime only valid when runState is not NOT_STARTED. ") {
		t.Fatalf("err = %v", err)
	}
}

func TestRepairRunBuilder_Defaults(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	b := repairRunBaseBuilder()
	after := time.Now()
	r, err := b.Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if r.RunState != RunStateNotStarted || r.Cause != "" || r.Owner != "" || r.LastEvent != "no events" {
		t.Fatalf("defaults wrong: %+v", r)
	}
	if r.CreationTime.Before(before) || r.CreationTime.After(after) {
		t.Fatalf("CreationTime %v outside [%v, %v]", r.CreationTime, before, after)
	}
	if r.CreationTime.Nanosecond()%int(time.Millisecond) != 0 {
		t.Fatalf("CreationTime not truncated: %v", r.CreationTime)
	}
	if b.ClusterName != "test" {
		t.Fatalf("ClusterName = %q", b.ClusterName)
	}
}

func TestRepairRunBuilder_RunStateClearsPauseTime(t *testing.T) {
	paused, err := repairRunBaseBuilder().WithRunState(RunStatePaused).
		WithStartTime(time.Now()).WithPauseTime(time.Now()).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	r, err := paused.With().WithRunState(RunStateRunning).Build(paused.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !r.PauseTime.IsZero() {
		t.Fatalf("PauseTime = %v", r.PauseTime)
	}
}

func TestRepairRunBuilder_TruncatesToMillis(t *testing.T) {
	in := time.Date(2020, 1, 2, 12, 0, 0, 1_500_000, time.UTC)
	r, err := repairRunBaseBuilder().WithRunState(RunStateRunning).WithStartTime(in).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2020, 1, 2, 12, 0, 0, 1_000_000, time.UTC)
	if !r.StartTime.Equal(want) {
		t.Fatalf("StartTime = %v, want %v", r.StartTime, want)
	}
}

func TestRepairRun_WithRoundTrips(t *testing.T) {
	now := time.Now()
	r, err := repairRunBaseBuilder().WithRunState(RunStatePaused).WithCause("c").WithOwner("o").
		WithLastEvent("e").WithAdaptiveSchedule(true).
		WithStartTime(now).WithPauseTime(now).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := r.With().Build(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if r2.ID != r.ID || r2.RunState != r.RunState || r2.Cause != "c" || r2.Owner != "o" ||
		r2.LastEvent != "e" || !r2.AdaptiveSchedule || !r2.StartTime.Equal(r.StartTime) ||
		!r2.PauseTime.Equal(r.PauseTime) || !r2.CreationTime.Equal(r.CreationTime) ||
		r2.Intensity != 1.0 || r2.SegmentCount != 10 || r2.RepairParallelism != r.RepairParallelism ||
		r2.RepairUnitID != r.RepairUnitID || r2.ClusterName != "test" || len(r2.Tables) != 1 {
		t.Fatalf("round trip differs: %+v vs %+v", r, r2)
	}
	// An empty (non-nil or nil) table list is still "set".
	e, err := repairRunBaseBuilder().WithTables(nil).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.With().Build(e.ID); err != nil {
		t.Fatal(err)
	}
}

func repairRunWithTimes(t *testing.T, start, end time.Time) RepairRun {
	t.Helper()
	b := repairRunBaseBuilder()
	if !start.IsZero() {
		b = b.WithRunState(RunStateRunning).WithStartTime(start)
	}
	if !end.IsZero() {
		b = b.WithRunState(RunStateDone).WithStartTime(start).WithEndTime(end)
	}
	r, err := b.Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRepairRun_CompareUnsetEndTimeIsNow(t *testing.T) {
	a := repairRunWithTimes(t, time.Now().Add(-2*time.Hour), time.Time{})
	b := repairRunWithTimes(t, time.Now().Add(-3*time.Hour), time.Now().Add(-time.Hour))
	if got := a.Compare(b); got != -1 {
		t.Fatalf("a.Compare(b) = %d, want -1", got)
	}
	if got := b.Compare(a); got != 1 {
		t.Fatalf("b.Compare(a) = %d, want 1", got)
	}
}

func TestRepairRun_CompareByStartWhenEndEqual(t *testing.T) {
	end := time.Now().Add(-time.Hour)
	later := repairRunWithTimes(t, time.Now().Add(-2*time.Hour), end)
	earlier := repairRunWithTimes(t, time.Now().Add(-3*time.Hour), end)
	if got := later.Compare(earlier); got != -1 {
		t.Fatalf("later.Compare(earlier) = %d, want -1", got)
	}
	if got := later.Compare(later); got != 0 {
		t.Fatalf("self compare = %d", got)
	}
}

func TestRepairRun_WithDoesNotAliasTables(t *testing.T) {
	in := []string{"a", "b"}
	r, err := repairRunBaseBuilder().WithTables(in).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	in[0] = "zzz"
	if r.Tables[0] != "a" {
		t.Fatalf("input mutation leaked: %v", r.Tables)
	}
	b := r.With()
	r.Tables[0] = "yyy"
	r3, err := b.Build(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if r3.Tables[0] != "a" {
		t.Fatalf("mutating the run leaked into the builder: %v", r3.Tables)
	}
	r.Tables[0] = "a"
	r2, err := r.With().WithTables([]string{"c"}).Build(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if r.Tables[0] != "a" || r2.Tables[0] != "c" {
		t.Fatalf("r=%v r2=%v", r.Tables, r2.Tables)
	}
}

func TestRepairRun_String(t *testing.T) {
	r, err := repairRunBaseBuilder().Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if want := "RepairRun[" + r.ID.String() + "] for test"; r.String() != want {
		t.Fatalf("String() = %q, want %q", r.String(), want)
	}
}

func TestRepairRun_CompareUnsetEndTimeIsNowFuture(t *testing.T) {
	a := repairRunWithTimes(t, time.Now().Add(-2*time.Hour), time.Time{})
	b := repairRunWithTimes(t, time.Now().Add(-3*time.Hour), time.Now().Add(time.Hour))
	if got := a.Compare(b); got != 1 {
		t.Fatalf("a.Compare(b) = %d, want 1", got)
	}
}

func TestRepairRun_CompareAtFixedNow(t *testing.T) {
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	a := repairRunWithTimes(t, now.Add(-2*time.Hour), time.Time{})
	b := repairRunWithTimes(t, now.Add(-3*time.Hour), now.Add(-time.Hour))
	if got := a.CompareAt(b, now); got != -1 {
		t.Fatalf("a.CompareAt(b, now) = %d, want -1", got)
	}
	// A later "now" than b's end keeps the unset end ahead; an earlier one puts it behind.
	if got := a.CompareAt(b, now.Add(-2*time.Hour)); got != 1 {
		t.Fatalf("a.CompareAt(b, early) = %d, want 1", got)
	}
}

func TestRepairRunBuilder_WithTruncatesStructTimes(t *testing.T) {
	ns := time.Date(2030, 1, 1, 12, 0, 0, 123456789, time.UTC)
	r := repairRunWithTimes(t, ns, ns)
	r.CreationTime, r.StartTime, r.EndTime = ns, ns, ns
	r2, err := r.With().Build(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tm := range []time.Time{r2.CreationTime, r2.StartTime, r2.EndTime} {
		if tm.Nanosecond() != 123000000 {
			t.Errorf("not truncated: %v", tm)
		}
	}
}

// Java's testAbortedWithNoEndTime and testDoneWithNoEndTime also set a pause time, so they fail on
// the pausedTime rule first and never reach the "endTime must be set" check. This test does.
func TestRepairRunBuilder_TerminatedWithoutEndTime(t *testing.T) {
	for _, s := range []RunState{RunStateDone, RunStateError, RunStateAborted, RunStateDeleted} {
		err := repairRunBuildErr(repairRunBaseBuilder().WithRunState(s).WithStartTime(time.Now()))
		if err == nil || !strings.HasPrefix(err.Error(), "endTime must be set when runState is terminated. ") {
			t.Errorf("%v: err = %v", s, err)
		}
	}
}

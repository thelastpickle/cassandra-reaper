package core

import (
	"reflect"
	"slices"
	"testing"
	"time"
)

func repairSchedulePtr[T any](v T) *T { return &v }

func repairScheduleBaseBuilder() RepairScheduleBuilder {
	return NewRepairScheduleBuilder(NewTimeUUID()).
		WithDaysBetween(1).
		WithIntensity(1.0).
		WithSegmentCountPerNode(2).
		WithOwner("test").
		WithRepairParallelism(RepairParallelismParallel).
		WithNextActivation(time.Now())
}

func TestEditableRepairSchedule_testEditableValueInheritance(t *testing.T) {
	s, err := repairScheduleBaseBuilder().Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if s.DaysBetween != 1 {
		t.Fatalf("DaysBetween = %d", s.DaysBetween)
	}
	if s.Intensity != 1.0 {
		t.Fatalf("Intensity = %v", s.Intensity)
	}
	if s.SegmentCountPerNode != 2 {
		t.Fatalf("SegmentCountPerNode = %d", s.SegmentCountPerNode)
	}
	if s.Owner != "test" {
		t.Fatalf("Owner = %q", s.Owner)
	}
}

func TestRepairScheduleBuilder_MissingRequired(t *testing.T) {
	id := NewTimeUUID()
	cases := []struct {
		name string
		b    RepairScheduleBuilder
		want string
	}{
		{"daysBetween", NewRepairScheduleBuilder(id), "daysBetween(..) must be called before build(..)"},
		{"nextActivation", NewRepairScheduleBuilder(id).WithDaysBetween(1), "nextActivation(..) must be called before build(..)"},
		{"zero nextActivation", NewRepairScheduleBuilder(id).WithDaysBetween(1).WithNextActivation(time.Time{}), "nextActivation(..) must be called before build(..)"},
		{"repairParallelism", NewRepairScheduleBuilder(id).WithDaysBetween(1).WithNextActivation(time.Now()), "repairParallelism(..) must be called before build(..)"},
		{"intensity", NewRepairScheduleBuilder(id).WithDaysBetween(1).WithNextActivation(time.Now()).WithRepairParallelism(RepairParallelismParallel), "intensity(..) must be called before build(..)"},
		{"segmentCountPerNode", NewRepairScheduleBuilder(id).WithDaysBetween(1).WithNextActivation(time.Now()).WithRepairParallelism(RepairParallelismParallel).WithIntensity(0.5), "segmentCountPerNode(..) must be called before build(..)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := c.b.Build(NewTimeUUID())
			if err == nil || err.Error() != c.want {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
		})
	}
}

func TestRepairScheduleBuilder_Defaults(t *testing.T) {
	s, err := repairScheduleBaseBuilder().WithOwner("").Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if s.State != ScheduleStateActive {
		t.Fatalf("State = %v", s.State)
	}
	if s.Owner != "" || s.Adaptive || s.PercentUnrepairedThreshold != -1 || len(s.RunHistory) != 0 {
		t.Fatalf("unexpected defaults: %+v", s)
	}
	if s.CreationTime.IsZero() || !s.CreationTime.Equal(s.CreationTime.Truncate(time.Millisecond)) {
		t.Fatalf("CreationTime = %v", s.CreationTime)
	}
	if !s.PauseTime.IsZero() || !s.LastRun.IsZero() {
		t.Fatalf("pause/lastRun should be unset: %+v", s)
	}
}

func TestRepairSchedule_FollowingActivation(t *testing.T) {
	s := RepairSchedule{
		NextActivation: time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC),
		DaysBetween:    7,
	}
	want := time.Date(2026, 3, 8, 10, 0, 0, 0, time.UTC)
	if got := s.FollowingActivation(); !got.Equal(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestRepairSchedule_String(t *testing.T) {
	id := NewTimeUUID()
	if got, want := (RepairSchedule{ID: id}).String(), "RepairSchedule["+id.String()+"]"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRepairSchedule_RunHistoryNotAliased(t *testing.T) {
	a, b, c := NewTimeUUID(), NewTimeUUID(), NewTimeUUID()
	in := []UUID{a, b}
	s, err := repairScheduleBaseBuilder().WithRunHistory(in).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	in[0] = c
	if !slices.Equal(s.RunHistory, []UUID{a, b}) {
		t.Fatalf("builder input aliased: %v", s.RunHistory)
	}
	bld := s.With()
	s.RunHistory[1] = c
	s2, err := bld.Build(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s2.RunHistory, []UUID{a, b}) {
		t.Fatalf("With() aliased: %v", s2.RunHistory)
	}
	s2.RunHistory[0] = c
	s3, _ := bld.Build(s.ID)
	if !slices.Equal(s3.RunHistory, []UUID{a, b}) {
		t.Fatalf("Build aliased: %v", s3.RunHistory)
	}
}

func TestRepairSchedule_RunHistoryOrderPreserved(t *testing.T) {
	a, b := NewTimeUUID(), NewTimeUUID()
	s, err := repairScheduleBaseBuilder().WithRunHistory([]UUID{b, a, b}).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.RunHistory, []UUID{b, a, b}) {
		t.Fatalf("RunHistory = %v", s.RunHistory)
	}
}

func TestRepairSchedule_WithRoundTrip(t *testing.T) {
	s, err := repairScheduleBaseBuilder().
		WithState(ScheduleStatePaused).
		WithRunHistory([]UUID{NewTimeUUID(), NewTimeUUID()}).
		WithCreationTime(time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)).
		WithPauseTime(time.Date(2026, 1, 3, 3, 4, 5, 0, time.UTC)).
		WithAdaptive(true).
		WithPercentUnrepairedThreshold(30).
		WithLastRun(NewTimeUUID()).
		Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.With().Build(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, s) {
		t.Fatalf("round trip differs:\n%+v\n%+v", got, s)
	}
}

func TestRepairScheduleBuilder_TruncatesToMillis(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 123_456_789, time.UTC)
	s, err := repairScheduleBaseBuilder().WithNextActivation(ts).WithCreationTime(ts).WithPauseTime(ts).Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	want := ts.Truncate(time.Millisecond)
	if !s.NextActivation.Equal(want) || !s.CreationTime.Equal(want) || !s.PauseTime.Equal(want) {
		t.Fatalf("not truncated: %+v", s)
	}
}

func TestEditableRepairSchedule_PercentUnrepairedThresholdOrDefault(t *testing.T) {
	if got := (EditableRepairSchedule{}).PercentUnrepairedThresholdOrDefault(); got != -1 {
		t.Fatalf("nil -> %d", got)
	}
	if got := (EditableRepairSchedule{PercentUnrepairedThreshold: repairSchedulePtr(30)}).PercentUnrepairedThresholdOrDefault(); got != 30 {
		t.Fatalf("30 -> %d", got)
	}
}

func TestRepairScheduleBuilder_WithTruncatesStructTimes(t *testing.T) {
	ns := time.Date(2030, 1, 1, 12, 0, 0, 123456789, time.UTC)
	s, err := repairScheduleBaseBuilder().Build(NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	s.CreationTime, s.NextActivation, s.PauseTime = ns, ns, ns
	s2, err := s.With().Build(s.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tm := range []time.Time{s2.CreationTime, s2.NextActivation, s2.PauseTime} {
		if tm.Nanosecond() != 123000000 {
			t.Errorf("not truncated: %v", tm)
		}
	}
}

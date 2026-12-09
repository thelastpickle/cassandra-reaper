package core

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Java field / member                  | Go field / member                 | Notes
// RepairRun.id                         | RepairRun.ID                      | UUID; the zero UUID stands for null.
// RepairRun.cause                      | RepairRun.Cause                   | string.
// RepairRun.owner                      | RepairRun.Owner                   | string.
// RepairRun.clusterName                | RepairRun.ClusterName             | string.
// RepairRun.repairUnitId               | RepairRun.RepairUnitID            | UUID.
// RepairRun.runState                   | RepairRun.RunState                | RunState (enums.go). The nested Java enum RepairRun.RunState lives in enums.go.
// RepairRun.creationTime               | RepairRun.CreationTime            | time.Time, truncated to ms.
// RepairRun.startTime                  | RepairRun.StartTime               | time.Time, truncated to ms; zero stands for null.
// RepairRun.endTime                    | RepairRun.EndTime                 | time.Time, truncated to ms; zero stands for null.
// RepairRun.pauseTime                  | RepairRun.PauseTime               | time.Time, truncated to ms; zero stands for null.
// RepairRun.intensity                  | RepairRun.Intensity               | float64.
// RepairRun.lastEvent                  | RepairRun.LastEvent               | string.
// RepairRun.segmentCount               | RepairRun.SegmentCount            | int.
// RepairRun.repairParallelism          | RepairRun.RepairParallelism       | RepairParallelism (enums.go).
// RepairRun.tables (Set<String>)       | RepairRun.Tables                  | Sorted, deduplicated []string, copied on the way in and out of builders.
// RepairRun.adaptiveSchedule           | RepairRun.AdaptiveSchedule        | bool (Java getter returns Boolean).
// RepairRun.builder(cluster, unit)     | NewRepairRunBuilder               | Defaults: NOT_STARTED, creationTime = now (ms), cause "", owner "", lastEvent "no events".
// RepairRun.with()                     | RepairRun.With()                  | Seeds every field; the tables are copied.
// Builder.clusterName/repairUnitId     | RepairRunBuilder.ClusterName/RepairUnitID | Exported read-only fields, as the Java ones are public.
// Builder.intensity/segmentCount/...   | unexported pointers/set-flags     | Optional in Java, required at build().
// Builder.runState                     | WithRunState                      | Clears the pause time unless the state is PAUSED.
// Builder.<time>(DateTime)             | With<Time>                        | Truncates to the millisecond; zero unsets.
// Builder.tables(Set)                  | WithTables                        | Copy, sort and deduplicate instead of Collections.unmodifiableSet.
// Builder.build(UUID)                  | RepairRunBuilder.Build(id)        | The four "must be called" checks, then six state/timestamp checks, Java order and messages. Java's %s becomes %v; a null time prints as the zero time.Time.
// RepairRun.compareTo                  | RepairRun.Compare                 | EndTime then StartTime, descending; a zero time compares as now (Joda DateTimeComparator).
//                                      | RepairRun.CompareAt               | Go-only: Compare with an injectable "now" (Compare passes time.Now()).
// RepairRun.equals / hashCode          | (none)                            | Not ported: callers compare IDs.
// RepairRun.toString                   | RepairRun.String                  | "RepairRun[<id>] for <clusterName>".

// RepairRun is one run of a repair unit.
type RepairRun struct {
	ID, RepairUnitID                            UUID
	ClusterName, Cause, Owner                   string
	RunState                                    RunState
	CreationTime, StartTime, EndTime, PauseTime time.Time
	Intensity                                   float64
	LastEvent                                   string
	SegmentCount                                int
	RepairParallelism                           RepairParallelism
	Tables                                      []string
	AdaptiveSchedule                            bool
}

// RepairRunBuilder builds a RepairRun.
type RepairRunBuilder struct {
	ClusterName  string
	RepairUnitID UUID

	runState                                    RunState
	creationTime, startTime, endTime, pauseTime time.Time
	intensity                                   *float64
	cause, owner, lastEvent                     string
	segmentCount                                *int
	repairParallelism                           *RepairParallelism
	tables                                      []string
	tablesSet                                   bool
	adaptiveSchedule                            bool
}

// NewRepairRunBuilder returns a builder with the Java defaults.
func NewRepairRunBuilder(clusterName string, repairUnitID UUID) RepairRunBuilder {
	return RepairRunBuilder{
		ClusterName:  clusterName,
		RepairUnitID: repairUnitID,
		runState:     RunStateNotStarted,
		creationTime: truncMillis(time.Now()),
		lastEvent:    "no events",
	}
}

// With returns a builder seeded from r. The tables are copied.
func (r RepairRun) With() RepairRunBuilder {
	intensity, segments, par := r.Intensity, r.SegmentCount, r.RepairParallelism
	return RepairRunBuilder{
		ClusterName:       r.ClusterName,
		RepairUnitID:      r.RepairUnitID,
		runState:          r.RunState,
		creationTime:      r.CreationTime,
		startTime:         r.StartTime,
		endTime:           r.EndTime,
		pauseTime:         r.PauseTime,
		intensity:         &intensity,
		cause:             r.Cause,
		owner:             r.Owner,
		lastEvent:         r.LastEvent,
		segmentCount:      &segments,
		repairParallelism: &par,
		tables:            slices.Clone(r.Tables),
		tablesSet:         true,
		adaptiveSchedule:  r.AdaptiveSchedule,
	}
}

// WithRunState sets the state and clears the pause time unless it is PAUSED.
func (b RepairRunBuilder) WithRunState(v RunState) RepairRunBuilder {
	b.runState = v
	if v != RunStatePaused {
		b.pauseTime = time.Time{}
	}
	return b
}

// WithCreationTime sets the creation time.
func (b RepairRunBuilder) WithCreationTime(v time.Time) RepairRunBuilder {
	b.creationTime = truncMillis(v)
	return b
}

// WithStartTime sets the start time; zero unsets it.
func (b RepairRunBuilder) WithStartTime(v time.Time) RepairRunBuilder {
	b.startTime = truncMillis(v)
	return b
}

// WithEndTime sets the end time; zero unsets it.
func (b RepairRunBuilder) WithEndTime(v time.Time) RepairRunBuilder {
	b.endTime = truncMillis(v)
	return b
}

// WithPauseTime sets the pause time; zero unsets it.
func (b RepairRunBuilder) WithPauseTime(v time.Time) RepairRunBuilder {
	b.pauseTime = truncMillis(v)
	return b
}

// WithIntensity sets the intensity.
func (b RepairRunBuilder) WithIntensity(v float64) RepairRunBuilder {
	b.intensity = &v
	return b
}

// WithCause sets the cause.
func (b RepairRunBuilder) WithCause(v string) RepairRunBuilder {
	b.cause = v
	return b
}

// WithOwner sets the owner.
func (b RepairRunBuilder) WithOwner(v string) RepairRunBuilder {
	b.owner = v
	return b
}

// WithLastEvent sets the last event.
func (b RepairRunBuilder) WithLastEvent(v string) RepairRunBuilder {
	b.lastEvent = v
	return b
}

// WithSegmentCount sets the segment count.
func (b RepairRunBuilder) WithSegmentCount(v int) RepairRunBuilder {
	b.segmentCount = &v
	return b
}

// WithRepairParallelism sets the repair parallelism.
func (b RepairRunBuilder) WithRepairParallelism(v RepairParallelism) RepairRunBuilder {
	b.repairParallelism = &v
	return b
}

// WithTables sets the tables (copied, sorted, deduplicated).
func (b RepairRunBuilder) WithTables(v []string) RepairRunBuilder {
	b.tables = sortedUnique(v)
	b.tablesSet = true
	return b
}

// WithAdaptiveSchedule sets the adaptive schedule flag.
func (b RepairRunBuilder) WithAdaptiveSchedule(v bool) RepairRunBuilder {
	b.adaptiveSchedule = v
	return b
}

// Build returns the RepairRun with the given id, applying Java's checks in order.
func (b RepairRunBuilder) Build(id UUID) (RepairRun, error) {
	switch {
	case b.repairParallelism == nil:
		return RepairRun{}, errors.New("repairParallelism(..) must be called before build(..)")
	case b.intensity == nil:
		return RepairRun{}, errors.New("intensity(..) must be called before build(..)")
	case b.segmentCount == nil:
		return RepairRun{}, errors.New("segmentCount(..) must be called before build(..)")
	case !b.tablesSet:
		return RepairRun{}, errors.New("tables(..) must be called before build(..)")
	}

	s := b.runState
	switch {
	case s != RunStateNotStarted && b.startTime.IsZero():
		return RepairRun{}, fmt.Errorf("startTime only valid when runState is not NOT_STARTED. %v %v", s, b.startTime)
	case s == RunStateNotStarted && !b.startTime.IsZero():
		return RepairRun{}, fmt.Errorf("startTime must be null when runState is NOT_STARTED. %v %v", s, b.startTime)
	case s != RunStatePaused && !b.pauseTime.IsZero():
		return RepairRun{}, fmt.Errorf("pausedTime only valid when runState is PAUSED. %v %v", s, b.pauseTime)
	case s == RunStatePaused && b.pauseTime.IsZero():
		return RepairRun{}, fmt.Errorf("pausedTime must be set when runState is PAUSED. %v %v", s, b.pauseTime)
	case !s.IsTerminated() && !b.endTime.IsZero():
		return RepairRun{}, fmt.Errorf("endTime only valid when runState is terminated. %v %v", s, b.endTime)
	case s.IsTerminated() && b.endTime.IsZero():
		return RepairRun{}, fmt.Errorf("endTime must be set when runState is terminated. %v %v", s, b.endTime)
	}

	return RepairRun{
		ID:                id,
		RepairUnitID:      b.RepairUnitID,
		ClusterName:       b.ClusterName,
		Cause:             b.cause,
		Owner:             b.owner,
		RunState:          s,
		CreationTime:      truncMillis(b.creationTime),
		StartTime:         truncMillis(b.startTime),
		EndTime:           truncMillis(b.endTime),
		PauseTime:         truncMillis(b.pauseTime),
		Intensity:         *b.intensity,
		LastEvent:         b.lastEvent,
		SegmentCount:      *b.segmentCount,
		RepairParallelism: *b.repairParallelism,
		Tables:            sortedUnique(b.tables),
		AdaptiveSchedule:  b.adaptiveSchedule,
	}, nil
}

// Compare orders runs by EndTime then StartTime, descending (latest first).
// A zero time compares as now, like Joda's DateTimeComparator does for null.
func (r RepairRun) Compare(o RepairRun) int {
	return r.CompareAt(o, time.Now())
}

// CompareAt is Compare with an explicit "now" for unset times.
func (r RepairRun) CompareAt(o RepairRun, now time.Time) int {
	orNow := func(t time.Time) time.Time {
		if t.IsZero() {
			return now
		}
		return t
	}
	if c := orNow(r.EndTime).Compare(orNow(o.EndTime)); c != 0 {
		return -c
	}
	return -orNow(r.StartTime).Compare(orNow(o.StartTime))
}

// String returns "RepairRun[<id>] for <clusterName>".
func (r RepairRun) String() string {
	return fmt.Sprintf("RepairRun[%s] for %s", r.ID, r.ClusterName)
}

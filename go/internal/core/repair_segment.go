package core

import (
	"errors"
	"maps"
	"math/big"
	"time"
)

// Java field / member                  | Go field / member                    | Notes
// RepairSegment.id                     | RepairSegment.ID                     | UUID; the zero UUID stands for null (storage assigns it).
// RepairSegment.runId                  | RepairSegment.RunID                  | UUID; required at build().
// RepairSegment.repairUnitId           | RepairSegment.RepairUnitID           | UUID.
// RepairSegment.tokenRange             | RepairSegment.TokenRange             | Segment, cloned on every path in and out of builders.
// RepairSegment.failCount              | RepairSegment.FailCount              | int.
// RepairSegment.state                  | RepairSegment.State                  | SegmentState (enums.go); nested Java enum RepairSegment.State.
// RepairSegment.coordinatorHost        | RepairSegment.CoordinatorHost        | string; "" stands for null.
// RepairSegment.startTime              | RepairSegment.StartTime              | time.Time, truncated to ms; zero stands for null.
// RepairSegment.endTime                | RepairSegment.EndTime                | time.Time, truncated to ms; zero stands for null.
// RepairSegment.replicas               | RepairSegment.Replicas               | map[string]string, cloned (maps.Clone) on every path in and out of builders, nil when empty; ConcurrentHashMap is dropped.
// RepairSegment.hostID                 | RepairSegment.HostID                 | UUID; only populated for incremental repairs, zero otherwise.
// RepairSegment.getStartToken/EndToken | StartToken / EndToken                | From TokenRange.BaseRange.
// RepairSegment.hasStartTime/EndTime   | HasStartTime / HasEndTime            | !IsZero().
// RepairSegment.builder(seg, unit)     | NewRepairSegmentBuilder              | NOT_STARTED, failCount 0, replicas copied from seg. A zero repairUnitID records an error (Java NPE).
// RepairSegment.with()                 | RepairSegment.With()                 | Seeds every field; segment and replicas are cloned.
// RepairSegment.reset()                | RepairSegment.Reset()                | With(), NOT_STARTED, both times cleared directly (bypasses the WithStartTime unset check).
// Builder.withRunId / withRepairUnitId | WithRunID / WithRepairUnitID         | A zero UUID records an error (Java checkNotNull).
// Builder.withStartTime                | WithStartTime                        | Truncates to ms; zero while endTime is set records "unsetting startTime only permitted if endTime unset".
// Builder.withEndTime                  | WithEndTime                          | Truncates to ms; zero unsets.
// Builder.build()                      | RepairSegmentBuilder.Build           | runId required, then the three STRICT checks in Java order with Java messages.
// STRICT / reaper.disableSegmentChecks | (dropped)                            | JVM system property with no REAPER_* equivalent: Go always runs the strict checks; the lenient branch is not ported.
// RepairSegment JSON annotations       | (none)                               | JSON belongs to RGO-37 / RGO-07.

// RepairSegment is one segment of a repair run.
type RepairSegment struct {
	ID, RunID, RepairUnitID UUID
	TokenRange              Segment
	FailCount               int
	State                   SegmentState
	CoordinatorHost         string
	StartTime, EndTime      time.Time
	Replicas                map[string]string
	HostID                  UUID
}

// RepairSegmentBuilder builds a RepairSegment.
type RepairSegmentBuilder struct {
	id, runID, repairUnitID UUID
	tokenRange              Segment
	failCount               int
	state                   SegmentState
	coordinatorHost         string
	startTime, endTime      time.Time
	replicas                map[string]string
	hostID                  UUID
	err                     error
}

// StartToken returns the start of the base range.
func (s RepairSegment) StartToken() *big.Int { return s.TokenRange.BaseRange.Start }

// EndToken returns the end of the base range.
func (s RepairSegment) EndToken() *big.Int { return s.TokenRange.BaseRange.End }

// HasStartTime reports whether a start time is set.
func (s RepairSegment) HasStartTime() bool { return !s.StartTime.IsZero() }

// HasEndTime reports whether an end time is set.
func (s RepairSegment) HasEndTime() bool { return !s.EndTime.IsZero() }

// NewRepairSegmentBuilder returns a builder with the Java defaults.
func NewRepairSegmentBuilder(tokenRange Segment, repairUnitID UUID) RepairSegmentBuilder {
	b := RepairSegmentBuilder{
		tokenRange: cloneSegment(tokenRange),
		state:      SegmentStateNotStarted,
		replicas:   maps.Clone(tokenRange.Replicas),
	}
	if repairUnitID.IsZero() {
		b.err = errors.New("repairUnitId must not be null")
		return b
	}
	b.repairUnitID = repairUnitID
	return b
}

// With returns a builder seeded from s. The segment and replicas are cloned.
func (s RepairSegment) With() RepairSegmentBuilder {
	return RepairSegmentBuilder{
		id:              s.ID,
		runID:           s.RunID,
		repairUnitID:    s.RepairUnitID,
		tokenRange:      cloneSegment(s.TokenRange),
		failCount:       s.FailCount,
		state:           s.State,
		coordinatorHost: s.CoordinatorHost,
		startTime:       s.StartTime,
		endTime:         s.EndTime,
		replicas:        maps.Clone(s.Replicas),
		hostID:          s.HostID,
	}
}

// Reset returns With() with state NOT_STARTED and both times cleared.
func (s RepairSegment) Reset() RepairSegmentBuilder {
	b := s.With()
	b.state = SegmentStateNotStarted
	b.startTime = time.Time{}
	b.endTime = time.Time{}
	return b
}

func (b RepairSegmentBuilder) fail(msg string) RepairSegmentBuilder {
	if b.err == nil {
		b.err = errors.New(msg)
	}
	return b
}

// WithRunID sets the run id; zero records an error.
func (b RepairSegmentBuilder) WithRunID(v UUID) RepairSegmentBuilder {
	if v.IsZero() {
		return b.fail("runId must not be null")
	}
	b.runID = v
	return b
}

// WithRepairUnitID sets the repair unit id; zero records an error.
func (b RepairSegmentBuilder) WithRepairUnitID(v UUID) RepairSegmentBuilder {
	if v.IsZero() {
		return b.fail("repairUnitId must not be null")
	}
	b.repairUnitID = v
	return b
}

// WithTokenRange sets the token range (cloned).
func (b RepairSegmentBuilder) WithTokenRange(v Segment) RepairSegmentBuilder {
	b.tokenRange = cloneSegment(v)
	return b
}

// WithFailCount sets the fail count.
func (b RepairSegmentBuilder) WithFailCount(v int) RepairSegmentBuilder {
	b.failCount = v
	return b
}

// WithState sets the state.
func (b RepairSegmentBuilder) WithState(v SegmentState) RepairSegmentBuilder {
	b.state = v
	return b
}

// WithCoordinatorHost sets the coordinator host.
func (b RepairSegmentBuilder) WithCoordinatorHost(v string) RepairSegmentBuilder {
	b.coordinatorHost = v
	return b
}

// WithStartTime sets the start time; zero unsets it, which is only permitted while the end time is unset.
func (b RepairSegmentBuilder) WithStartTime(v time.Time) RepairSegmentBuilder {
	if v.IsZero() && !b.endTime.IsZero() {
		return b.fail("unsetting startTime only permitted if endTime unset")
	}
	b.startTime = truncMillis(v)
	return b
}

// WithEndTime sets the end time; zero unsets it.
func (b RepairSegmentBuilder) WithEndTime(v time.Time) RepairSegmentBuilder {
	b.endTime = truncMillis(v)
	return b
}

// WithID sets the segment id.
func (b RepairSegmentBuilder) WithID(v UUID) RepairSegmentBuilder {
	b.id = v
	return b
}

// WithReplicas sets the replicas (copied).
func (b RepairSegmentBuilder) WithReplicas(v map[string]string) RepairSegmentBuilder {
	b.replicas = maps.Clone(v)
	return b
}

// WithHostID sets the host id.
func (b RepairSegmentBuilder) WithHostID(v UUID) RepairSegmentBuilder {
	b.hostID = v
	return b
}

// Build validates the builder and returns the segment.
func (b RepairSegmentBuilder) Build() (RepairSegment, error) {
	if b.err != nil {
		return RepairSegment{}, b.err
	}
	if b.runID.IsZero() {
		return RepairSegment{}, errors.New("runId must not be null")
	}
	if b.startTime.IsZero() && !b.endTime.IsZero() {
		return RepairSegment{}, errors.New("if endTime is set, so must startTime be set")
	}
	if !b.endTime.IsZero() && b.state != SegmentStateDone {
		return RepairSegment{}, errors.New("endTime can only be set if segment is DONE")
	}
	if b.startTime.IsZero() && b.state != SegmentStateNotStarted {
		return RepairSegment{}, errors.New("startTime must be set if segment is RUNNING or DONE")
	}
	startTime, endTime := truncMillis(b.startTime), truncMillis(b.endTime)
	var replicas map[string]string
	if len(b.replicas) > 0 {
		replicas = maps.Clone(b.replicas)
	}
	return RepairSegment{
		ID:              b.id,
		RunID:           b.runID,
		RepairUnitID:    b.repairUnitID,
		TokenRange:      cloneSegment(b.tokenRange),
		FailCount:       b.failCount,
		State:           b.state,
		CoordinatorHost: b.coordinatorHost,
		StartTime:       startTime,
		EndTime:         endTime,
		Replicas:        replicas,
		HostID:          b.hostID,
	}, nil
}

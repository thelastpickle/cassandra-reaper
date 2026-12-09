package core

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Java field / member                         | Go field / member                          | Notes
// RepairSchedule extends EditableRepairSchedule | RepairSchedule + EditableRepairSchedule   | Java inheritance becomes concrete fields on RepairSchedule plus a separate pointer-field patch type for PATCH bodies.
// RepairSchedule.id                           | RepairSchedule.ID                          | UUID.
// RepairSchedule.repairUnitId                 | RepairSchedule.RepairUnitID                | UUID.
// RepairSchedule.state                        | RepairSchedule.State                       | ScheduleState (enums.go); the nested Java enum State lives there.
// RepairSchedule.nextActivation               | RepairSchedule.NextActivation              | time.Time, truncated to ms.
// RepairSchedule.runHistory (ImmutableList)   | RepairSchedule.RunHistory                  | []UUID, order preserved (a list, not a set); copied on the way in and out of builders.
// RepairSchedule.creationTime                 | RepairSchedule.CreationTime                | time.Time, truncated to ms.
// RepairSchedule.pauseTime                    | RepairSchedule.PauseTime                   | time.Time, truncated to ms; zero stands for null.
// RepairSchedule.lastRun                      | RepairSchedule.LastRun                     | UUID; the zero UUID stands for null.
// EditableRepairSchedule.daysBetween          | RepairSchedule.DaysBetween                 | int.
// EditableRepairSchedule.repairParallelism    | RepairSchedule.RepairParallelism           | RepairParallelism (enums.go).
// EditableRepairSchedule.intensity            | RepairSchedule.Intensity                   | float64.
// EditableRepairSchedule.owner                | RepairSchedule.Owner                       | string.
// EditableRepairSchedule.segmentCountPerNode  | RepairSchedule.SegmentCountPerNode         | int.
// EditableRepairSchedule.adaptive             | RepairSchedule.Adaptive                    | bool.
// EditableRepairSchedule.percentUnrepairedThreshold | RepairSchedule.PercentUnrepairedThreshold | int; -1 when unset, as the Java getter returns.
// EditableRepairSchedule fields               | EditableRepairSchedule                     | Pointer fields; nil means "not supplied". Annotations (@Min/@Max/@NullOrNotBlank) are not ported: validation is RGO-40. JSON names are RGO-37.
// EditableRepairSchedule.getPercentUnrepairedThreshold | PercentUnrepairedThresholdOrDefault | -1 when nil.
// RepairSchedule.builder(repairUnitId)        | NewRepairScheduleBuilder                   | Defaults: ACTIVE, empty runHistory, creationTime = now (ms), owner "", adaptive false, percentUnrepairedThreshold -1.
// RepairSchedule.with()                       | RepairSchedule.With                        | Seeds every field; the run history is copied.
// Builder.repairUnitId                        | RepairScheduleBuilder.RepairUnitID         | Exported read-only field, as the Java one is public.
// Builder.daysBetween/nextActivation/repairParallelism/intensity/segmentCountPerNode | unexported pointers/set-flags | Optional in Java, required at build(). A zero nextActivation counts as unset.
// Builder.<setter>                            | With<Field>                                | Time setters truncate to the millisecond; zero unsets.
// Builder.build(UUID)                         | RepairScheduleBuilder.Build(id)            | The five "must be called" checks in Java order, Java messages.
// RepairSchedule.getFollowingActivation       | RepairSchedule.FollowingActivation         | NextActivation + DaysBetween days (calendar days, like Joda plusDays).
// RepairSchedule.toString                     | RepairSchedule.String                      | "RepairSchedule[<id>]".
// RepairSchedule.getRunHistorySql, LongCollectionSqlType | (none)                      | Dropped: old SQL backend only.

// RepairSchedule is a recurring repair of a repair unit.
type RepairSchedule struct {
	ID, RepairUnitID           UUID
	State                      ScheduleState
	DaysBetween                int
	NextActivation             time.Time
	RunHistory                 []UUID
	RepairParallelism          RepairParallelism
	Intensity                  float64
	CreationTime               time.Time
	Owner                      string
	PauseTime                  time.Time
	SegmentCountPerNode        int
	Adaptive                   bool
	PercentUnrepairedThreshold int
	LastRun                    UUID
}

// EditableRepairSchedule is the PATCH body: nil fields are not supplied.
type EditableRepairSchedule struct {
	Owner                      *string
	RepairParallelism          *RepairParallelism
	Intensity                  *float64
	DaysBetween                *int
	SegmentCountPerNode        *int
	PercentUnrepairedThreshold *int
	Adaptive                   *bool
}

// PercentUnrepairedThresholdOrDefault returns the threshold, or -1 when unset.
func (e EditableRepairSchedule) PercentUnrepairedThresholdOrDefault() int {
	if e.PercentUnrepairedThreshold == nil {
		return -1
	}
	return *e.PercentUnrepairedThreshold
}

// FollowingActivation is the activation after NextActivation.
func (s RepairSchedule) FollowingActivation() time.Time {
	return s.NextActivation.AddDate(0, 0, s.DaysBetween)
}

func (s RepairSchedule) String() string {
	return fmt.Sprintf("RepairSchedule[%s]", s.ID)
}

// RepairScheduleBuilder builds a RepairSchedule.
type RepairScheduleBuilder struct {
	RepairUnitID UUID

	state                      ScheduleState
	daysBetween                *int
	nextActivation             time.Time
	runHistory                 []UUID
	repairParallelism          *RepairParallelism
	intensity                  *float64
	creationTime               time.Time
	owner                      string
	pauseTime                  time.Time
	segmentCountPerNode        *int
	adaptive                   bool
	percentUnrepairedThreshold int
	lastRun                    UUID
}

// NewRepairScheduleBuilder returns a builder with the Java defaults.
func NewRepairScheduleBuilder(repairUnitID UUID) RepairScheduleBuilder {
	return RepairScheduleBuilder{
		RepairUnitID:               repairUnitID,
		state:                      ScheduleStateActive,
		creationTime:               truncMillis(time.Now()),
		percentUnrepairedThreshold: -1,
	}
}

// With returns a builder seeded from s. The run history is copied.
func (s RepairSchedule) With() RepairScheduleBuilder {
	days, par, intensity, segs := s.DaysBetween, s.RepairParallelism, s.Intensity, s.SegmentCountPerNode
	return RepairScheduleBuilder{
		RepairUnitID:               s.RepairUnitID,
		state:                      s.State,
		daysBetween:                &days,
		nextActivation:             s.NextActivation,
		runHistory:                 slices.Clone(s.RunHistory),
		repairParallelism:          &par,
		intensity:                  &intensity,
		creationTime:               s.CreationTime,
		owner:                      s.Owner,
		pauseTime:                  s.PauseTime,
		segmentCountPerNode:        &segs,
		adaptive:                   s.Adaptive,
		percentUnrepairedThreshold: s.PercentUnrepairedThreshold,
		lastRun:                    s.LastRun,
	}
}

// WithState sets the state.
func (b RepairScheduleBuilder) WithState(v ScheduleState) RepairScheduleBuilder {
	b.state = v
	return b
}

// WithDaysBetween sets the days between activations.
func (b RepairScheduleBuilder) WithDaysBetween(v int) RepairScheduleBuilder {
	b.daysBetween = &v
	return b
}

// WithNextActivation sets the next activation; zero counts as unset.
func (b RepairScheduleBuilder) WithNextActivation(v time.Time) RepairScheduleBuilder {
	b.nextActivation = truncMillis(v)
	return b
}

// WithRunHistory sets the run history; the slice is copied.
func (b RepairScheduleBuilder) WithRunHistory(v []UUID) RepairScheduleBuilder {
	b.runHistory = slices.Clone(v)
	return b
}

// WithRepairParallelism sets the parallelism.
func (b RepairScheduleBuilder) WithRepairParallelism(v RepairParallelism) RepairScheduleBuilder {
	b.repairParallelism = &v
	return b
}

// WithIntensity sets the intensity.
func (b RepairScheduleBuilder) WithIntensity(v float64) RepairScheduleBuilder {
	b.intensity = &v
	return b
}

// WithCreationTime sets the creation time.
func (b RepairScheduleBuilder) WithCreationTime(v time.Time) RepairScheduleBuilder {
	b.creationTime = truncMillis(v)
	return b
}

// WithOwner sets the owner.
func (b RepairScheduleBuilder) WithOwner(v string) RepairScheduleBuilder {
	b.owner = v
	return b
}

// WithPauseTime sets the pause time; zero unsets it.
func (b RepairScheduleBuilder) WithPauseTime(v time.Time) RepairScheduleBuilder {
	b.pauseTime = truncMillis(v)
	return b
}

// WithSegmentCountPerNode sets the segment count per node.
func (b RepairScheduleBuilder) WithSegmentCountPerNode(v int) RepairScheduleBuilder {
	b.segmentCountPerNode = &v
	return b
}

// WithAdaptive sets the adaptive flag.
func (b RepairScheduleBuilder) WithAdaptive(v bool) RepairScheduleBuilder {
	b.adaptive = v
	return b
}

// WithPercentUnrepairedThreshold sets the threshold (-1 means unset).
func (b RepairScheduleBuilder) WithPercentUnrepairedThreshold(v int) RepairScheduleBuilder {
	b.percentUnrepairedThreshold = v
	return b
}

// WithLastRun sets the last run id.
func (b RepairScheduleBuilder) WithLastRun(v UUID) RepairScheduleBuilder {
	b.lastRun = v
	return b
}

// Build checks the required fields in Java order and returns the schedule.
func (b RepairScheduleBuilder) Build(id UUID) (RepairSchedule, error) {
	switch {
	case b.daysBetween == nil:
		return RepairSchedule{}, errors.New("daysBetween(..) must be called before build(..)")
	case b.nextActivation.IsZero():
		return RepairSchedule{}, errors.New("nextActivation(..) must be called before build(..)")
	case b.repairParallelism == nil:
		return RepairSchedule{}, errors.New("repairParallelism(..) must be called before build(..)")
	case b.intensity == nil:
		return RepairSchedule{}, errors.New("intensity(..) must be called before build(..)")
	case b.segmentCountPerNode == nil:
		return RepairSchedule{}, errors.New("segmentCountPerNode(..) must be called before build(..)")
	}
	return RepairSchedule{
		ID:                         id,
		RepairUnitID:               b.RepairUnitID,
		State:                      b.state,
		DaysBetween:                *b.daysBetween,
		NextActivation:             truncMillis(b.nextActivation),
		RunHistory:                 nilIfEmpty(b.runHistory),
		RepairParallelism:          *b.repairParallelism,
		Intensity:                  *b.intensity,
		CreationTime:               truncMillis(b.creationTime),
		Owner:                      b.owner,
		PauseTime:                  truncMillis(b.pauseTime),
		SegmentCountPerNode:        *b.segmentCountPerNode,
		Adaptive:                   b.adaptive,
		PercentUnrepairedThreshold: b.percentUnrepairedThreshold,
		LastRun:                    b.lastRun,
	}, nil
}

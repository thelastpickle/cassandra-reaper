package view

// Java member                                   | Go member                         | Notes
// RepairRunStatus fields                        | RepairRunStatus fields            | Java's nullable references: *string, *core.RunState, *core.RepairParallelism; nil slices and zero UUIDs and times are null.
// RepairRunStatus(25 arguments)                 | newRepairRunStatus(s, now)        | s carries the arguments; DateTime.now() is now (truncated to ms). Rounds the intensity, computes duration and ETA.
// RepairRunStatus(RepairRun, RepairUnit, int)   | NewRepairRunStatus                | Sets from core objects are never null: an empty Go slice is written [].
// @JsonProperty fields and getters              | MarshalJSON                       | Jackson's order: plain-named fields, renamed fields, then the getter-only ISO dates. Java's order among the last six follows Class.getDeclaredMethods() and changes between JVM runs; Go writes one order Java produces (source order).
// getCreationTimeIso8601 ... getCurrentTimeIso8601 | MarshalJSON                    | dateTimeNoMillis in UTC, or null.
// getEstimatedTimeOfArrivalIso8601              | MarshalJSON                       | Same.
// setters, no-argument constructor              | (none)                            | Only used by Java's client and tests; Go never reads these views back.
// duration (DurationFormatUtils)                | formatDurationWords               | A negative duration (start after now or after end) throws in Java (a 500); Go writes "0 seconds".
// estimatedTimeOfArrival                        | EstimatedTimeOfArrival            | Java calls DateTime.now() a second time; Go uses the same now. Set for DONE runs too (now + 0), as in Java.

import (
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairRunStatus is the repair run view (GET /repair_run/...).
type RepairRunStatus struct {
	Cause, Owner                          *string
	ID                                    core.UUID
	ClusterName                           *string
	ColumnFamilies                        []string
	KeyspaceName                          *string
	State                                 *core.RunState
	CreationTime, StartTime, EndTime      time.Time
	PauseTime, CurrentTime                time.Time
	Intensity                             float64
	IncrementalRepair                     bool
	SubrangeIncrementalRepair             bool
	TotalSegments                         int
	RepairParallelism                     *core.RepairParallelism
	SegmentsRepaired                      int
	LastEvent                             *string
	Duration                              *string
	EstimatedTimeOfArrival                time.Time
	Nodes, Datacenters, BlacklistedTables []string
	RepairThreadCount                     int
	RepairUnitID                          core.UUID
	SegmentTimeout                        int
	AdaptiveSchedule                      bool
}

// NewRepairRunStatus builds the view of run, whose unit is unit, with segmentsRepaired segments
// DONE, at time now. Callers that count the run's segments instead of using its segment count
// (MemoryRepairRunDao.getClusterRunStatuses) set run.SegmentCount first.
//
// Java: RepairRunStatus.RepairRunStatus(RepairRun, RepairUnit, int)
func NewRepairRunStatus(run core.RepairRun, unit core.RepairUnit, segmentsRepaired int, now time.Time) RepairRunStatus {
	return newRepairRunStatus(RepairRunStatus{
		ID:                        run.ID,
		ClusterName:               &run.ClusterName,
		KeyspaceName:              &unit.KeyspaceName,
		ColumnFamilies:            nonNil(run.Tables),
		SegmentsRepaired:          segmentsRepaired,
		TotalSegments:             run.SegmentCount,
		State:                     &run.RunState,
		StartTime:                 run.StartTime,
		EndTime:                   run.EndTime,
		Cause:                     &run.Cause,
		Owner:                     &run.Owner,
		LastEvent:                 &run.LastEvent,
		CreationTime:              run.CreationTime,
		PauseTime:                 run.PauseTime,
		Intensity:                 run.Intensity,
		IncrementalRepair:         unit.IncrementalRepair,
		SubrangeIncrementalRepair: unit.SubrangeIncrementalRepair,
		RepairParallelism:         &run.RepairParallelism,
		Nodes:                     nonNil(unit.Nodes),
		Datacenters:               nonNil(unit.Datacenters),
		BlacklistedTables:         nonNil(unit.BlacklistedTables),
		RepairThreadCount:         unit.RepairThreadCount,
		RepairUnitID:              run.RepairUnitID,
		SegmentTimeout:            unit.Timeout,
		AdaptiveSchedule:          run.AdaptiveSchedule,
	}, now)
}

// newRepairRunStatus is Java's 25-argument constructor: s holds the arguments, and the
// constructor's own work (current time, rounded intensity, duration, ETA) is done here.
//
// Java: RepairRunStatus.RepairRunStatus(UUID, String, ... boolean)
func newRepairRunStatus(s RepairRunStatus, now time.Time) RepairRunStatus {
	now = now.Truncate(time.Millisecond)
	s.CurrentTime = now
	s.Intensity = roundDoubleNicely(s.Intensity)

	s.Duration = nil
	if !s.StartTime.IsZero() {
		if s.State != nil && (*s.State == core.RunStateRunning || *s.State == core.RunStatePaused) {
			d := formatDurationWords(now.UnixMilli() - s.StartTime.UnixMilli())
			s.Duration = &d
		} else if !s.EndTime.IsZero() {
			d := formatDurationWords(s.EndTime.UnixMilli() - s.StartTime.UnixMilli())
			s.Duration = &d
		}
	}

	s.EstimatedTimeOfArrival = time.Time{}
	if !s.StartTime.IsZero() {
		noEta := s.State != nil && (*s.State == core.RunStateError || *s.State == core.RunStateDeleted || *s.State == core.RunStateAborted)
		if !noEta && s.SegmentsRepaired != 0 {
			nowMs := now.UnixMilli()
			currentDuration := nowMs - s.StartTime.UnixMilli()
			millisecondsPerSegment := currentDuration / int64(s.SegmentsRepaired)
			segmentsLeft := int64(int32(s.TotalSegments - s.SegmentsRepaired)) //nolint:gosec // G115: Java subtracts the two as int, which wraps the same way
			s.EstimatedTimeOfArrival = time.UnixMilli(nowMs + millisecondsPerSegment*segmentsLeft).UTC()
		}
	}
	return s
}

// MarshalJSON writes the properties in the order Jackson does.
func (s RepairRunStatus) MarshalJSON() ([]byte, error) {
	o := newObject()
	o.nullableStr("cause", s.Cause)
	o.nullableStr("owner", s.Owner)
	o.raw("id", appendUUID(nil, s.ID))
	o.raw("state", appendEnum(nil, s.State))
	o.double("intensity", s.Intensity)
	o.nullableStr("duration", s.Duration)
	o.nullableStr("cluster_name", s.ClusterName)
	o.strings("column_families", s.ColumnFamilies)
	o.nullableStr("keyspace_name", s.KeyspaceName)
	o.bool("incremental_repair", s.IncrementalRepair)
	o.bool("subrange_incremental_repair", s.SubrangeIncrementalRepair)
	o.int("total_segments", int64(s.TotalSegments))
	o.raw("repair_parallelism", appendEnum(nil, s.RepairParallelism))
	o.int("segments_repaired", int64(s.SegmentsRepaired))
	o.nullableStr("last_event", s.LastEvent)
	o.strings("nodes", s.Nodes)
	o.strings("datacenters", s.Datacenters)
	o.strings("blacklisted_tables", s.BlacklistedTables)
	o.int("repair_thread_count", int64(s.RepairThreadCount))
	o.raw("repair_unit_id", appendUUID(nil, s.RepairUnitID))
	o.int("segment_timeout", int64(s.SegmentTimeout))
	o.bool("adaptive_schedule", s.AdaptiveSchedule)
	o.time("creation_time", newIsoTime(s.CreationTime))
	o.time("start_time", newIsoTime(s.StartTime))
	o.time("end_time", newIsoTime(s.EndTime))
	o.time("pause_time", newIsoTime(s.PauseTime))
	o.time("current_time", newIsoTime(s.CurrentTime))
	o.time("estimated_time_of_arrival", newIsoTime(s.EstimatedTimeOfArrival))
	return o.bytes(), nil
}

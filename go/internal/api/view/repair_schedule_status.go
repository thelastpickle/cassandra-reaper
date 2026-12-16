package view

// Java member                                        | Go member                    | Notes
// RepairScheduleStatus fields                        | RepairScheduleStatus fields  | Nullable references as in repair_run_status.go. No run_history: Java has no such property.
// RepairScheduleStatus(23 arguments)                 | (struct literal)             | The constructor only copies and rounds the intensity; NewRepairScheduleStatus does both.
// RepairScheduleStatus(RepairSchedule, RepairUnit)   | NewRepairScheduleStatus      | percentUnrepairedThreshold null -> -1 is already core's unset value.
// no-argument constructor and setters                | (struct literal)             | setIntensity does not round, nor does a literal.
// @JsonProperty fields and getters                   | MarshalJSON                  | Jackson's order; the getter-only creation_time, pause_time and next_activation come last, in an order Java's reflection changes between JVM runs; Go writes one order Java produces.

import (
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairScheduleStatus is the repair schedule view (GET /repair_schedule/...).
type RepairScheduleStatus struct {
	ID                                    core.UUID
	Owner                                 *string
	ClusterName, KeyspaceName             *string
	ColumnFamilies                        []string
	State                                 *core.ScheduleState
	CreationTime, NextActivation          time.Time
	PauseTime                             time.Time
	Intensity                             float64
	IncrementalRepair                     bool
	SubrangeIncrementalRepair             bool
	RepairParallelism                     *core.RepairParallelism
	DaysBetween                           int
	Nodes, Datacenters, BlacklistedTables []string
	SegmentCountPerNode                   int
	RepairThreadCount                     int
	RepairUnitID                          core.UUID
	SegmentTimeout                        int
	Adaptive                              bool
	PercentUnrepairedThreshold            int
}

// NewRepairScheduleStatus builds the view of schedule, whose unit is unit.
//
// Java: RepairScheduleStatus.RepairScheduleStatus(RepairSchedule, RepairUnit)
func NewRepairScheduleStatus(schedule core.RepairSchedule, unit core.RepairUnit) RepairScheduleStatus {
	return RepairScheduleStatus{
		ID:                         schedule.ID,
		Owner:                      &schedule.Owner,
		ClusterName:                &unit.ClusterName,
		KeyspaceName:               &unit.KeyspaceName,
		ColumnFamilies:             nonNil(unit.ColumnFamilies),
		State:                      &schedule.State,
		CreationTime:               schedule.CreationTime,
		NextActivation:             schedule.NextActivation,
		PauseTime:                  schedule.PauseTime,
		Intensity:                  roundDoubleNicely(schedule.Intensity),
		IncrementalRepair:          unit.IncrementalRepair,
		SubrangeIncrementalRepair:  unit.SubrangeIncrementalRepair,
		RepairParallelism:          &schedule.RepairParallelism,
		DaysBetween:                schedule.DaysBetween,
		Nodes:                      nonNil(unit.Nodes),
		Datacenters:                nonNil(unit.Datacenters),
		BlacklistedTables:          nonNil(unit.BlacklistedTables),
		SegmentCountPerNode:        schedule.SegmentCountPerNode,
		RepairThreadCount:          unit.RepairThreadCount,
		RepairUnitID:               unit.ID,
		SegmentTimeout:             unit.Timeout,
		Adaptive:                   schedule.Adaptive,
		PercentUnrepairedThreshold: schedule.PercentUnrepairedThreshold,
	}
}

// MarshalJSON writes the properties in the order Jackson does.
func (s RepairScheduleStatus) MarshalJSON() ([]byte, error) {
	o := newObject()
	o.raw("id", appendUUID(nil, s.ID))
	o.nullableStr("owner", s.Owner)
	o.raw("state", appendEnum(nil, s.State))
	o.double("intensity", s.Intensity)
	o.nullableStr("cluster_name", s.ClusterName)
	o.nullableStr("keyspace_name", s.KeyspaceName)
	o.strings("column_families", s.ColumnFamilies)
	o.bool("incremental_repair", s.IncrementalRepair)
	o.bool("subrange_incremental_repair", s.SubrangeIncrementalRepair)
	o.raw("repair_parallelism", appendEnum(nil, s.RepairParallelism))
	o.int("scheduled_days_between", int64(s.DaysBetween))
	o.strings("nodes", s.Nodes)
	o.strings("datacenters", s.Datacenters)
	o.strings("blacklisted_tables", s.BlacklistedTables)
	o.int("segment_count_per_node", int64(s.SegmentCountPerNode))
	o.int("repair_thread_count", int64(s.RepairThreadCount))
	o.raw("repair_unit_id", appendUUID(nil, s.RepairUnitID))
	o.int("segment_timeout", int64(s.SegmentTimeout))
	o.bool("adaptive", s.Adaptive)
	o.int("percent_unrepaired_threshold", int64(s.PercentUnrepairedThreshold))
	o.time("creation_time", newIsoTime(s.CreationTime))
	o.time("pause_time", newIsoTime(s.PauseTime))
	o.time("next_activation", newIsoTime(s.NextActivation))
	return o.bytes(), nil
}

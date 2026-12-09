package core

import (
	"fmt"
	"strings"
)

// Java field / member                         | Go field / member                    | Notes
// RepairRun.RunState                          | RunState (int, iota)                 | Declared in Java ordinal order; the order is used for UI sorting. String() is the Java name.
// RepairRun.RunState.isActive()               | RunState.IsActive()                  | RUNNING or PAUSED.
// RepairRun.RunState.isTerminated()           | RunState.IsTerminated()              | DONE, ERROR, ABORTED or DELETED.
// RepairRun.RunState.valueOf(String)          | ParseRunState                        | Exact, case-sensitive; error instead of IllegalArgumentException.
// RepairSegment.State                         | SegmentState (int, iota)             | Ordinal is stored in the db: never reorder or insert.
// RepairSegment.State.valueOf(String)         | ParseSegmentState                    | Exact, case-sensitive.
// RepairSchedule.State                        | ScheduleState (int, iota)            | ACTIVE, PAUSED, DELETED.
// RepairSchedule.State.valueOf(String)        | ParseScheduleState                   | Exact, case-sensitive.
// Cluster.State                               | ClusterState (int, iota)             | UNKNOWN, ACTIVE, UNREACHABLE.
// Cluster.State.valueOf(String)               | ParseClusterState                    | Exact, case-sensitive.
// RepairType                                  | RepairType (int, iota)               | SUBRANGE_FULL, INCREMENTAL, SUBRANGE_INCREMENTAL.
// RepairType.getRepairType()                  | RepairType.LowerName()               | name().toLowerCase().
// RepairType.fromName(String)                 | ParseRepairType                      | Upper-cases the input first, then valueOf.
// RepairType.isIncremental()                  | RepairType.IsIncremental()           | INCREMENTAL or SUBRANGE_INCREMENTAL.
// RepairType.isFull()                         | RepairType.IsFull()                  | SUBRANGE_FULL only.
// RepairType.isSubrange()                     | RepairType.IsSubrange()              | SUBRANGE_FULL or SUBRANGE_INCREMENTAL.
// org.apache.cassandra.repair.RepairParallelism | RepairParallelism (int, iota)      | Recreated here (Cassandra class): SEQUENTIAL, PARALLEL, DATACENTER_AWARE.
// RepairParallelism.name()                    | RepairParallelism.String()           | Java name(): used by SQLite, valueOf and Jackson JSON.
// RepairParallelism.getName() / toString()    | RepairParallelism.Name()             | Management API wire value: "sequential", "parallel", "dc_parallel".
// RepairParallelism.fromName(String)          | RepairParallelismFromName            | Matches the wire name; unknown gives SEQUENTIAL.
// RepairParallelism.valueOf(String)           | ParseRepairParallelism               | Exact, case-sensitive.
// Enum.ordinal() / name()                     | int(v) / String()                    | String() gives "Name(n)" when out of range.

func enumString(typeName string, names []string, v int) string {
	if v >= 0 && v < len(names) {
		return names[v]
	}
	return fmt.Sprintf("%s(%d)", typeName, v)
}

func enumParse(typeName string, names []string, s string) (int, error) {
	for i, n := range names {
		if n == s {
			return i, nil
		}
	}
	return 0, fmt.Errorf("no enum constant %s.%s", typeName, s)
}

// ClusterState is Cluster.State.
type ClusterState int

// ClusterState values, in Java ordinal order.
const (
	ClusterStateUnknown ClusterState = iota
	ClusterStateActive
	ClusterStateUnreachable
)

var clusterStateNames = []string{"UNKNOWN", "ACTIVE", "UNREACHABLE"}

// String returns the Java name.
func (s ClusterState) String() string { return enumString("ClusterState", clusterStateNames, int(s)) }

// ParseClusterState is Java valueOf.
func ParseClusterState(s string) (ClusterState, error) {
	i, err := enumParse("ClusterState", clusterStateNames, s)
	return ClusterState(i), err
}

// RunState is RepairRun.RunState.
type RunState int

// RunState values, in Java ordinal order.
const (
	RunStateRunning RunState = iota
	RunStatePaused
	RunStateNotStarted
	RunStateError
	RunStateDone
	RunStateAborted
	RunStateDeleted
)

var runStateNames = []string{"RUNNING", "PAUSED", "NOT_STARTED", "ERROR", "DONE", "ABORTED", "DELETED"}

// String returns the Java name.
func (s RunState) String() string { return enumString("RunState", runStateNames, int(s)) }

// IsActive reports RUNNING or PAUSED.
func (s RunState) IsActive() bool { return s == RunStateRunning || s == RunStatePaused }

// IsTerminated reports DONE, ERROR, ABORTED or DELETED.
func (s RunState) IsTerminated() bool {
	return s == RunStateDone || s == RunStateError || s == RunStateAborted || s == RunStateDeleted
}

// ParseRunState is Java valueOf.
func ParseRunState(s string) (RunState, error) {
	i, err := enumParse("RunState", runStateNames, s)
	return RunState(i), err
}

// SegmentState is RepairSegment.State.
type SegmentState int

// SegmentState values, in Java ordinal order.
const (
	SegmentStateNotStarted SegmentState = iota
	SegmentStateRunning
	SegmentStateDone
	SegmentStateStarted
)

var segmentStateNames = []string{"NOT_STARTED", "RUNNING", "DONE", "STARTED"}

// String returns the Java name.
func (s SegmentState) String() string { return enumString("SegmentState", segmentStateNames, int(s)) }

// ParseSegmentState is Java valueOf.
func ParseSegmentState(s string) (SegmentState, error) {
	i, err := enumParse("SegmentState", segmentStateNames, s)
	return SegmentState(i), err
}

// ScheduleState is RepairSchedule.State.
type ScheduleState int

// ScheduleState values, in Java ordinal order.
const (
	ScheduleStateActive ScheduleState = iota
	ScheduleStatePaused
	ScheduleStateDeleted
)

var scheduleStateNames = []string{"ACTIVE", "PAUSED", "DELETED"}

// String returns the Java name.
func (s ScheduleState) String() string {
	return enumString("ScheduleState", scheduleStateNames, int(s))
}

// ParseScheduleState is Java valueOf.
func ParseScheduleState(s string) (ScheduleState, error) {
	i, err := enumParse("ScheduleState", scheduleStateNames, s)
	return ScheduleState(i), err
}

// RepairType is the Java RepairType enum.
type RepairType int

// RepairType values, in Java ordinal order.
const (
	RepairTypeSubrangeFull RepairType = iota
	RepairTypeIncremental
	RepairTypeSubrangeIncremental
)

var repairTypeNames = []string{"SUBRANGE_FULL", "INCREMENTAL", "SUBRANGE_INCREMENTAL"}

// String returns the Java name.
func (r RepairType) String() string { return enumString("RepairType", repairTypeNames, int(r)) }

// LowerName is Java getRepairType(): the lower-cased name.
func (r RepairType) LowerName() string { return strings.ToLower(r.String()) }

// IsIncremental reports INCREMENTAL or SUBRANGE_INCREMENTAL.
func (r RepairType) IsIncremental() bool {
	return r == RepairTypeIncremental || r == RepairTypeSubrangeIncremental
}

// IsFull reports SUBRANGE_FULL.
func (r RepairType) IsFull() bool { return r == RepairTypeSubrangeFull }

// IsSubrange reports SUBRANGE_FULL or SUBRANGE_INCREMENTAL.
func (r RepairType) IsSubrange() bool {
	return r == RepairTypeSubrangeFull || r == RepairTypeSubrangeIncremental
}

// ParseRepairType is Java fromName: it upper-cases s, then does valueOf.
func ParseRepairType(s string) (RepairType, error) {
	i, err := enumParse("RepairType", repairTypeNames, strings.ToUpper(s))
	return RepairType(i), err
}

// RepairParallelism recreates org.apache.cassandra.repair.RepairParallelism.
type RepairParallelism int

// RepairParallelism values, in Java ordinal order.
const (
	RepairParallelismSequential RepairParallelism = iota
	RepairParallelismParallel
	RepairParallelismDatacenterAware
)

var repairParallelismNames = []string{"SEQUENTIAL", "PARALLEL", "DATACENTER_AWARE"}

// String returns the Java name.
func (p RepairParallelism) String() string {
	return enumString("RepairParallelism", repairParallelismNames, int(p))
}

var repairParallelismWireNames = []string{"sequential", "parallel", "dc_parallel"}

// Name returns Cassandra's getName()/toString() wire value.
func (p RepairParallelism) Name() string {
	return enumString("RepairParallelism", repairParallelismWireNames, int(p))
}

// RepairParallelismFromName is Cassandra's fromName: unknown names give Sequential.
func RepairParallelismFromName(s string) RepairParallelism {
	for i, n := range repairParallelismWireNames {
		if n == s {
			return RepairParallelism(i)
		}
	}
	return RepairParallelismSequential
}

// ParseRepairParallelism is Java valueOf.
func ParseRepairParallelism(s string) (RepairParallelism, error) {
	i, err := enumParse("RepairParallelism", repairParallelismNames, s)
	return RepairParallelism(i), err
}

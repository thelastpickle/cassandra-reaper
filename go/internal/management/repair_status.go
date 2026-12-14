package management

import (
	"fmt"
	"slices"
)

// ProgressEventType is Cassandra's org.apache.cassandra.utils.progress.ProgressEventType.
type ProgressEventType int

// ProgressEventType values, in Java ordinal order.
const (
	ProgressEventStart ProgressEventType = iota
	ProgressEventProgress
	ProgressEventError
	ProgressEventAbort
	ProgressEventSuccess
	ProgressEventComplete
	ProgressEventNotification
)

var progressEventTypeNames = []string{"START", "PROGRESS", "ERROR", "ABORT", "SUCCESS", "COMPLETE", "NOTIFICATION"}

// String returns the Java name().
func (t ProgressEventType) String() string {
	if t < 0 || int(t) >= len(progressEventTypeNames) {
		return fmt.Sprintf("ProgressEventType(%d)", int(t))
	}
	return progressEventTypeNames[t]
}

// ParseProgressEventType is Java valueOf: an exact, case-sensitive match of the name.
func ParseProgressEventType(s string) (ProgressEventType, error) {
	i := slices.Index(progressEventTypeNames, s)
	if i < 0 {
		return 0, fmt.Errorf("No enum constant org.apache.cassandra.utils.progress.ProgressEventType.%s", s) //lint:ignore ST1005 Java's exception message
	}
	return ProgressEventType(i), nil
}

// RepairStatusHandler receives the state changes of a running repair.
//
// Java: RepairStatusHandler
type RepairStatusHandler interface {
	// Handle handles an event representing a change in the state of a running repair.
	// repairNumber is the number TriggerRepair returned; progress is the new status of the repair
	// (nil is Java's Optional.empty()); message is additional information about the repair.
	Handle(repairNumber int, progress *ProgressEventType, message string, proxy CassandraManagementProxy)
}

// RepairStatusHandlerFunc adapts a function to RepairStatusHandler, as Java's lambdas do.
type RepairStatusHandlerFunc func(repairNumber int, progress *ProgressEventType, message string, proxy CassandraManagementProxy)

// Handle calls f.
func (f RepairStatusHandlerFunc) Handle(repairNumber int, progress *ProgressEventType, message string, proxy CassandraManagementProxy) {
	f(repairNumber, progress, message, proxy)
}

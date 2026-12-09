// Package core holds the domain types (Cluster, RepairUnit, RepairRun,
// RepairSegment, RepairSchedule, ...). It mirrors io.cassandrareaper.core.
//
// Empty collections are nil: built values hold nil, never an empty slice or
// map, so equality and zero-value checks are uniform. View models (RGO-37)
// must emit [] / {} where Java does.
package core

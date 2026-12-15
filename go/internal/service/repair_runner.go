package service

import (
	"context"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairRunner drives one repair run. The next commit ports it (RGO-25); this placeholder is
// what RepairManager needs to compile.
//
// Java: RepairRunner
type RepairRunner struct {
	repairRunID core.UUID
	clusterName string
}

// GetRepairRunID returns the run's id.
//
// Java: RepairRunner.getRepairRunId
func (r *RepairRunner) GetRepairRunID() core.UUID { return r.repairRunID }

// Run is ported in the next commit.
//
// Java: RepairRunner.run
func (r *RepairRunner) Run(context.Context) {
	panic("RepairRunner.Run: not ported yet")
}

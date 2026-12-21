package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var errInjected = errors.New("injected")

// failingSegments is the Java spy + doThrow idiom: it overrides AddRepairSegments and
// GetNextFreeSegments; every other method reaches the embedded real DAO.
type failingSegments struct {
	RepairSegmentDAO
}

func (failingSegments) AddRepairSegments(context.Context, []core.RepairSegmentBuilder, core.UUID) error {
	return errInjected
}

func (failingSegments) GetNextFreeSegments(context.Context, core.UUID) ([]core.RepairSegment, error) {
	return nil, errInjected
}

// Review Focus 4.
func TestWithFaults_segmentDaoInterceptsOneMethodOthersReachSQLite(t *testing.T) {
	ctx := context.Background()
	s := newStorageT(t, "", nil)
	if got := WithFaults(s, Faults{
		RepairSegmentDao: func(real RepairSegmentDAO) RepairSegmentDAO { return failingSegments{real} },
	}); got != s {
		t.Fatal("WithFaults did not return its argument")
	}
	// The run DAO writes segments through the real segment DAO, not the wrapper.
	sd := seedStorage(t, s, []string{"127.0.0.1"}, []string{"127.0.0.2"})

	segs := s.RepairSegmentDao()
	if _, err := segs.GetNextFreeSegments(ctx, sd.run.ID); err != errInjected { //nolint:errorlint // the injected error must come back itself
		t.Fatalf("GetNextFreeSegments err = %v, want the injected error", err)
	}
	if err := segs.AddRepairSegments(ctx, nil, sd.run.ID); err != errInjected { //nolint:errorlint // the injected error must come back itself
		t.Fatalf("AddRepairSegments err = %v, want the injected error", err)
	}
	n, err := segs.GetSegmentAmountForRepairRun(ctx, sd.run.ID)
	if err != nil || n != 2 {
		t.Fatalf("GetSegmentAmountForRepairRun = %d, %v; want 2 from SQLite", n, err)
	}
	// Run DAO internals keep using the real segment DAO.
	if _, ok, err := s.RepairRunDao().DeleteRepairRun(ctx, sd.run.ID); err != nil || !ok {
		t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
	}
	if n, _ := segs.GetSegmentAmountForRepairRun(ctx, sd.run.ID); n != 0 {
		t.Fatalf("segments left after DeleteRepairRun = %d", n)
	}
}

type countingClusters struct {
	ClusterDAO
	gets *int
}

func (c countingClusters) GetCluster(ctx context.Context, name string) (core.Cluster, error) {
	*c.gets++
	return c.ClusterDAO.GetCluster(ctx, name)
}

type failingUnits struct{ RepairUnitDAO }

func (failingUnits) GetRepairUnit(context.Context, core.UUID) (core.RepairUnit, error) {
	return core.RepairUnit{}, errInjected
}

type failingRuns struct{ RepairRunDAO }

func (failingRuns) GetRepairRun(context.Context, core.UUID) (core.RepairRun, bool, error) {
	return core.RepairRun{}, false, errInjected
}

type failingSchedules struct{ RepairScheduleDAO }

func (failingSchedules) GetAllRepairSchedules(context.Context) ([]core.RepairSchedule, error) {
	return nil, errInjected
}

func TestWithFaults_everyDao(t *testing.T) {
	ctx := context.Background()
	s := newStorageT(t, "", nil)
	sd := seedStorage(t, s, []string{"127.0.0.1"})
	gets := 0
	WithFaults(s, Faults{
		ClusterDao:        func(real ClusterDAO) ClusterDAO { return countingClusters{real, &gets} },
		RepairUnitDao:     func(real RepairUnitDAO) RepairUnitDAO { return failingUnits{real} },
		RepairRunDao:      func(real RepairRunDAO) RepairRunDAO { return failingRuns{real} },
		RepairScheduleDao: func(real RepairScheduleDAO) RepairScheduleDAO { return failingSchedules{real} },
	})
	if c, err := s.ClusterDao().GetCluster(ctx, "test_cluster"); err != nil || c.Name != "test_cluster" || gets != 1 {
		t.Fatalf("GetCluster = %v, %v (gets %d)", c, err, gets)
	}
	if _, err := s.RepairUnitDao().GetRepairUnit(ctx, sd.unit.ID); err != errInjected { //nolint:errorlint // the injected error must come back itself
		t.Fatalf("GetRepairUnit err = %v", err)
	}
	if _, _, err := s.RepairRunDao().GetRepairRun(ctx, sd.run.ID); err != errInjected { //nolint:errorlint // the injected error must come back itself
		t.Fatalf("GetRepairRun err = %v", err)
	}
	if _, err := s.RepairScheduleDao().GetAllRepairSchedules(ctx); err != errInjected { //nolint:errorlint // the injected error must come back itself
		t.Fatalf("GetAllRepairSchedules err = %v", err)
	}
	// Unwrapped DAO: segments still plain.
	if n, err := s.RepairSegmentDao().GetSegmentAmountForRepairRun(ctx, sd.run.ID); err != nil || n != 1 {
		t.Fatalf("GetSegmentAmountForRepairRun = %d, %v", n, err)
	}
	// A later WithFaults replaces the earlier hooks; empty Faults restores the real DAOs.
	WithFaults(s, Faults{})
	if _, err := s.RepairUnitDao().GetRepairUnit(ctx, sd.unit.ID); err != nil {
		t.Fatalf("after reset, GetRepairUnit err = %v", err)
	}
}

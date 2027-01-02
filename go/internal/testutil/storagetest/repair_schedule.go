package storagetest

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func schedule(unitID core.UUID) core.RepairScheduleBuilder {
	return core.NewRepairScheduleBuilder(unitID).WithDaysBetween(7).WithNextActivation(runCreated.AddDate(0, 0, 1)).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).WithIntensity(0.75).WithCreationTime(runCreated).
		WithOwner("an owner").WithSegmentCountPerNode(16)
}

func addSchedule(ctx context.Context, t *testing.T, b Backend, s core.RepairScheduleBuilder) core.RepairSchedule {
	t.Helper()
	added, err := b.Schedules.AddRepairSchedule(ctx, s)
	if err != nil {
		t.Fatalf("AddRepairSchedule: %v", err)
	}
	want, err := s.Build(added.ID)
	if err != nil {
		t.Fatal(err)
	}
	if added.ID.IsZero() || !reflect.DeepEqual(added, want) {
		t.Fatalf("added %+v, want %+v", added, want)
	}
	return added
}

func wantSchedule(ctx context.Context, t *testing.T, b Backend, want core.RepairSchedule) {
	t.Helper()
	if b.Behaviour.DropsRunHistory {
		want.RunHistory = nil
	}
	if got, ok, err := b.Schedules.GetRepairSchedule(ctx, want.ID); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("GetRepairSchedule = %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

func wantNoSchedule(ctx context.Context, t *testing.T, b Backend, id core.UUID) {
	t.Helper()
	if got, ok, err := b.Schedules.GetRepairSchedule(ctx, id); err != nil || ok {
		t.Errorf("GetRepairSchedule = %+v, %v, %v; want none", got, ok, err)
	}
}

// wantSchedules checks a list of schedules, in any order.
func wantSchedules(t *testing.T, name string, got []core.RepairSchedule, err error, want ...core.RepairSchedule) {
	t.Helper()
	wantSame(t, name, func(s core.RepairSchedule) core.UUID { return s.ID }, got, err, want)
}

// TestRepairScheduleDAO is the suite of storage.RepairScheduleDAO.
func TestRepairScheduleDAO(t *testing.T, b Backend) {
	for name, test := range map[string]func(context.Context, *testing.T, Backend){
		"add, get, update": scheduleReadWrite,
		"missing":          scheduleMissing,
		"lists":            scheduleLists,
		"delete":           scheduleDelete,
	} {
		t.Run(name, func(t *testing.T) { test(context.Background(), t, b) })
	}
}

func scheduleReadWrite(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_srw")).ID
	plain := addSchedule(ctx, t, b, schedule(unitID))
	wantSchedule(ctx, t, b, plain)
	full := addSchedule(ctx, t, b, schedule(unitID).WithState(core.ScheduleStatePaused).WithPauseTime(runCreated.Add(time.Hour)).
		WithRepairParallelism(core.RepairParallelismParallel).WithAdaptive(true).WithPercentUnrepairedThreshold(15).
		WithLastRun(core.NewTimeUUID()).WithRunHistory([]core.UUID{core.NewTimeUUID()}))
	wantSchedule(ctx, t, b, full)

	// Each takes the other's settings, so that every field is set and unset.
	plain.ID, full.ID = full.ID, plain.ID
	plain.PercentUnrepairedThreshold = 0
	for _, s := range []core.RepairSchedule{plain, full} {
		if ok, err := b.Schedules.UpdateRepairSchedule(ctx, s); err != nil || !ok {
			t.Fatalf("UpdateRepairSchedule = %v, %v", ok, err)
		}
		wantSchedule(ctx, t, b, s)
	}
	if _, err := b.Schedules.AddRepairSchedule(ctx, core.NewRepairScheduleBuilder(unitID)); err == nil {
		t.Error("added a schedule without its settings")
	}
}

func scheduleMissing(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	missing, err := schedule(addUnit(ctx, t, b, unit("suite_smissing")).ID).Build(core.NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	wantNoSchedule(ctx, t, b, missing.ID)
	if got, ok, err := b.Schedules.DeleteRepairSchedule(ctx, missing.ID); ok || err != nil || !got.ID.IsZero() {
		t.Errorf("DeleteRepairSchedule = %+v, %v, %v; want none", got, ok, err)
	}
	writes := b.Behaviour.WritesMissingSchedules
	if ok, err := b.Schedules.UpdateRepairSchedule(ctx, missing); err != nil || ok != writes {
		t.Errorf("UpdateRepairSchedule = %v, %v; want %v", ok, err, writes)
	}
	if writes {
		wantSchedule(ctx, t, b, missing)
	} else {
		wantNoSchedule(ctx, t, b, missing.ID)
	}
}

func scheduleLists(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	add := func(cluster, keyspace string, incremental bool) (core.RepairSchedule, core.RepairUnit) {
		u := addUnit(ctx, t, b, unit(cluster).WithKeyspaceName(keyspace).WithIncrementalRepair(incremental))
		return addSchedule(ctx, t, b, schedule(u.ID)), u
	}
	a1, _ := add("suite_sa", "suite_ks1", false)
	a2, _ := add("suite_sa", "suite_ks2", true)
	b1, unitB1 := add("suite_sb", "suite_ks1", true)

	d := b.Schedules
	got, err := d.GetRepairSchedulesForCluster(ctx, "suite_sa")
	wantSchedules(t, "ForCluster", got, err, a1, a2)
	got, err = d.GetRepairSchedulesForCluster(ctx, "SUITE_SA")
	wantSchedules(t, "ForCluster in upper case", got, err)
	got, err = d.GetRepairSchedulesForClusterIncremental(ctx, "suite_sa", true)
	wantSchedules(t, "ForClusterIncremental(true)", got, err, a2)
	got, err = d.GetRepairSchedulesForClusterIncremental(ctx, "suite_sa", false)
	wantSchedules(t, "ForClusterIncremental(false)", got, err, a1)
	got, err = d.GetRepairSchedulesForKeyspace(ctx, "suite_ks1")
	wantSchedules(t, "ForKeyspace", got, err, a1, b1)
	got, err = d.GetRepairSchedulesForClusterAndKeyspace(ctx, "suite_sa", "suite_ks1")
	wantSchedules(t, "ForClusterAndKeyspace", got, err, a1)
	got, err = d.GetRepairSchedulesForClusterAndKeyspace(ctx, "suite_sb", "suite_ks2")
	wantSchedules(t, "ForClusterAndKeyspace without any", got, err)

	all, err := d.GetAllRepairSchedules(ctx)
	got = nil
	for _, s := range all {
		if s.ID == a1.ID || s.ID == a2.ID || s.ID == b1.ID {
			got = append(got, s)
		}
	}
	wantSchedules(t, "GetAllRepairSchedules", got, err, a1, a2, b1)

	statuses, err := d.GetClusterScheduleStatuses(ctx, "suite_sb")
	if err != nil || len(statuses) != 1 || !reflect.DeepEqual(statuses[0].Schedule, b1) || !reflect.DeepEqual(statuses[0].Unit, unitB1) {
		t.Errorf("GetClusterScheduleStatuses = %+v, %v; want %+v of %+v", statuses, err, b1, unitB1)
	}
	if statuses, err = d.GetClusterScheduleStatuses(ctx, "suite_none"); err != nil || len(statuses) != 0 {
		t.Errorf("statuses of no cluster = %+v, %v", statuses, err)
	}
}

func scheduleDelete(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_sdelete")).ID
	kept, gone := addSchedule(ctx, t, b, schedule(unitID)), addSchedule(ctx, t, b, schedule(unitID))
	got, ok, err := b.Schedules.DeleteRepairSchedule(ctx, gone.ID)
	want := gone
	if !b.Behaviour.ReturnsDeletedAsStored {
		want.State = core.ScheduleStateDeleted
	}
	if err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("DeleteRepairSchedule = %+v, %v, %v; want %+v", got, ok, err, want)
	}
	wantNoSchedule(ctx, t, b, gone.ID)
	left, err := b.Schedules.GetRepairSchedulesForCluster(ctx, "suite_sdelete")
	wantSchedules(t, "schedules left", left, err, kept)
}

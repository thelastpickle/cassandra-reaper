package storagetest

import (
	"context"
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var runCreated = time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC)

func run(clusterName string, unitID core.UUID) core.RepairRunBuilder {
	return core.NewRepairRunBuilder(clusterName, unitID).WithIntensity(0.75).WithSegmentCount(2).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).WithCause("a cause").WithOwner("an owner").
		WithLastEvent("an event").WithCreationTime(runCreated).WithTables([]string{"t2", "t1"}).WithAdaptiveSchedule(true)
}

// inState puts b in state, with the times that the state needs.
func inState(b core.RepairRunBuilder, state core.RunState) core.RepairRunBuilder {
	b = b.WithRunState(state)
	if state != core.RunStateNotStarted {
		b = b.WithStartTime(runCreated.Add(time.Hour))
	}
	if state == core.RunStatePaused {
		b = b.WithPauseTime(runCreated.Add(2 * time.Hour))
	}
	if state.IsTerminated() {
		b = b.WithEndTime(runCreated.Add(3 * time.Hour))
	}
	return b
}

func segment(t *testing.T, unitID core.UUID, start int64, state core.SegmentState) core.RepairSegmentBuilder {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRange(core.RingRange{Start: big.NewInt(start), End: big.NewInt(start + 10)}).
		WithReplicas(map[string]string{"h1": "dc1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	b := core.NewRepairSegmentBuilder(s, unitID).WithState(state)
	if state != core.SegmentStateNotStarted {
		b = b.WithStartTime(runCreated)
	}
	return b
}

func build(t *testing.T, b core.RepairRunBuilder, id core.UUID) core.RepairRun {
	t.Helper()
	r, err := b.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func addRun(ctx context.Context, t *testing.T, b Backend, r core.RepairRunBuilder, segments ...core.RepairSegmentBuilder) core.RepairRun {
	t.Helper()
	added, err := b.Runs.AddRepairRun(ctx, r, segments)
	if err != nil {
		t.Fatalf("AddRepairRun: %v", err)
	}
	if want := build(t, r, added.ID); added.ID.IsZero() || !reflect.DeepEqual(added, want) {
		t.Fatalf("added %+v, want %+v", added, want)
	}
	return added
}

// wantRun checks what GetRepairRun returns for want's id.
func wantRun(ctx context.Context, t *testing.T, b Backend, want core.RepairRun) {
	t.Helper()
	if got, ok, err := b.Runs.GetRepairRun(ctx, want.ID); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("GetRepairRun = %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

func wantNoRun(ctx context.Context, t *testing.T, b Backend, id core.UUID) {
	t.Helper()
	if got, ok, err := b.Runs.GetRepairRun(ctx, id); err != nil || ok {
		t.Errorf("GetRepairRun = %+v, %v, %v; want none", got, ok, err)
	}
}

// wantRuns checks a list of runs, in order.
func wantRuns(t *testing.T, name string, got []core.RepairRun, err error, want ...core.RepairRun) {
	t.Helper()
	if err != nil || len(got) != len(want) || len(want) > 0 && !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, %v; want %+v", name, got, err, want)
	}
}

// TestRepairRunDAO is the suite of storage.RepairRunDAO.
func TestRepairRunDAO(t *testing.T, b Backend) {
	for name, test := range map[string]func(context.Context, *testing.T, Backend){
		"add, get, update": runReadWrite,
		"keeping state":    runKeepingState,
		"last event":       runLastEvent,
		"missing":          runMissing,
		"lists":            runLists,
		"with state":       runWithState,
		"statuses":         runStatuses,
		"delete":           runDelete,
	} {
		t.Run(name, func(t *testing.T) { test(context.Background(), t, b) })
	}
}

func runReadWrite(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_rw")).ID
	for _, r := range []core.RepairRunBuilder{
		run("suite_rw", unitID),
		inState(run("suite_rw", unitID), core.RunStatePaused).WithRepairParallelism(core.RepairParallelismSequential),
		inState(run("suite_rw", unitID), core.RunStateDone).WithRepairParallelism(core.RepairParallelismParallel),
		run("suite_rw", unitID).WithTables(nil).WithAdaptiveSchedule(false).WithCause("").WithOwner("").WithIntensity(0).WithSegmentCount(0),
	} {
		added := addRun(ctx, t, b, r)
		wantRun(ctx, t, b, added)
		for _, state := range []core.RunState{core.RunStatePaused, core.RunStateRunning, core.RunStateAborted} {
			updated := build(t, inState(added.With().WithPauseTime(time.Time{}).WithEndTime(time.Time{}), state).WithLastEvent("updated").
				WithIntensity(0.5).WithTables([]string{"t3"}), added.ID)
			if ok, err := b.Runs.UpdateRepairRun(ctx, updated); err != nil || !ok {
				t.Fatalf("UpdateRepairRun = %v, %v", ok, err)
			}
			wantRun(ctx, t, b, updated)
		}
	}
	if _, err := b.Runs.AddRepairRun(ctx, core.NewRepairRunBuilder("suite_rw", unitID), nil); err == nil {
		t.Error("added a run without its settings")
	}
}

// runKeepingState changes the intensity of a run that was paused since it was read.
func runKeepingState(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	read := addRun(ctx, t, b, inState(run("suite_keep", addUnit(ctx, t, b, unit("suite_keep")).ID), core.RunStateRunning))
	paused := build(t, inState(read.With(), core.RunStatePaused), read.ID)
	if _, err := b.Runs.UpdateRepairRun(ctx, paused); err != nil {
		t.Fatal(err)
	}
	read.Intensity, read.Tables = 0.25, []string{"t9"}
	if ok, err := b.Runs.UpdateRepairRunKeepingState(ctx, read); err != nil || !ok {
		t.Fatalf("UpdateRepairRunKeepingState = %v, %v", ok, err)
	}
	want := read
	if b.Behaviour.KeepsState {
		want.RunState, want.PauseTime = paused.RunState, paused.PauseTime
	}
	wantRun(ctx, t, b, want)
}

// runLastEvent checks that only the last event changes, and not once the run has ended.
func runLastEvent(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_event")).ID
	for _, state := range []core.RunState{core.RunStateNotStarted, core.RunStateRunning, core.RunStatePaused,
		core.RunStateDone, core.RunStateError, core.RunStateAborted, core.RunStateDeleted} {
		want := addRun(ctx, t, b, inState(run("suite_event", unitID), state))
		ok, err := b.Runs.UpdateRepairRunLastEvent(ctx, want.ID, "late")
		if err != nil || ok == state.IsTerminated() {
			t.Errorf("%s: UpdateRepairRunLastEvent = %v, %v", state, ok, err)
		}
		if !state.IsTerminated() {
			want.LastEvent = "late"
		}
		wantRun(ctx, t, b, want)
	}
}

func runMissing(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	missing := build(t, run("suite_missing", core.NewTimeUUID()), core.NewTimeUUID())
	wantNoRun(ctx, t, b, missing.ID)
	if ok, err := b.Runs.UpdateRepairRunLastEvent(ctx, missing.ID, "x"); ok || err != nil {
		t.Errorf("UpdateRepairRunLastEvent = %v, %v; want false", ok, err)
	}
	if got, ok, err := b.Runs.DeleteRepairRun(ctx, missing.ID); ok || err != nil || !got.ID.IsZero() {
		t.Errorf("DeleteRepairRun = %+v, %v, %v; want none", got, ok, err)
	}
	wantNoRun(ctx, t, b, missing.ID)
	writes := b.Behaviour.WritesMissingRuns
	if ok, err := b.Runs.UpdateRepairRun(ctx, missing); err != nil || ok != writes {
		t.Errorf("UpdateRepairRun = %v, %v; want %v", ok, err, writes)
	}
	if writes {
		wantRun(ctx, t, b, missing)
	} else {
		wantNoRun(ctx, t, b, missing.ID)
	}
}

func runLists(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_lists")).ID
	var r []core.RepairRun // oldest first
	for i, state := range []core.RunState{core.RunStateRunning, core.RunStateDone, core.RunStatePaused,
		core.RunStateNotStarted, core.RunStateRunning, core.RunStateError} {
		r = append(r, addRun(ctx, t, b, inState(run("suite_lists", unitID).WithCreationTime(runCreated.Add(time.Duration(i)*time.Minute)), state)))
	}
	other := addRun(ctx, t, b, run("suite_lists2", addUnit(ctx, t, b, unit("suite_lists2")).ID))

	list := func(name string, f func(context.Context, string, int) ([]core.RepairRun, error), cluster string, limit int, want ...core.RepairRun) {
		t.Helper()
		got, err := f(ctx, cluster, limit)
		wantRuns(t, name, got, err, want...)
	}
	list("all runs", b.Runs.GetRepairRunsForCluster, "suite_lists", 0, r[5], r[4], r[3], r[2], r[1], r[0])
	list("limit 2", b.Runs.GetRepairRunsForCluster, "suite_lists", 2, r[5], r[4])
	list("other cluster", b.Runs.GetRepairRunsForCluster, "suite_lists2", 10, other)
	list("no cluster", b.Runs.GetRepairRunsForCluster, "suite_none", 10)
	prioritised := b.Runs.GetRepairRunsForClusterPrioritiseRunning
	list("prioritised", prioritised, "suite_lists", 0, r[4], r[0], r[2], r[3], r[5], r[1])
	list("prioritised, limit 1", prioritised, "suite_lists", 1, r[4])
	list("prioritised, limit 3", prioritised, "suite_lists", 3, r[4], r[0], r[2])
	list("prioritised, limit 5", prioritised, "suite_lists", 5, r[4], r[0], r[2], r[3], r[5])
	list("prioritised, no cluster", prioritised, "suite_none", 10)

	ids, err := b.Runs.GetRepairRunIDsForCluster(ctx, "suite_lists", 2)
	if want := []core.UUID{r[5].ID, r[4].ID}; err != nil || !reflect.DeepEqual(ids, want) {
		t.Errorf("GetRepairRunIDsForCluster = %v, %v; want %v", ids, err, want)
	}

	got, err := b.Runs.GetRepairRunsForUnit(ctx, unitID)
	wantSameRuns(t, "GetRepairRunsForUnit", got, err, r...)
	got, err = b.Runs.GetRepairRunsForUnit(ctx, core.NewTimeUUID())
	wantRuns(t, "GetRepairRunsForUnit of no unit", got, err)
}

// wantSameRuns checks a list of runs in any order.
func wantSameRuns(t *testing.T, name string, got []core.RepairRun, err error, want ...core.RepairRun) {
	t.Helper()
	byID := func(runs []core.RepairRun) map[core.UUID]core.RepairRun {
		m := map[core.UUID]core.RepairRun{}
		for _, r := range runs {
			m[r.ID] = r
		}
		return m
	}
	if err != nil || len(got) != len(want) || !reflect.DeepEqual(byID(got), byID(want)) {
		t.Errorf("%s = %+v, %v; want %+v", name, got, err, want)
	}
}

func runWithState(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	var paused []core.RepairRun
	for _, name := range []string{"suite_state1", "suite_state2"} {
		addCluster(ctx, t, b, cluster(t, name, "h"))
		unitID := addUnit(ctx, t, b, unit(name)).ID
		addRun(ctx, t, b, inState(run(name, unitID), core.RunStateRunning))
		paused = append(paused, addRun(ctx, t, b, inState(run(name, unitID), core.RunStatePaused)))
	}
	if b.ExpireCaches != nil {
		b.ExpireCaches()
	}
	all, err := b.Runs.GetRepairRunsWithState(ctx, core.RunStatePaused)
	var got []core.RepairRun
	for _, r := range all {
		if r.RunState != core.RunStatePaused {
			t.Errorf("a %s run is listed as PAUSED", r.RunState)
		}
		if r.ClusterName == "suite_state1" || r.ClusterName == "suite_state2" {
			got = append(got, r)
		}
	}
	wantSameRuns(t, "GetRepairRunsWithState", got, err, paused...)
}

func runStatuses(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	u := addUnit(ctx, t, b, unit("suite_status"))
	older := addRun(ctx, t, b, run("suite_status", u.ID).WithSegmentCount(3), segment(t, u.ID, 0, core.SegmentStateDone),
		segment(t, u.ID, 10, core.SegmentStateNotStarted), segment(t, u.ID, 20, core.SegmentStateDone))
	newer := addRun(ctx, t, b, run("suite_status", u.ID).WithSegmentCount(1).WithCreationTime(runCreated.Add(time.Minute)),
		segment(t, u.ID, 0, core.SegmentStateNotStarted))
	for limit, want := range map[int][]core.RepairRun{0: nil, 1: {newer}, 10: {newer, older}} {
		got, err := b.Runs.GetClusterRunStatuses(ctx, "suite_status", limit)
		if err != nil || len(got) != len(want) {
			t.Fatalf("limit %d: %+v, %v; want %d", limit, got, err, len(want))
		}
		for i, s := range got {
			done := 0
			if want[i].ID == older.ID {
				done = 2
			}
			if !reflect.DeepEqual(s.Run, want[i]) || !reflect.DeepEqual(s.Unit, u) || s.SegmentsRepaired != done || s.TotalSegments != want[i].SegmentCount {
				t.Errorf("limit %d, status %d = %+v", limit, i, s)
			}
		}
	}
}

func runDelete(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := addUnit(ctx, t, b, unit("suite_delete")).ID
	kept := addRun(ctx, t, b, run("suite_delete", unitID))
	gone := addRun(ctx, t, b, inState(run("suite_delete", unitID), core.RunStatePaused), segment(t, unitID, 0, core.SegmentStateNotStarted))
	got, ok, err := b.Runs.DeleteRepairRun(ctx, gone.ID)
	if err != nil || !ok || got.ID != gone.ID {
		t.Fatalf("DeleteRepairRun = %+v, %v, %v", got, ok, err)
	}
	if asStored := reflect.DeepEqual(got, gone); asStored != b.Behaviour.ReturnsRunAsStored || !asStored && got.RunState != core.RunStateDeleted {
		t.Errorf("deleted run returned as %+v, from %+v", got, gone)
	}
	wantNoRun(ctx, t, b, gone.ID)

	busy := addRun(ctx, t, b, inState(run("suite_delete", unitID), core.RunStateRunning), segment(t, unitID, 0, core.SegmentStateRunning))
	got, ok, err = b.Runs.DeleteRepairRun(ctx, busy.ID)
	if err != nil || !ok || !reflect.DeepEqual(got, busy) {
		t.Errorf("DeleteRepairRun with a running segment = %+v, %v, %v; want %+v", got, ok, err, busy)
	}
	left := []core.RepairRun{kept}
	if !b.Behaviour.DeletesBusyRuns {
		left = append(left, busy)
	}
	runs, err := b.Runs.GetRepairRunsForCluster(ctx, "suite_delete", 0)
	wantSameRuns(t, "runs of the cluster after deletes", runs, err, left...)
	runs, err = b.Runs.GetRepairRunsForUnit(ctx, unitID)
	wantSameRuns(t, "runs of the unit after deletes", runs, err, left...)
}

package cassandra

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var javaLastRun = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc9f")

// javaSchedule is ScheduleRows.java.txt's sc.
func javaSchedule(unitID core.UUID, owner string) core.RepairScheduleBuilder {
	return core.NewRepairScheduleBuilder(unitID).WithDaysBetween(7).WithNextActivation(javaCreated.AddDate(0, 0, 1)).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).WithIntensity(0.75).WithCreationTime(javaCreated).
		WithOwner(owner).WithSegmentCountPerNode(16)
}

func (d daos) mustAddSchedule(t *testing.T, clusterName, keyspace string, edit func(core.RepairScheduleBuilder) core.RepairScheduleBuilder, owner string) core.RepairSchedule {
	t.Helper()
	unit, err := d.units.AddRepairUnit(context.Background(), javaUnit().WithClusterName(clusterName).WithKeyspaceName(keyspace))
	if err != nil {
		t.Fatal(err)
	}
	s, err := d.stored.AddRepairSchedule(context.Background(), edit(javaSchedule(unit.ID, owner)))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func asIs(b core.RepairScheduleBuilder) core.RepairScheduleBuilder { return b }

// Go writes the rows that Java wrote for the same schedules (ScheduleRows.java.txt).
func TestRepairScheduleDAO_rowsAsJava(t *testing.T) {
	d := newDAOs(t)
	d.mustAddSchedule(t, "c1", "ks1", asIs, "plain")
	d.mustAddSchedule(t, "c1", "ks2", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithState(core.ScheduleStatePaused).WithPauseTime(javaCreated.Add(time.Hour)).WithAdaptive(true).
			WithPercentUnrepairedThreshold(15).WithLastRun(javaLastRun).WithRunHistory([]core.UUID{javaLastRun})
	}, "full")
	d.mustAddSchedule(t, "c2", "ks1", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithRepairParallelism(core.RepairParallelismParallel).WithPercentUnrepairedThreshold(0)
	}, "other")

	// read maps the rows by owner, without the ids, which vary.
	read := func(schedules, index []string) (map[string]jsonRow, map[string]bool) {
		rows, owners, keys := map[string]jsonRow{}, map[string]string{}, map[string]bool{}
		for _, line := range schedules {
			row := parseRow(t, line)
			owner := row["owner"].(string)
			owners[row["id"].(string)] = owner
			delete(row, "id")
			delete(row, "repair_unit_id")
			rows[owner] = row
		}
		for _, line := range index {
			row := parseRow(t, line)
			keys[row["cluster_name"].(string)+"/"+row["keyspace_name"].(string)+"/"+owners[row["repair_schedule_id"].(string)]] = true
		}
		return rows, keys
	}
	javaRows, javaIndex := read(capturedLines(t, "repair_schedule_v1"), capturedLines(t, "repair_schedule_by_cluster_and_keyspace"))
	rows, index := read(selectLines(t, d.session, "repair_schedule_v1"), selectLines(t, d.session, "repair_schedule_by_cluster_and_keyspace"))
	if len(javaRows) != 3 || !reflect.DeepEqual(rows, javaRows) {
		t.Errorf("schedules:\ngot  %v\nJava %v", rows, javaRows)
	}
	if len(javaIndex) != 9 || !reflect.DeepEqual(index, javaIndex) {
		t.Errorf("index:\ngot  %v\nJava %v", index, javaIndex)
	}
}

// The verdicts are Java's (testdata/java-dao/schedule-behaviour.txt).
func TestRepairScheduleDAO_oddRows(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	id, noUnit := core.NewTimeUUID(), core.NewTimeUUID()
	mustExec(t, d.session, "INSERT INTO repair_schedule_v1(id, repair_unit_id, state, next_activation, run_history) VALUES (?, ?, 'ACTIVE', 0, {"+
		javaLastRun.String()+"})", gocql.UUID(id), gocql.UUID(noUnit))
	want := core.RepairSchedule{ID: id, RepairUnitID: noUnit, State: core.ScheduleStateActive, NextActivation: time.UnixMilli(0).UTC(),
		RunHistory: []core.UUID{javaLastRun}, PercentUnrepairedThreshold: -1}
	if got, ok, err := d.stored.GetRepairSchedule(ctx, id); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("NULL columns read as %+v, %v, %v; want %+v", got, ok, err, want)
	}
	const missing = "No repair unit exists for "
	if _, ok, err := d.stored.DeleteRepairSchedule(ctx, id); ok || err == nil || err.Error() != missing+noUnit.String() {
		t.Errorf("delete without the unit: %v, %v", ok, err)
	}
	if ok, err := d.stored.UpdateRepairSchedule(ctx, want); ok || err == nil || err.Error() != missing+noUnit.String() {
		t.Errorf("update without the unit: %v, %v", ok, err)
	}
	mustExec(t, d.session, "INSERT INTO repair_schedule_by_cluster_and_keyspace(cluster_name, keyspace_name, repair_schedule_id) VALUES ('c', ' ', ?)", gocql.UUID(id))
	mustExec(t, d.session, "INSERT INTO repair_schedule_by_cluster_and_keyspace(cluster_name, keyspace_name, repair_schedule_id) VALUES ('c', ' ', now())")
	if got, err := d.stored.GetRepairSchedulesForCluster(ctx, "c"); err != nil || !reflect.DeepEqual(got, []core.RepairSchedule{want}) {
		t.Errorf("an index row without its schedule: %+v, %v; want %+v", got, err, want)
	}
	if _, err := d.stored.GetRepairSchedulesForClusterIncremental(ctx, "c", true); err == nil || err.Error() != missing+noUnit.String() {
		t.Errorf("list by the unit's flag without the unit: %v", err)
	}

	for text, set := range map[string]string{"BOGUS": "state = 'BOGUS'", "nextActivation": "state = 'ACTIVE', next_activation = null"} {
		mustExec(t, d.session, "UPDATE repair_schedule_v1 SET "+set+" WHERE id = ?", gocql.UUID(id))
		_, ok, err := d.stored.GetRepairSchedule(ctx, id)
		_, listErr := d.stored.GetRepairSchedulesForCluster(ctx, "c")
		_, allErr := d.stored.GetAllRepairSchedules(ctx)
		for _, err := range []error{err, listErr, allErr} {
			if ok || err == nil || !strings.Contains(err.Error(), text) || !strings.Contains(err.Error(), id.String()) {
				t.Errorf("%s: %v, %v; want an error that names the schedule", text, ok, err)
			}
		}
	}
}

func TestRepairScheduleDAO_deleteLeavesNothing(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	d.clusters = NewClusterDAO(d.stored, d.units, d.session, d.clock)
	for _, name := range []string{"c1", "c2"} {
		if _, err := d.clusters.AddCluster(ctx, buildCluster(t, javaCluster(name))); err != nil {
			t.Fatal(err)
		}
	}
	one := d.mustAddSchedule(t, "c1", "ks", asIs, "one")
	d.mustAddSchedule(t, "c1", "ks", asIs, "two")
	kept := d.mustAddSchedule(t, "c2", "ks", asIs, "kept")
	wantLeft := func(schedules int) {
		t.Helper()
		if n, m := rowCount(t, d.session, "repair_schedule_v1"), rowCount(t, d.session, "repair_schedule_by_cluster_and_keyspace"); n != schedules || m != 3*schedules {
			t.Errorf("%d schedules and %d index rows left, want %d and %d", n, m, schedules, 3*schedules)
		}
	}
	wantLeft(3)
	if _, ok, err := d.stored.DeleteRepairSchedule(ctx, one.ID); err != nil || !ok {
		t.Fatalf("DeleteRepairSchedule = %v, %v", ok, err)
	}
	wantLeft(2)
	// The delete of a cluster takes its schedules along.
	if _, err := d.clusters.DeleteCluster(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	wantLeft(1)
	if _, ok, err := d.stored.GetRepairSchedule(ctx, kept.ID); err != nil || !ok {
		t.Errorf("the other cluster's schedule: %v, %v", ok, err)
	}
}

func TestRepairScheduleDAO_errors(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	s := d.mustAddSchedule(t, "c1", "ks", asIs, "x")
	id := s.ID.String()
	want := func(name string, err error, text string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), text) {
			t.Errorf("%s: err = %v, want %q", name, err, text)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err := d.stored.GetRepairSchedule(cancelled, s.ID)
	want("GetRepairSchedule", err, "read repair schedule "+id)
	_, _, err = d.stored.DeleteRepairSchedule(cancelled, s.ID)
	want("DeleteRepairSchedule", err, "read repair schedule "+id)
	_, err = d.stored.UpdateRepairSchedule(cancelled, s)
	want("UpdateRepairSchedule", err, "write repair schedule "+id)
	_, err = d.stored.AddRepairSchedule(cancelled, s.With())
	want("AddRepairSchedule", err, "write repair schedule")
	_, err = d.stored.GetAllRepairSchedules(cancelled)
	want("GetAllRepairSchedules", err, "read the repair schedules")

	mustExec(t, d.session, "DROP TABLE repair_schedule_by_cluster_and_keyspace")
	_, err = d.stored.UpdateRepairSchedule(ctx, s)
	want("UpdateRepairSchedule without the index", err, "write the index of repair schedule "+id)
	_, err = d.stored.GetClusterScheduleStatuses(ctx, "c1")
	want("GetClusterScheduleStatuses", err, `read the repair schedules of cluster "c1"`)
	_, _, err = d.stored.DeleteRepairSchedule(ctx, s.ID)
	want("DeleteRepairSchedule without the index", err, "delete the index of repair schedule "+id)
	if _, ok, err := d.stored.GetRepairSchedule(ctx, s.ID); err != nil || !ok {
		t.Errorf("the schedule is gone after a failed delete: %v, %v", ok, err)
	}
}

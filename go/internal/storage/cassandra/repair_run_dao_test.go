package cassandra

import (
	"context"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var javaCreated = time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC)

// javaRun is RunRows.java.txt's run.
func javaRun(unitID core.UUID, cause string) core.RepairRunBuilder {
	return core.NewRepairRunBuilder("rows", unitID).WithIntensity(0.75).WithSegmentCount(42).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).WithCause(cause).WithOwner("an owner").
		WithLastEvent("an event").WithCreationTime(javaCreated).WithTables([]string{"t2", "t1"}).WithAdaptiveSchedule(true)
}

// javaSegment is RunRows.java.txt's seg.
func javaSegment(t *testing.T, unitID core.UUID, from int64, ranges int, replicas map[string]string) core.RepairSegmentBuilder {
	t.Helper()
	var l []core.RingRange
	for i := range int64(ranges) {
		l = append(l, core.RingRange{Start: big.NewInt(from + 10*i), End: big.NewInt(from + 10*i + 10)})
	}
	s, err := core.NewSegmentBuilder().WithTokenRanges(l).WithReplicas(replicas).Build()
	if err != nil {
		t.Fatal(err)
	}
	return core.NewRepairSegmentBuilder(s, unitID)
}

func (d daos) mustAddRun(t *testing.T, b core.RepairRunBuilder, segments ...core.RepairSegmentBuilder) core.RepairRun {
	t.Helper()
	r, err := d.runs.AddRepairRun(context.Background(), b, segments)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func buildRun(t *testing.T, b core.RepairRunBuilder, id core.UUID) core.RepairRun {
	t.Helper()
	r, err := b.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// runRows are the rows of a table, or of a capture of it, by the cause of their run and their
// start token. The ids, which vary, are replaced by the cause.
func runRows(t *testing.T, lines []string, causes map[string]string) map[string]jsonRow {
	t.Helper()
	rows := map[string]jsonRow{}
	for _, line := range lines {
		row := parseRow(t, line)
		cause := causes[row["id"].(string)]
		if cause == "" {
			t.Fatalf("a row of no run: %s", line)
		}
		key := cause
		if start, ok := row["start_token"].(float64); ok {
			key += " " + big.NewFloat(start).String()
		}
		if _, ok := rows[key]; ok {
			t.Fatalf("two rows for %s", key)
		}
		row["id"], row["repair_unit_id"] = cause, row["repair_unit_id"] != nil
		row["segment_id"] = row["segment_id"] != nil
		rows[key] = row
	}
	return rows
}

// capturedLines are the rows of table that Java wrote.
func capturedLines(t *testing.T, table string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "java-dao", table+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func selectLines(t *testing.T, session *gocql.Session, table string) []string {
	t.Helper()
	iter := session.Query("SELECT JSON * FROM " + table).Iter()
	var lines []string
	for line := ""; iter.Scan(&line); {
		lines = append(lines, line)
	}
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}
	return lines
}

// runCauses maps the ids in repair_run rows to the runs' causes.
func runCauses(t *testing.T, lines []string) map[string]string {
	t.Helper()
	causes := map[string]string{}
	for _, line := range lines {
		row := parseRow(t, line)
		causes[row["id"].(string)] = row["cause"].(string)
	}
	return causes
}

// Go writes the rows that Java wrote for the same runs (RunRows.java.txt).
func TestRepairRunDAO_rowsAsJava(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	unit := core.NewTimeUUID()
	at := func(hours int) time.Time { return javaCreated.Add(time.Duration(hours) * time.Hour) }
	d.mustAddRun(t, javaRun(unit, "segments"), javaSegment(t, unit, 0, 2, map[string]string{"h1": "dc1", "h2": "dc2"}),
		javaSegment(t, unit, 100, 1, nil))
	d.mustAddRun(t, javaRun(unit, "incremental"), javaSegment(t, unit, 0, 1, map[string]string{"h1": "dc1"}).
		WithCoordinatorHost("h1").WithHostID(core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc9f")))
	d.mustAddRun(t, javaRun(unit, "paused").WithRunState(core.RunStatePaused).WithStartTime(at(1)).WithPauseTime(at(2)).
		WithRepairParallelism(core.RepairParallelismSequential))
	d.mustAddRun(t, javaRun(unit, "done").WithRunState(core.RunStateDone).WithStartTime(at(1)).WithEndTime(at(3)).
		WithRepairParallelism(core.RepairParallelismParallel))
	d.mustAddRun(t, core.NewRepairRunBuilder("rows", unit).WithIntensity(0).WithSegmentCount(0).
		WithRepairParallelism(core.RepairParallelismParallel).WithCreationTime(javaCreated).WithCause("bare").WithTables(nil))
	updated := d.mustAddRun(t, javaRun(unit, "updated"))
	if ok, err := d.runs.UpdateRepairRun(ctx, buildRun(t, updated.With().WithRunState(core.RunStateRunning).
		WithStartTime(at(1)).WithLastEvent("started"), updated.ID)); err != nil || !ok {
		t.Fatalf("UpdateRepairRun = %v, %v", ok, err)
	}
	kept := d.mustAddRun(t, javaRun(unit, "state kept").WithRunState(core.RunStateRunning).WithStartTime(at(1)))
	if ok, err := d.runs.UpdateRepairRunKeepingState(ctx, buildRun(t, kept.With().WithRunState(core.RunStateAborted).
		WithEndTime(at(3)).WithIntensity(0.5), kept.ID)); err != nil || !ok {
		t.Fatalf("UpdateRepairRunKeepingState = %v, %v", ok, err)
	}

	javaCauses, goCauses := runCauses(t, capturedLines(t, "repair_run")), runCauses(t, selectLines(t, d.session, "repair_run"))
	for _, table := range []string{"repair_run", "repair_run_by_cluster_v2", "repair_run_by_unit"} {
		want, got := runRows(t, capturedLines(t, table), javaCauses), runRows(t, selectLines(t, d.session, table), goCauses)
		if len(want) < 7 || len(got) != len(want) {
			t.Errorf("%s: %d rows, Java %d", table, len(got), len(want))
		}
		for key := range want {
			if !reflect.DeepEqual(got[key], want[key]) {
				t.Errorf("%s, %s:\ngot  %v\nJava %v", table, key, got[key], want[key])
			}
		}
	}
}

func TestRepairRunDAO_manySegments(t *testing.T) {
	d := newDAOs(t)
	unit := core.NewTimeUUID()
	var segments []core.RepairSegmentBuilder
	for i := range int64(250) {
		segments = append(segments, javaSegment(t, unit, i*10, 1, nil))
	}
	run := d.mustAddRun(t, javaRun(unit, "many"), segments...)
	if n := rowCount(t, d.session, "repair_run WHERE id = "+run.ID.String()); n != 250 {
		t.Errorf("%d segments stored, want 250", n)
	}
	if n, err := d.segments.GetSegmentAmountForRepairRunWithState(context.Background(), run.ID, core.SegmentStateNotStarted); err != nil || n != 250 {
		t.Errorf("%d segments NOT_STARTED, %v; want 250", n, err)
	}
}

func TestBatchParts(t *testing.T) {
	for _, c := range []struct{ ranges, want []int }{
		{nil, []int{0}},
		{[]int{1, 1}, []int{2}},
		{[]int{99, 1}, []int{2}},
		{[]int{99, 1, 1}, []int{2, 1}},
		{[]int{100, 100}, []int{1, 1}},
		{[]int{98, 1, 500, 99, 1, 7, 7}, []int{3, 2, 2}},
	} {
		var segments []core.RepairSegment
		for i, n := range c.ranges {
			segments = append(segments, core.RepairSegment{FailCount: i, TokenRange: core.Segment{TokenRanges: make([]core.RingRange, n)}})
		}
		var got []int
		next := 0
		for _, part := range batchParts(segments) {
			got = append(got, len(part))
			for _, s := range part {
				if s.FailCount != next {
					t.Errorf("%v: segment %d where %d was due", c.ranges, s.FailCount, next)
				}
				next++
			}
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v: parts of %v segments, want %v", c.ranges, got, c.want)
		}
	}
}

// The verdicts are Java's (testdata/java-dao/run-behaviour.txt), but for the list with a zombie
// segment, which fails in Java.
func TestRepairRunDAO_oddRows(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	log := captureLog(t)

	missing, zombie, bare := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
	mustExec(t, d.session, "INSERT INTO repair_run(id, segment_id, segment_state) VALUES (?, now(), 0)", gocql.UUID(zombie))
	mustExec(t, d.session, "INSERT INTO repair_run(id, cluster_name, state) VALUES (?, 'zombie', 'NOT_STARTED')", gocql.UUID(bare))
	for _, id := range []core.UUID{missing, zombie, bare} {
		mustExec(t, d.session, "INSERT INTO repair_run_by_cluster_v2(cluster_name, id) VALUES ('zombie', ?)", gocql.UUID(id))
	}
	want := core.RepairRun{ID: bare, ClusterName: "zombie", RunState: core.RunStateNotStarted}
	if got, ok, err := d.runs.GetRepairRun(ctx, bare); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("NULL columns read as %+v, %v, %v; want %+v", got, ok, err, want)
	}
	if got, ok, err := d.runs.GetRepairRun(ctx, zombie); err != nil || ok {
		t.Errorf("a zombie segment reads as %+v, %v, %v; want no run", got, ok, err)
	}
	if got, err := d.runs.GetRepairRunsForCluster(ctx, "zombie", 0); err != nil || !reflect.DeepEqual(got, []core.RepairRun{want}) {
		t.Errorf("list = %+v, %v; want only the run", got, err)
	}
	if ok, err := d.runs.UpdateRepairRunLastEvent(ctx, zombie, "x"); err != nil || ok {
		t.Errorf("last event of a zombie segment: %v, %v; want false", ok, err)
	}
	if strings.Contains(log.String(), repairRunDaoLogger) {
		t.Errorf("logged %s", log.String())
	}
	if _, ok, err := d.runs.DeleteRepairRun(ctx, zombie); err != nil || ok {
		t.Errorf("DeleteRepairRun of a zombie segment = %v, %v; want false", ok, err)
	}
	if n := rowCount(t, d.session, "repair_run WHERE id = "+zombie.String()); n != 0 {
		t.Errorf("%d zombie segments left", n)
	}

	// An update without the state does not bring a deleted run back.
	gone := buildRun(t, javaRun(core.NewTimeUUID(), "gone"), core.NewTimeUUID())
	if ok, err := d.runs.UpdateRepairRunKeepingState(ctx, gone); err != nil || !ok {
		t.Errorf("UpdateRepairRunKeepingState of a missing run = %v, %v", ok, err)
	}
	if _, ok, err := d.runs.GetRepairRun(ctx, gone.ID); err != nil || ok {
		t.Errorf("a missing run is found after an update without its state: %v, %v", ok, err)
	}

	for text, state := range map[string]string{"BOGUS": "BOGUS", "startTime": "RUNNING"} { // RUNNING without a start time
		mustExec(t, d.session, "INSERT INTO repair_run(id, state) VALUES (?, ?)", gocql.UUID(bare), state)
		log.Reset()
		if _, ok, err := d.runs.GetRepairRun(ctx, bare); err != nil || ok {
			t.Errorf("%s: %v, %v; want no run", state, ok, err)
		}
		if !strings.Contains(log.String(), text) || !strings.Contains(log.String(), bare.String()) {
			t.Errorf("%s: logged %q, want the run and %q", state, log.String(), text)
		}
		if _, err := d.runs.GetRepairRunsForCluster(ctx, "zombie", 0); err == nil || !strings.Contains(err.Error(), bare.String()) {
			t.Errorf("%s: list err = %v, want one that names the run", state, err)
		}
	}
	mustExec(t, d.session, "INSERT INTO repair_run(id, state) VALUES (?, 'BOGUS')", gocql.UUID(bare))
	if ok, err := d.runs.UpdateRepairRunLastEvent(ctx, bare, "x"); err == nil || ok {
		t.Errorf("last event of a run in no known state: %v, %v; want an error", ok, err)
	}
}

// The index may be behind repair_run, whose state counts.
func TestRepairRunDAO_withStateChecksTheRun(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	if _, err := d.clusters.AddCluster(ctx, buildCluster(t, javaCluster("rows"))); err != nil {
		t.Fatal(err)
	}
	run := d.mustAddRun(t, javaRun(core.NewTimeUUID(), "x"))
	mustExec(t, d.session, "INSERT INTO repair_run_by_cluster_v2(cluster_name, id, repair_run_state) VALUES ('rows', ?, 'RUNNING')", gocql.UUID(run.ID))
	for _, state := range []core.RunState{core.RunStateRunning, core.RunStateNotStarted} {
		if got, err := d.runs.GetRepairRunsWithState(ctx, state); err != nil || len(got) != 0 {
			t.Errorf("%s: %+v, %v; want none", state, got, err)
		}
	}
}

func TestRepairRunDAO_deleteLeavesNothing(t *testing.T) {
	d := newDAOs(t)
	unit := core.NewTimeUUID()
	run := d.mustAddRun(t, javaRun(unit, "x"), javaSegment(t, unit, 0, 1, nil))
	other := d.mustAddRun(t, javaRun(unit, "other"), javaSegment(t, unit, 0, 1, nil))
	if _, ok, err := d.runs.DeleteRepairRun(context.Background(), run.ID); err != nil || !ok {
		t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
	}
	for _, table := range []string{"repair_run", "repair_run_by_cluster_v2", "repair_run_by_unit"} {
		lines := selectLines(t, d.session, table)
		if len(lines) != 1 || !strings.Contains(lines[0], other.ID.String()) {
			t.Errorf("%s holds %q, want the other run only", table, lines)
		}
	}
}

// Java runs these batches at LOCAL_ONE (a deviation, see repair_run_dao.go).
func TestRepairRunDAO_batchesAtQuorum(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	run := d.mustAddRun(t, javaRun(core.NewTimeUUID(), "x"))
	threeReplicas(t, d.session)
	_, err := d.runs.AddRepairRun(ctx, javaRun(run.RepairUnitID, "y"), nil)
	wantLevel(t, "AddRepairRun", err, gocql.Quorum)
	_, err = d.runs.UpdateRepairRun(ctx, run)
	wantLevel(t, "UpdateRepairRun", err, gocql.Quorum)
}

func TestRepairRunDAO_errors(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	if _, err := d.clusters.AddCluster(ctx, buildCluster(t, javaCluster("rows"))); err != nil {
		t.Fatal(err)
	}
	unit, err := d.units.AddRepairUnit(ctx, javaUnit())
	if err != nil {
		t.Fatal(err)
	}
	run := d.mustAddRun(t, javaRun(unit.ID, "x"))
	id := run.ID.String()
	noUnit := core.NewTimeUUID()
	want := func(name string, err error, text string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), text) {
			t.Errorf("%s: err = %v, want %q", name, err, text)
		}
	}
	add := func(ctx context.Context) error {
		_, err := d.runs.AddRepairRun(ctx, javaRun(unit.ID, "x"), nil)
		return err
	}
	bad := javaSegment(t, unit.ID, 0, 1, nil).WithState(core.SegmentStateRunning) // no start time
	_, err = d.runs.AddRepairRun(ctx, javaRun(unit.ID, "x"), []core.RepairSegmentBuilder{bad})
	want("bad segment", err, "startTime must be set")
	if n := rowCount(t, d.session, "repair_run_by_unit"); n != 1 {
		t.Errorf("%d runs after a bad segment, want 1", n)
	}
	d.mustAddRun(t, javaRun(noUnit, "no unit"))
	_, err = d.runs.GetClusterRunStatuses(ctx, "rows", 10)
	want("statuses without the unit", err, "No repair unit exists for "+noUnit.String())

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = d.runs.GetRepairRun(cancelled, run.ID)
	want("GetRepairRun", err, "read repair run "+id)
	_, _, err = d.runs.DeleteRepairRun(cancelled, run.ID)
	want("DeleteRepairRun", err, "read repair run "+id)
	_, err = d.runs.GetRepairRunsWithState(cancelled, core.RunStateRunning)
	want("GetRepairRunsWithState without the clusters", err, "read the clusters")
	_, err = d.runs.UpdateRepairRunKeepingState(cancelled, run)
	want("UpdateRepairRunKeepingState", err, "update repair run "+id)
	_, err = d.runs.UpdateRepairRunLastEvent(cancelled, run.ID, "x")
	want("UpdateRepairRunLastEvent", err, "read the state of repair run "+id)
	_, err = d.segments.GetSegmentAmountForRepairRunWithState(cancelled, run.ID, core.SegmentStateDone)
	want("GetSegmentAmountForRepairRunWithState", err, "count the DONE segments of repair run "+id)

	// Table after table, from the last one that a run is written to.
	mustExec(t, d.session, "DROP TABLE repair_run_by_unit")
	want("add without repair_run_by_unit", add(ctx), "of unit "+unit.ID.String())
	_, err = d.runs.GetRepairRunsForUnit(ctx, unit.ID)
	want("GetRepairRunsForUnit", err, "read the repair runs of unit "+unit.ID.String())
	_, _, err = d.runs.DeleteRepairRun(ctx, run.ID)
	want("delete without repair_run_by_unit", err, "delete repair run "+id+" of unit")
	mustExec(t, d.session, "CREATE TABLE repair_run_by_unit (repair_unit_id timeuuid, id timeuuid, PRIMARY KEY (repair_unit_id, id))")

	mustExec(t, d.session, "DROP TABLE repair_run_by_cluster_v2")
	want("add without repair_run_by_cluster_v2", add(ctx), "of cluster rows")
	_, err = d.runs.UpdateRepairRun(ctx, run)
	want("UpdateRepairRun", err, "update repair run "+id)
	const list = "read the repair runs of cluster rows"
	_, err = d.runs.GetRepairRunsForCluster(ctx, "rows", 1)
	want("GetRepairRunsForCluster", err, list)
	_, err = d.runs.GetRepairRunsForClusterPrioritiseRunning(ctx, "rows", 1)
	want("GetRepairRunsForClusterPrioritiseRunning", err, list)
	_, err = d.runs.GetClusterRunStatuses(ctx, "rows", 1)
	want("GetClusterRunStatuses", err, list)
	d.clock.Advance(time.Minute)
	_, err = d.runs.GetRepairRunsWithState(ctx, core.RunStateRunning)
	want("GetRepairRunsWithState", err, list)
	_, _, err = d.runs.DeleteRepairRun(ctx, run.ID)
	want("delete without repair_run_by_cluster_v2", err, "delete repair run "+id+" of cluster rows")
	if _, ok, err := d.runs.GetRepairRun(ctx, run.ID); err != nil || !ok {
		t.Errorf("the run is gone after failed deletes: %v, %v", ok, err)
	}

	mustExec(t, d.session, "DROP TABLE repair_run")
	want("add without repair_run", add(ctx), "write repair run")
}

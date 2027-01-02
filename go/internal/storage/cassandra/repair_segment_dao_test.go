package cassandra

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

var _ storage.RepairSegmentDAO = (*RepairSegmentDAO)(nil)

var javaHost = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc9f")

// mustAddSegments adds segments to a new run and returns them as stored, by start token.
func (d daos) mustAddSegments(t *testing.T, segments ...core.RepairSegmentBuilder) []core.RepairSegment {
	t.Helper()
	ctx, runID := context.Background(), core.NewTimeUUID()
	if err := d.segments.AddRepairSegments(ctx, segments, runID); err != nil {
		t.Fatal(err)
	}
	stored, err := d.segments.GetRepairSegmentsForRun(ctx, runID)
	if err != nil || len(stored) != len(segments) {
		t.Fatalf("stored %d segments, %v; want %d", len(stored), err, len(segments))
	}
	slices.SortFunc(stored, func(a, b core.RepairSegment) int { return a.StartToken().Cmp(b.StartToken()) })
	return stored
}

func (d daos) mustUpdateSegment(t *testing.T, b core.RepairSegmentBuilder) core.RepairSegment {
	t.Helper()
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := d.segments.UpdateRepairSegmentUnsafe(context.Background(), s); err != nil || !ok {
		t.Fatalf("UpdateRepairSegmentUnsafe = %v, %v", ok, err)
	}
	return s
}

// segmentRows are rows of repair_run by start token, without their ids.
func segmentRows(t *testing.T, lines []string) map[float64]jsonRow {
	t.Helper()
	rows := map[float64]jsonRow{}
	for _, line := range lines {
		row := parseRow(t, line)
		delete(row, "id")
		delete(row, "segment_id")
		rows[row["start_token"].(float64)] = row
	}
	return rows
}

// Go writes the rows that Java wrote for the same segments (SegmentRows.java.txt).
func TestRepairSegmentDAO_rowsAsJava(t *testing.T) {
	d := newDAOs(t)
	unit := core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc10")
	h1, end := map[string]string{"h1": "dc1"}, javaCreated.Add(time.Hour)
	s := d.mustAddSegments(t, javaSegment(t, unit, 0, 2, map[string]string{"h1": "dc1", "h2": "dc2"}), javaSegment(t, unit, 100, 1, nil),
		javaSegment(t, unit, 200, 1, h1).WithCoordinatorHost("h1").WithHostID(javaHost).WithFailCount(3),
		javaSegment(t, unit, 300, 1, h1), javaSegment(t, unit, 400, 1, h1), javaSegment(t, unit, 500, 1, h1), javaSegment(t, unit, 600, 1, h1))
	d.mustUpdateSegment(t, s[3].With().WithState(core.SegmentStateStarted).WithCoordinatorHost("h1").WithStartTime(javaCreated).WithHostID(javaHost))
	d.mustUpdateSegment(t, s[4].With().WithState(core.SegmentStateRunning).WithCoordinatorHost("h1").WithStartTime(javaCreated).WithFailCount(1))
	done := s[5].With().WithState(core.SegmentStateDone).WithCoordinatorHost("h1").WithStartTime(javaCreated).WithEndTime(end)
	d.mustUpdateSegment(t, done)
	d.mustUpdateSegment(t, s[6].With().WithState(core.SegmentStateDone).WithCoordinatorHost("h1").WithStartTime(javaCreated).WithEndTime(end).WithHostID(javaHost))
	d.mustUpdateSegment(t, s[6].With().WithFailCount(1))

	want, got := segmentRows(t, capturedLines(t, "repair_segment")), segmentRows(t, selectLines(t, d.session, "repair_run"))
	if len(want) != 7 || len(got) != len(want) {
		t.Errorf("%d rows, Java %d", len(got), len(want))
	}
	for start := range want {
		if !reflect.DeepEqual(got[start], want[start]) {
			t.Errorf("%v:\ngot  %v\nJava %v", start, got[start], want[start])
		}
	}
}

// javaVerdicts are the lines of segment-behaviour.txt, by the name of the call.
func javaVerdicts(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "java-dao", "segment-behaviour.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return parseVerdicts(string(b))
}

// parseVerdicts splits lines of "== name: verdict".
func parseVerdicts(text string) map[string]string {
	verdicts := map[string]string{}
	for line := range strings.Lines(text) {
		name, verdict, _ := strings.Cut(strings.TrimPrefix(strings.TrimSpace(line), "== "), ": ")
		verdicts[name] = verdict
	}
	return verdicts
}

const stateColumns = "segment_state, coordinator_host, segment_start_time, segment_end_time, fail_count, host_id"

func (d daos) stateRow(t *testing.T, s core.RepairSegment) jsonRow {
	t.Helper()
	var text string
	if err := d.session.Query("SELECT JSON "+stateColumns+" FROM repair_run WHERE id = ? AND segment_id = ?", gocql.UUID(s.RunID), gocql.UUID(s.ID)).
		Scan(&text); err != nil {
		t.Fatal(err)
	}
	return parseRow(t, text)
}

// Every change of state leaves the columns that Java leaves. NOW is the time of the call.
func TestRepairSegmentDAO_conditionalAsJava(t *testing.T) {
	d := newDAOs(t)
	verdicts := javaVerdicts(t)
	states := []core.SegmentState{core.SegmentStateNotStarted, core.SegmentStateRunning, core.SegmentStateDone, core.SegmentStateStarted}
	for _, from := range states {
		for _, to := range states {
			s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
			if from != core.SegmentStateNotStarted {
				b := s.With().WithState(from).WithCoordinatorHost("h1").WithStartTime(javaCreated)
				if from == core.SegmentStateDone {
					b = b.WithEndTime(javaCreated.Add(time.Hour))
				}
				s = d.mustUpdateSegment(t, b)
			}
			name := fmt.Sprintf("conditional %s to %s", from, to)
			verdict, columns, _ := strings.Cut(verdicts[name], " ")
			ok, err := d.segments.UpdateRepairSegmentStateConditional(context.Background(), s.RunID, s.ID, to, from)
			if err != nil || fmt.Sprint(ok) != verdict {
				t.Errorf("%s: %v, %v; Java %q", name, ok, err, verdict)
			}
			got := d.stateRow(t, s)
			for column, value := range got {
				if value == d.clock.Now().Format("2006-01-02 15:04:05.000Z") {
					got[column] = "NOW"
				}
			}
			if want := parseRow(t, columns); !reflect.DeepEqual(got, want) {
				t.Errorf("%s:\ngot  %v\nJava %v", name, got, want)
			}
		}
	}
}

// The methods of CassandraRepairSegmentDaoConditionalUpdateTest, on a node instead of its mocks.
func TestCassandraRepairSegmentDaoConditionalUpdate(t *testing.T) {
	d := newDAOs(t)
	const notStarted, running, done = core.SegmentStateNotStarted, core.SegmentStateRunning, core.SegmentStateDone
	existing, now := javaCreated, d.clock.Now()
	for _, c := range []struct {
		name               string
		state              core.SegmentState
		start              time.Time
		to, expected       core.SegmentState
		missing, ok        bool
		wantStart, wantEnd time.Time
	}{
		{name: "testDoneStateWithNullTimestamps_setsBothTimestamps", to: done, expected: notStarted, ok: true, wantStart: now, wantEnd: now},
		{name: "testDoneStateWithExistingTimestamps_preservesTimestamps", state: running, start: existing, to: done, expected: running, ok: true, wantStart: existing, wantEnd: now},
		{name: "testRunningStateWithNullStartTime_setsStartTime", to: running, expected: notStarted, ok: true, wantStart: now},
		{name: "testRunningStateWithExistingStartTime_preservesStartTime", start: existing, to: running, expected: notStarted, ok: true, wantStart: existing},
		{name: "testDefaultStateTransition_noTimestamps", state: running, start: existing, to: notStarted, expected: running, ok: true, wantStart: existing},
		{name: "testSegmentNotFound_returnsFalse", missing: true, to: done, expected: notStarted},
		{name: "testStateMismatch_returnsFalse", state: running, start: existing, to: done, expected: notStarted, wantStart: existing},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
			s = d.mustUpdateSegment(t, s.With().WithStartTime(c.start).WithState(c.state))
			id := s.ID
			if c.missing {
				id = core.NewTimeUUID()
			}
			if ok, err := d.segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, id, c.to, c.expected); err != nil || ok != c.ok {
				t.Errorf("updated = %v, %v; want %v", ok, err, c.ok)
			}
			got, ok, err := d.segments.GetRepairSegment(ctx, s.RunID, s.ID)
			if c.ok {
				s.State, s.StartTime, s.EndTime = c.to, c.wantStart, c.wantEnd
			}
			if err != nil || !ok || !reflect.DeepEqual(got, s) {
				t.Errorf("stored %+v, %v, %v; want %+v", got, ok, err, s)
			}
			if n := rowCount(t, d.session, "repair_run WHERE id = "+s.RunID.String()); n != 1 {
				t.Errorf("%d rows, want 1", n)
			}
		})
	}
	t.Run("testLwtAppliedTrue_returnsTrue", func(t *testing.T) {
		s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
		if ok, err := d.segments.changeState(context.Background(), s, done, notStarted); err != nil || !ok {
			t.Errorf("changeState = %v, %v; want true", ok, err)
		}
	})
	t.Run("testLwtAppliedFalse_returnsFalse", func(t *testing.T) { // the state changed since it was read
		read := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
		stored := d.mustUpdateSegment(t, read.With().WithState(running).WithStartTime(existing))
		gone := read
		gone.ID = core.NewTimeUUID()
		for _, to := range []core.SegmentState{notStarted, running, done, core.SegmentStateStarted} {
			for name, s := range map[string]core.RepairSegment{"changed": read, "gone": gone} {
				if ok, err := d.segments.changeState(context.Background(), s, to, notStarted); err != nil || ok {
					t.Errorf("%s, to %s: changeState = %v, %v; want false", name, to, ok, err)
				}
			}
		}
		if got, _, err := d.segments.GetRepairSegment(context.Background(), read.RunID, read.ID); err != nil || !reflect.DeepEqual(got, stored) {
			t.Errorf("stored %+v, %v; want %+v", got, err, stored)
		}
	})
	t.Run("testNullLwtRow_returnsFalse", func(t *testing.T) {
		t.Skip("dropped: a node always answers a conditional update with a row; without one gocql returns an error")
	})
}

// The verdicts are Java's (segment-behaviour.txt), but for the runs without segments, which Java
// counts as one segment and fails to list.
func TestRepairSegmentDAO_oddRows(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	verdicts := javaVerdicts(t)
	const unit = "50554d6e-29bb-11e5-b345-feff819cdc10"
	for _, c := range []struct{ name, columns, values, err string }{
		{"NULL token_ranges", "segment_state, repair_unit_id, start_token, end_token", "0, " + unit + ", 1, 2", ""},
		{"NULL token_ranges, with replicas", "segment_state, repair_unit_id, start_token, end_token, replicas", "0, " + unit + ", 1, 2, {'h1': 'dc1'}", ""},
		{"empty token_ranges", "segment_state, repair_unit_id, start_token, end_token, token_ranges", "0, " + unit + ", 1, 2, '[]'", ""},
		{"NULL state", "repair_unit_id, start_token, end_token", unit + ", 1, 2", ""},
		{"NOT_STARTED with a start time", "segment_state, repair_unit_id, start_token, end_token, segment_start_time", "0, " + unit + ", 1, 2, 0", ""},
		{"NULL tokens", "segment_state, repair_unit_id", "0, " + unit, "no start or end token"},
		{"NULL tokens", "segment_state, repair_unit_id, start_token", "0, " + unit + ", 1", "no start or end token"},
		{"NULL tokens", "segment_state, repair_unit_id, end_token", "0, " + unit + ", 1", "no start or end token"},
		{"NULL unit", "segment_state, start_token, end_token", "0, 1, 2", "no repair unit"},
		{"bad state", "segment_state, repair_unit_id, start_token, end_token", "9, " + unit + ", 1, 2", "unknown state 9"},
		{"bad state", "segment_state, repair_unit_id, start_token, end_token", "4, " + unit + ", 1, 2", "unknown state 4"},
		{"bad state", "segment_state, repair_unit_id, start_token, end_token", "-1, " + unit + ", 1, 2", "unknown state -1"},
		{"bad token_ranges", "segment_state, repair_unit_id, start_token, end_token, token_ranges", "0, " + unit + ", 1, 2, 'x'", "token ranges"},
		{"RUNNING without a start time", "segment_state, repair_unit_id, start_token, end_token", "1, " + unit + ", 1, 2", "startTime must be set"},
	} {
		runID, id := core.NewTimeUUID(), core.NewTimeUUID()
		mustExec(t, d.session, fmt.Sprintf("INSERT INTO repair_run(id, segment_id, %s) VALUES (%s, %s, %s)", c.columns, runID, id, c.values))
		got, ok, err := d.segments.GetRepairSegment(ctx, runID, id)
		list, listErr := d.segments.GetRepairSegmentsForRun(ctx, runID)
		if java := verdicts[c.name]; (c.err == "") != strings.HasPrefix(java, "[(1,2]] NOT_STARTED") {
			t.Fatalf("%s: Java says %q", c.name, java)
		}
		if c.err != "" {
			for _, err := range []error{err, listErr} {
				if err == nil || !strings.Contains(err.Error(), c.err) || !strings.Contains(err.Error(), id.String()) {
					t.Errorf("%s: err = %v, want the segment and %q", c.name, err, c.err)
				}
			}
			continue
		}
		want := core.RepairSegment{ID: id, RunID: runID, RepairUnitID: core.MustParseUUID(unit)}
		want.TokenRange.BaseRange = core.RingRange{Start: big.NewInt(1), End: big.NewInt(2)}
		want.TokenRange.TokenRanges = []core.RingRange{want.TokenRange.BaseRange}
		if strings.Contains(c.values, "h1") {
			want.Replicas = map[string]string{"h1": "dc1"}
		}
		if strings.Contains(c.columns, "start_time") {
			want.StartTime = time.UnixMilli(0).UTC()
		}
		if err != nil || !ok || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, %v, %v; want %+v", c.name, got, ok, err, want)
		}
		if listErr != nil || len(list) != 1 {
			t.Errorf("%s: list of %d, %v", c.name, len(list), listErr)
		}
	}
}

// Java's preconditions on the end time.
func TestRepairSegmentDAO_updateRefusesEndTimes(t *testing.T) {
	d := newDAOs(t)
	s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
	for state, text := range map[core.SegmentState]string{
		core.SegmentStateRunning:    "un/setting endTime not permitted when state is RUNNING",
		core.SegmentStateNotStarted: "endTime can only be nulled when state is NOT_STARTED",
	} {
		bad := s
		bad.State, bad.StartTime, bad.EndTime, bad.FailCount = state, javaCreated, javaCreated, 9
		if ok, err := d.segments.UpdateRepairSegment(context.Background(), bad); ok || err == nil || !strings.Contains(err.Error(), text) {
			t.Errorf("%s: %v, %v; want %q", state, ok, err, text)
		}
	}
	if got, _, err := d.segments.GetRepairSegment(context.Background(), s.RunID, s.ID); err != nil || !reflect.DeepEqual(got, s) {
		t.Errorf("stored %+v, %v; want %+v", got, err, s)
	}
}

// The verdicts of "free for range ..." in segment-behaviour.txt.
func TestRepairSegmentDAO_nextFreeForRanges(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	unit, verdicts := core.NewTimeUUID(), javaVerdicts(t)
	on := func(hosts ...string) map[string]string {
		m := map[string]string{}
		for _, h := range hosts {
			m[h] = "dc1"
		}
		return m
	}
	s := d.mustAddSegments(t, javaSegment(t, unit, 0, 2, on("h1", "h2")), javaSegment(t, unit, 100, 1, on("h2", "h3")),
		javaSegment(t, unit, 200, 1, on("h4")), javaSegment(t, unit, 300, 1, nil), javaSegment(t, unit, 400, 1, on("h5")))
	d.mustUpdateSegment(t, s[4].With().WithState(core.SegmentStateRunning).WithStartTime(javaCreated))
	check := func(name string, ranges ...core.RingRange) {
		t.Helper()
		got, err := d.segments.GetNextFreeSegmentsForRanges(ctx, s[0].RunID, ranges)
		slices.SortFunc(got, func(a, b core.RepairSegment) int { return a.StartToken().Cmp(b.StartToken()) })
		starts := []string{}
		for _, g := range got {
			starts = append(starts, g.StartToken().String())
		}
		if text := "[" + strings.Join(starts, ", ") + "]"; err != nil || text != verdicts[name] {
			t.Errorf("%s: %s, %v; Java %q", name, text, err, verdicts[name])
		}
	}
	r := func(start, end int64) core.RingRange {
		return core.RingRange{Start: big.NewInt(start), End: big.NewInt(end)}
	}
	check("free for ranges 0 10 and 200 210", r(0, 10), r(200, 210))
	mustLock(t, d.locks, s[0].RunID, s[4].ID, "h2")
	for _, q := range []core.RingRange{r(0, 10), r(0, 20), r(0, 15), r(0, 310), r(150, 250), r(250, 5), r(300, 310)} {
		check(fmt.Sprintf("free for range %s %s", q.Start, q.End), q)
	}
	check("free for no range")
}

// Instances that look at the same time do not all try the same segment first.
func TestRepairSegmentDAO_nextFreeShuffled(t *testing.T) {
	d := newDAOs(t)
	var builders []core.RepairSegmentBuilder
	for i := range int64(50) {
		builders = append(builders, javaSegment(t, core.NewTimeUUID(), i*10, 1, nil))
	}
	runID := d.mustAddSegments(t, builders...)[0].RunID
	var lists [2][]core.RepairSegment
	for i := range lists {
		var err error
		if lists[i], err = d.segments.GetNextFreeSegments(context.Background(), runID); err != nil || len(lists[i]) != 50 {
			t.Fatalf("%d segments, %v", len(lists[i]), err)
		}
	}
	if reflect.DeepEqual(lists[0], lists[1]) {
		t.Error("the same order twice")
	}
}

// The levels traced from Java, but for the update of a segment that is not STARTED: LOCAL_ONE in Java.
func TestRepairSegmentDAO_consistency(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	unit := core.NewTimeUUID()
	s := d.mustAddSegments(t, javaSegment(t, unit, 0, 1, nil))[0]
	threeReplicas(t, d.session)

	wantLevel(t, "AddRepairSegments", d.segments.AddRepairSegments(ctx, []core.RepairSegmentBuilder{javaSegment(t, unit, 0, 1, nil)}, s.RunID), gocql.LocalQuorum)
	_, _, err := d.segments.GetRepairSegment(ctx, s.RunID, s.ID)
	wantLevel(t, "GetRepairSegment", err, gocql.LocalQuorum)
	_, err = d.segments.changeState(ctx, s, core.SegmentStateRunning, core.SegmentStateNotStarted)
	wantLevel(t, "changeState", err, gocql.Quorum) // what SERIAL needs; LOCAL_QUORUM is for the commit
	for state, level := range map[core.SegmentState]gocql.Consistency{core.SegmentStateNotStarted: gocql.LocalQuorum,
		core.SegmentStateRunning: gocql.LocalQuorum, core.SegmentStateDone: gocql.LocalQuorum, core.SegmentStateStarted: gocql.EachQuorum} {
		updated := s
		updated.State = state
		_, err = d.segments.UpdateRepairSegment(ctx, updated)
		wantLevel(t, "UpdateRepairSegment "+state.String(), err, level)
	}
	_, err = d.segments.GetSegmentsWithState(ctx, s.RunID, core.SegmentStateStarted)
	wantLevel(t, "GetSegmentsWithState STARTED", err, gocql.LocalQuorum)

	if got, err := d.segments.GetSegmentsWithState(ctx, s.RunID, core.SegmentStateNotStarted); err != nil || len(got) != 1 {
		t.Errorf("GetSegmentsWithState NOT_STARTED at LOCAL_ONE: %d, %v", len(got), err)
	}
	if got, err := d.segments.GetRepairSegmentsForRun(ctx, s.RunID); err != nil || len(got) != 1 {
		t.Errorf("GetRepairSegmentsForRun at LOCAL_ONE: %d, %v", len(got), err)
	}
	if n, err := d.segments.GetSegmentAmountForRepairRun(ctx, s.RunID); err != nil || n != 1 {
		t.Errorf("GetSegmentAmountForRepairRun at LOCAL_ONE: %d, %v", n, err)
	}
}

// Only the instance that has the locks of all of a segment's nodes updates it, or the lead of its run
// when the repair is incremental. Java asserts so, in its packages (-ea); its image does not check.
func TestRepairSegmentDAO_updateNeedsLocks(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	a, b := twoInstances(t, d.session)
	d.segments = NewRepairSegmentDAO(a, d.units, d.session, d.clock)
	take := func(t *testing.T, instance *ConcurrencyDAO, id core.UUID) {
		if ok, err := instance.TakeLead(ctx, id); err != nil || !ok {
			t.Fatalf("TakeLead = %v, %v", ok, err)
		}
	}
	for _, c := range []struct {
		name        string
		incremental bool
		nodes       []string
		hold        func(t *testing.T, s core.RepairSegment)
		want        bool
	}{
		{"all the nodes", false, []string{"n1", "n2"}, func(t *testing.T, s core.RepairSegment) { mustLock(t, a, s.RunID, s.ID, "n1", "n2") }, true},
		{"no node to lock", false, nil, func(*testing.T, core.RepairSegment) {}, true},
		{"no lock", false, []string{"n1"}, func(*testing.T, core.RepairSegment) {}, false},
		{"one node of two", false, []string{"n1", "n2"}, func(t *testing.T, s core.RepairSegment) { mustLock(t, a, s.RunID, s.ID, "n1") }, false},
		{"another's locks", false, []string{"n1"}, func(t *testing.T, s core.RepairSegment) { mustLock(t, b, s.RunID, s.ID, "n1") }, false},
		{"lead of the run", true, []string{"n1"}, func(t *testing.T, s core.RepairSegment) { take(t, a, s.RunID) }, true},
		{"another's lead", true, []string{"n1"}, func(t *testing.T, s core.RepairSegment) { take(t, b, s.RunID) }, false},
		{"lead of a full repair", false, []string{"n1"}, func(t *testing.T, s core.RepairSegment) { take(t, a, s.RunID) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			unit, err := d.units.AddRepairUnit(ctx, javaUnit().WithIncrementalRepair(c.incremental))
			if err != nil {
				t.Fatal(err)
			}
			replicas := map[string]string{}
			for _, node := range c.nodes {
				replicas[node] = "dc1"
			}
			s := d.mustAddSegments(t, javaSegment(t, unit.ID, 0, 1, replicas))[0]
			c.hold(t, s)
			running := s
			running.State, running.StartTime = core.SegmentStateRunning, javaCreated

			ok, err := d.segments.UpdateRepairSegment(ctx, running)
			if ok != c.want || errors.Is(err, storage.ErrNotLeader) == c.want || c.want && err != nil {
				t.Errorf("UpdateRepairSegment = %v, %v; want %v", ok, err, c.want)
			}
			if text := "non-leader trying to update repair segment " + s.ID.String() + " of run " + s.RunID.String(); !c.want && (err == nil || err.Error() != text) {
				t.Errorf("err = %v, want %s", err, text)
			}
			if got, _, err := d.segments.GetRepairSegment(ctx, s.RunID, s.ID); err != nil || (got.State == core.SegmentStateRunning) != c.want {
				t.Errorf("stored %s, %v; written: want %v", got.State, err, c.want)
			}
			if ok, err := d.segments.UpdateRepairSegmentUnsafe(ctx, running); err != nil || !ok {
				t.Errorf("UpdateRepairSegmentUnsafe = %v, %v", ok, err)
			}
		})
	}

	// Locks that can't be read are no refusal.
	unit, err := d.units.AddRepairUnit(ctx, javaUnit().WithIncrementalRepair(true))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		unit   core.UUID
		broken string
	}{{core.NewTimeUUID(), ""}, {unit.ID, "leader"}, {unit.ID, "running_repairs"}} {
		s := d.mustAddSegments(t, javaSegment(t, c.unit, 0, 1, map[string]string{"n1": "dc1"}))[0]
		if c.broken != "running_repairs" { // the locks are read first
			take(t, a, s.RunID)
		}
		if c.broken != "" {
			mustExec(t, d.session, "DROP TABLE "+c.broken)
		}
		if ok, err := d.segments.UpdateRepairSegment(ctx, s); ok || err == nil || errors.Is(err, storage.ErrNotLeader) || !strings.Contains(err.Error(), "update segment "+s.ID.String()) {
			t.Errorf("unit %s, without %q: %v, %v; want the failure", c.unit, c.broken, ok, err)
		}
	}
}

func TestRepairSegmentDAO_errors(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
	run, id := s.RunID.String(), s.ID.String()
	mustExec(t, d.session, "DROP TABLE running_repairs")
	if _, err := d.segments.GetNextFreeSegments(ctx, s.RunID); err == nil || !strings.Contains(err.Error(), run) || !strings.Contains(err.Error(), "locked") {
		t.Errorf("GetNextFreeSegments without the locks: %v", err)
	}
	mustExec(t, d.session, "DROP TABLE repair_run")
	for name, c := range map[string]struct {
		call func() error
		text string
	}{
		"AddRepairSegments": {func() error {
			return d.segments.AddRepairSegments(ctx, []core.RepairSegmentBuilder{javaSegment(t, s.RepairUnitID, 0, 1, nil)}, s.RunID)
		}, "write segment"},
		"UpdateRepairSegment":     {func() error { _, err := d.segments.UpdateRepairSegment(ctx, s); return err }, "update segment " + id},
		"GetRepairSegment":        {func() error { _, _, err := d.segments.GetRepairSegment(ctx, s.RunID, s.ID); return err }, "read segment " + id},
		"GetRepairSegmentsForRun": {func() error { _, err := d.segments.GetRepairSegmentsForRun(ctx, s.RunID); return err }, "read the segments"},
		"GetNextFreeSegments":     {func() error { _, err := d.segments.GetNextFreeSegments(ctx, s.RunID); return err }, "read the segments"},
		"GetSegmentsWithState": {func() error {
			_, err := d.segments.GetSegmentsWithState(ctx, s.RunID, core.SegmentStateDone)
			return err
		}, "read the segments"},
		"GetSegmentAmountForRepairRun": {func() error { _, err := d.segments.GetSegmentAmountForRepairRun(ctx, s.RunID); return err }, "count the segments"},
		"GetRepairSegmentByTokenRange": {func() error {
			_, _, err := d.segments.GetRepairSegmentByTokenRange(ctx, s.RunID, s.RepairUnitID, s.StartToken(), s.EndToken())
			return err
		}, "read the segments"},
		"UpdateRepairSegmentStateConditional": {func() error {
			_, err := d.segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted)
			return err
		}, "read segment " + id},
		"changeState": {func() error {
			_, err := d.segments.changeState(ctx, s, core.SegmentStateDone, core.SegmentStateNotStarted)
			return err
		}, "from NOT_STARTED to DONE"},
	} {
		if err := c.call(); err == nil || !strings.Contains(err.Error(), c.text) || !strings.Contains(err.Error(), run) {
			t.Errorf("%s: err = %v, want the run and %q", name, err, c.text)
		}
	}
}

// Java logs a conditional update to DONE, and why one was not tried.
func TestRepairSegmentDAO_conditionalLogs(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	log := captureLog(t)
	s := d.mustAddSegments(t, javaSegment(t, core.NewTimeUUID(), 0, 1, nil))[0]
	missing := core.NewTimeUUID()
	const notStarted, running, done = core.SegmentStateNotStarted, core.SegmentStateRunning, core.SegmentStateDone
	for _, c := range []struct {
		name string
		call func() (bool, error)
		want string // "" for no line of the DAO
	}{
		{"missing", func() (bool, error) {
			return d.segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, missing, done, notStarted)
		}, "Segment " + missing.String() + " not found for conditional update"},
		{"mismatch", func() (bool, error) {
			return d.segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, s.ID, done, running)
		}, "Segment " + s.ID.String() + " state mismatch: expected RUNNING, found NOT_STARTED"},
		{"not applied", func() (bool, error) { return d.segments.changeState(ctx, s, done, running) }, ""},
		{"to RUNNING", func() (bool, error) { return d.segments.changeState(ctx, s, running, notStarted) }, ""},
		{"to DONE", func() (bool, error) { return d.segments.changeState(ctx, s, done, running) },
			"Successfully updated segment " + s.ID.String() + " from RUNNING to DONE with timestamps"},
	} {
		log.Reset()
		if _, err := c.call(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		text := log.String()
		if c.want == "" && strings.Contains(text, repairSegmentDaoLogger) || !strings.Contains(text, c.want) {
			t.Errorf("%s: logged %q, want %q", c.name, text, c.want)
		}
	}
}

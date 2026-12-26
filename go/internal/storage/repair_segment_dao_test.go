package storage

import (
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"math/big"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// fakeLocks is a lockedNodesSource holding Java's lock keys, replica + runID, per run. The zero
// value holds no locks.
type fakeLocks struct {
	keys map[core.UUID][]string
}

func newFakeLocks() fakeLocks { return fakeLocks{keys: map[core.UUID][]string{}} }

// lock is lockRunningRepairsForNodes for the keys it records.
func (f fakeLocks) lock(runID core.UUID, replicas ...string) {
	for _, r := range replicas {
		f.keys[runID] = append(f.keys[runID], r+runID.String())
	}
}

func (f fakeLocks) GetLockedNodesForRun(runID core.UUID) []string { return f.keys[runID] }

// segEnv is MemoryRepairSegmentDaoTest.setUp: a cluster, a unit and a run without segments.
type segEnv struct {
	db     *DB
	segs   *SQLRepairSegmentDAO
	locks  fakeLocks
	runs   *SQLRepairRunDAO
	unitID core.UUID
	runID  core.UUID
}

func newSegEnv(t *testing.T, db *DB) segEnv {
	t.Helper()
	clusters, _ := newClusterDAOT(db)
	mustAddCluster(t, clusters, activeCluster(t, "testCluster", "127.0.0.1"))
	units := NewRepairUnitDAO(db)
	unit := mustAddUnit(t, units, core.NewRepairUnitBuilder().
		WithClusterName("testcluster").
		WithKeyspaceName("testKeyspace").
		WithColumnFamilies([]string{"testTable"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithNodes([]string{"node1", "node2", "node3"}).
		WithRepairThreadCount(1).
		WithTimeout(30))
	locks := newFakeLocks()
	segs := NewRepairSegmentDAO(db, locks)
	segs.now = func() time.Time { return fixedNow }
	runs := NewRepairRunDAO(db, units, segs)
	run, err := runs.AddRepairRun(context.Background(), core.NewRepairRunBuilder("testcluster", unit.ID).
		WithIntensity(0.5).
		WithSegmentCount(3).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"testTable"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	return segEnv{db: db, segs: segs, locks: locks, runs: runs, unitID: unit.ID, runID: run.ID}
}

// tokenSegment returns a Segment over the given ranges (start, end, start, end, ...).
func tokenSegment(t *testing.T, replicas map[string]string, tokens ...*big.Int) core.Segment {
	t.Helper()
	var ranges []core.RingRange
	for i := 0; i+1 < len(tokens); i += 2 {
		ranges = append(ranges, core.NewRingRange(tokens[i], tokens[i+1]))
	}
	seg, err := core.NewSegmentBuilder().WithTokenRanges(ranges).WithReplicas(replicas).Build()
	if err != nil {
		t.Fatal(err)
	}
	return seg
}

// builder is RepairSegment.builder(seg, unit).withRunId(run).withId(timeBased()).withState(state).
func (e segEnv) builder(t *testing.T, start, end int64, replicas map[string]string, state core.SegmentState) core.RepairSegmentBuilder {
	t.Helper()
	return core.NewRepairSegmentBuilder(tokenSegment(t, replicas, big.NewInt(start), big.NewInt(end)), e.unitID).
		WithRunID(e.runID).
		WithID(core.NewTimeUUID()).
		WithState(state)
}

func mustBuildSegment(t *testing.T, b core.RepairSegmentBuilder) core.RepairSegment {
	t.Helper()
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// add is addRepairSegmentWithId.
func (e segEnv) add(t *testing.T, b core.RepairSegmentBuilder) core.RepairSegment {
	t.Helper()
	s := mustBuildSegment(t, b)
	if err := e.segs.AddRepairSegmentWithID(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	return s
}

func (e segEnv) get(t *testing.T, id core.UUID) core.RepairSegment {
	t.Helper()
	s, ok, err := e.segs.GetRepairSegment(context.Background(), e.runID, id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSegment(%v) = %v, %v", id, ok, err)
	}
	return s
}

func (e segEnv) conditional(t *testing.T, id core.UUID, newState, expected core.SegmentState) bool {
	t.Helper()
	ok, err := e.segs.UpdateRepairSegmentStateConditional(context.Background(), e.runID, id, newState, expected)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// segmentView is a RepairSegment with tokens as text, so segments compare with DeepEqual.
type segmentView struct {
	ID, RunID, RepairUnitID core.UUID
	Base                    string
	Ranges                  []string
	SegReplicas             map[string]string
	FailCount               int
	State                   core.SegmentState
	CoordinatorHost         string
	StartTime, EndTime      time.Time
	Replicas                map[string]string
	HostID                  core.UUID
}

func viewSegment(s core.RepairSegment) segmentView {
	v := segmentView{
		ID: s.ID, RunID: s.RunID, RepairUnitID: s.RepairUnitID,
		Base:        s.TokenRange.BaseRange.String(),
		SegReplicas: s.TokenRange.Replicas,
		FailCount:   s.FailCount, State: s.State, CoordinatorHost: s.CoordinatorHost,
		StartTime: s.StartTime.UTC(), EndTime: s.EndTime.UTC(),
		Replicas: s.Replicas, HostID: s.HostID,
	}
	for _, r := range s.TokenRange.TokenRanges {
		v.Ranges = append(v.Ranges, r.String())
	}
	return v
}

func wantSegment(t *testing.T, got, want core.RepairSegment) {
	t.Helper()
	if g, w := viewSegment(got), viewSegment(want); !reflect.DeepEqual(g, w) {
		t.Errorf("segment:\n got %+v\nwant %+v", g, w)
	}
}

func segmentIDs(segs []core.RepairSegment) []core.UUID {
	ids := make([]core.UUID, len(segs))
	for i, s := range segs {
		ids[i] = s.ID
	}
	return ids
}

// rawTimes reads start_time and end_time as stored.
func rawTimes(t *testing.T, db *DB, id core.UUID) (start, end sql.NullInt64) {
	t.Helper()
	if err := db.SQL.QueryRow("SELECT start_time, end_time FROM repair_segment WHERE id = ?", uuidToBlob(id)).
		Scan(&start, &end); err != nil {
		t.Fatal(err)
	}
	return start, end
}

func millis(t time.Time) sql.NullInt64 { return sql.NullInt64{Int64: t.UnixMilli(), Valid: true} }

// createRepairSegments is MemoryRepairSegmentDaoTest.createRepairSegments.
func (e segEnv) createRepairSegments(t *testing.T) {
	t.Helper()
	now := time.Now()
	e.add(t, e.builder(t, 0, 100, map[string]string{"node1": "dc1", "node3": "dc1"}, core.SegmentStateNotStarted))
	e.add(t, e.builder(t, 100, 200, map[string]string{"node2": "dc1", "node3": "dc1"}, core.SegmentStateNotStarted))
	e.add(t, e.builder(t, 200, 300, map[string]string{"node1": "dc1", "node2": "dc1"}, core.SegmentStateRunning).
		WithStartTime(now))
	e.add(t, e.builder(t, 300, 400, map[string]string{"node2": "dc1", "node3": "dc1"}, core.SegmentStateDone).
		WithStartTime(now.Add(-10*time.Minute)).WithEndTime(now))
}

func (e segEnv) nextFree(t *testing.T) []core.RepairSegment {
	t.Helper()
	segs, err := e.segs.GetNextFreeSegments(context.Background(), e.runID)
	if err != nil {
		t.Fatal(err)
	}
	return segs
}

func TestMemoryRepairSegmentDao_testGetNextFreeSegments_noLockedNodes(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.createRepairSegments(t)
		free := e.nextFree(t)
		if len(free) != 2 {
			t.Fatalf("free segments = %d, want 2", len(free))
		}
		for _, s := range free {
			if s.State != core.SegmentStateNotStarted {
				t.Errorf("state = %v, want NOT_STARTED", s.State)
			}
		}
	})
}

func TestMemoryRepairSegmentDao_testGetNextFreeSegments_withLockedNodes(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.createRepairSegments(t)
		e.locks.lock(e.runID, "node1")
		free := e.nextFree(t)
		if len(free) != 1 {
			t.Fatalf("free segments = %d, want 1", len(free))
		}
		s := free[0]
		if s.State != core.SegmentStateNotStarted {
			t.Errorf("state = %v, want NOT_STARTED", s.State)
		}
		if _, ok := s.Replicas["node1"]; ok {
			t.Error("returned segment has node1")
		}
		if _, ok := s.Replicas["node2"]; !ok {
			t.Error("returned segment lacks node2")
		}
	})
}

func TestMemoryRepairSegmentDao_testGetNextFreeSegments_allNodesLocked(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.createRepairSegments(t)
		e.locks.lock(e.runID, "node1", "node2", "node3")
		locked := e.locks.GetLockedNodesForRun(e.runID)
		if len(locked) != 3 {
			t.Fatalf("locked nodes = %v, want 3", locked)
		}
		for _, n := range []string{"node1", "node2", "node3"} {
			found := false
			for _, k := range locked {
				found = found || k == n+e.runID.String()
			}
			if !found {
				t.Errorf("%s should be locked", n)
			}
		}
		if free := e.nextFree(t); len(free) != 0 {
			t.Errorf("free segments = %d, want 0", len(free))
		}
	})
}

func TestMemoryRepairSegmentDao_testGetNextFreeSegments_multipleLockedNodes(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.createRepairSegments(t)
		e.locks.lock(e.runID, "node1")
		e.locks.lock(e.runID, "node2")
		if free := e.nextFree(t); len(free) != 0 {
			t.Errorf("free segments = %d, want 0", len(free))
		}
	})
}

func TestMemoryRepairSegmentDao_testGetNextFreeSegments_onlyFiltersByState(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.createRepairSegments(t)
		free := e.nextFree(t)
		if len(free) != 2 {
			t.Fatalf("free segments = %d, want 2", len(free))
		}
		for _, s := range free {
			if s.State != core.SegmentStateNotStarted {
				t.Errorf("state = %v, want NOT_STARTED", s.State)
			}
		}
		all, err := e.segs.GetRepairSegmentsForRun(context.Background(), e.runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != 4 {
			t.Errorf("segments = %d, want 4", len(all))
		}
	})
}

func TestMemoryRepairSegmentDao_testGetRepairSegmentByTokenRange_found(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1", "node2": "dc1"}, core.SegmentStateNotStarted))
		found, ok, err := e.segs.GetRepairSegmentByTokenRange(context.Background(), e.runID, e.unitID, big.NewInt(1000), big.NewInt(2000))
		if err != nil || !ok {
			t.Fatalf("GetRepairSegmentByTokenRange = %v, %v", ok, err)
		}
		if found.ID != s.ID {
			t.Errorf("id = %v, want %v", found.ID, s.ID)
		}
		if found.StartToken().Cmp(big.NewInt(1000)) != 0 || found.EndToken().Cmp(big.NewInt(2000)) != 0 {
			t.Errorf("tokens = %v %v", found.StartToken(), found.EndToken())
		}
	})
}

func TestMemoryRepairSegmentDao_testGetRepairSegmentByTokenRange_notFound(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		_, ok, err := e.segs.GetRepairSegmentByTokenRange(context.Background(), e.runID, e.unitID, big.NewInt(3000), big.NewInt(4000))
		if err != nil || ok {
			t.Errorf("GetRepairSegmentByTokenRange = %v, %v; want not found", ok, err)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_success(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		if got := e.get(t, s.ID).State; got != core.SegmentStateDone {
			t.Errorf("state = %v, want DONE", got)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_failsWhenStateDoesNotMatch(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateRunning).WithStartTime(time.Now()))
		if e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("update should fail")
		}
		if got := e.get(t, s.ID).State; got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_idempotent(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("first update should succeed")
		}
		if e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("second update should fail")
		}
		if got := e.get(t, s.ID).State; got != core.SegmentStateDone {
			t.Errorf("state = %v, want DONE", got)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_doneStateSetsBothTimestamps(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		got := e.get(t, s.ID)
		if got.State != core.SegmentStateDone || !got.HasStartTime() || !got.HasEndTime() {
			t.Errorf("got %v start %v end %v; want DONE with both times", got.State, got.StartTime, got.EndTime)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_runningStateSetsStartTime(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if !e.conditional(t, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		got := e.get(t, s.ID)
		if got.State != core.SegmentStateRunning || !got.HasStartTime() {
			t.Errorf("got %v start %v; want RUNNING with a start time", got.State, got.StartTime)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_withRunId_success(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if !e.conditional(t, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted) {
			t.Fatal("conditional update with runId should succeed")
		}
		if got := e.get(t, s.ID).State; got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_withRunId_stateMismatch(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateRunning).WithStartTime(time.Now()))
		if e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("conditional update with runId should fail on state mismatch")
		}
		if got := e.get(t, s.ID).State; got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

func TestMemoryRepairSegmentDao_testUpdateRepairSegmentStateConditional_withRunId_segmentNotFound(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		if e.conditional(t, core.NewTimeUUID(), core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("conditional update with runId should fail for non-existent segment")
		}
	})
}

func TestMemoryRepairSegmentDao_testGetRepairSegmentByTokenRange_exceptionHandling(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		_, ok, err := e.segs.GetRepairSegmentByTokenRange(context.Background(), e.runID, e.unitID, big.NewInt(1000), big.NewInt(2000))
		if err != nil || !ok {
			t.Errorf("GetRepairSegmentByTokenRange = %v, %v; want found", ok, err)
		}
	})
}

func TestMemoryRepairSegmentDao_testMultiRangeSegmentRoundTrip_allRangesPreserved(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		seg := tokenSegment(t, nil, big.NewInt(100), big.NewInt(200), big.NewInt(300), big.NewInt(400), big.NewInt(500), big.NewInt(600))
		s := e.add(t, core.NewRepairSegmentBuilder(seg, e.unitID).WithRunID(e.runID).WithID(core.NewTimeUUID()))
		got := e.get(t, s.ID).TokenRange
		var ranges []string
		for _, r := range got.TokenRanges {
			ranges = append(ranges, r.String())
		}
		if want := []string{"(100,200]", "(300,400]", "(500,600]"}; !reflect.DeepEqual(ranges, want) {
			t.Errorf("token ranges = %v, want %v", ranges, want)
		}
		if got.BaseRange.String() != "(100,200]" {
			t.Errorf("base range = %v, want (100,200]", got.BaseRange)
		}
	})
}

func TestMemoryRepairSegmentDao_testLegacyEmptyTokenRanges_fallsBackToStartEndToken(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, nil, core.SegmentStateNotStarted))
		if _, err := db.SQL.Exec("UPDATE repair_segment SET token_ranges = '[]' WHERE id = ?", uuidToBlob(s.ID)); err != nil {
			t.Fatal(err)
		}
		got := e.get(t, s.ID).TokenRange.TokenRanges
		if len(got) != 1 || got[0].String() != "(1000,2000]" {
			t.Errorf("token ranges = %v, want [(1000,2000]]", got)
		}
	})
}

// A legacy row with token_ranges NULL (Java Optional.empty()) reads back from start/end_token.
func TestRepairSegmentDAO_legacyNullTokenRanges(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		if _, err := db.SQL.Exec("UPDATE repair_segment SET token_ranges = NULL WHERE id = ?", uuidToBlob(s.ID)); err != nil {
			t.Fatal(err)
		}
		wantSegment(t, e.get(t, s.ID), s)
	})
}

// A token that is not a decimal integer is an error (Java NumberFormatException).
func TestRepairSegmentDAO_invalidTokenIsError(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 1000, 2000, nil, core.SegmentStateNotStarted))
		if _, err := db.SQL.Exec("UPDATE repair_segment SET start_token = '1e3' WHERE id = ?", uuidToBlob(s.ID)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := e.segs.GetRepairSegment(context.Background(), e.runID, s.ID); err == nil {
			t.Error("GetRepairSegment succeeded with an invalid start_token")
		}
	})
}

// conditionalCase is CassandraRepairSegmentDaoConditionalUpdateTest.createTestSegment, stored,
// with fail count, coordinator and replicas that the conditional update must leave alone.
func (e segEnv) conditionalCase(t *testing.T, state core.SegmentState, start, end time.Time) core.RepairSegment {
	t.Helper()
	b := e.builder(t, 1000, 2000, map[string]string{"node1": "dc1"}, state).
		WithCoordinatorHost("node1").WithFailCount(2)
	if !start.IsZero() {
		b = b.WithStartTime(start)
	}
	if !end.IsZero() {
		b = b.WithEndTime(end)
	}
	return e.add(t, b)
}

// wantUntouched checks the columns the conditional update never writes.
func wantUntouched(t *testing.T, db *DB, id core.UUID) {
	t.Helper()
	var fail int
	var coord, replicas sql.NullString
	if err := db.SQL.QueryRow("SELECT fail_count, coordinator_host, replicas FROM repair_segment WHERE id = ?", uuidToBlob(id)).
		Scan(&fail, &coord, &replicas); err != nil {
		t.Fatal(err)
	}
	if fail != 2 || coord.String != "node1" || replicas.String != `{"node1":"dc1"}` {
		t.Errorf("fail_count, coordinator_host, replicas = %d, %v, %v", fail, coord, replicas)
	}
}

func wantRawTimes(t *testing.T, db *DB, id core.UUID, start, end sql.NullInt64) {
	t.Helper()
	gs, ge := rawTimes(t, db, id)
	if gs != start || ge != end {
		t.Errorf("start_time, end_time = %v, %v; want %v, %v", gs, ge, start, end)
	}
	wantUntouched(t, db, id)
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testDoneStateWithNullTimestamps_setsBothTimestamps(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.conditionalCase(t, core.SegmentStateNotStarted, time.Time{}, time.Time{})
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(fixedNow), millis(fixedNow))
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testDoneStateWithExistingTimestamps_preservesTimestamps(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		start := fixedNow.Add(-10 * time.Minute)
		s := e.conditionalCase(t, core.SegmentStateRunning, start, time.Time{})
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateRunning) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(start), millis(fixedNow))
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testRunningStateWithNullStartTime_setsStartTime(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.conditionalCase(t, core.SegmentStateNotStarted, time.Time{}, time.Time{})
		if !e.conditional(t, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(fixedNow), sql.NullInt64{})
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testRunningStateWithExistingStartTime_preservesStartTime(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		start := fixedNow.Add(-10 * time.Minute)
		s := e.conditionalCase(t, core.SegmentStateNotStarted, start, time.Time{})
		if !e.conditional(t, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(start), sql.NullInt64{})
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testDefaultStateTransition_noTimestamps(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		start := fixedNow.Add(-time.Minute)
		s := e.conditionalCase(t, core.SegmentStateRunning, start, time.Time{})
		if !e.conditional(t, s.ID, core.SegmentStateNotStarted, core.SegmentStateRunning) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(start), sql.NullInt64{})
		if got := e.get(t, s.ID).State; got != core.SegmentStateNotStarted {
			t.Errorf("state = %v, want NOT_STARTED", got)
		}
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testSegmentNotFound_returnsFalse(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		if e.conditional(t, core.NewTimeUUID(), core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Error("update should fail when segment not found")
		}
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testStateMismatch_returnsFalse(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		start := fixedNow.Add(-time.Minute)
		s := e.conditionalCase(t, core.SegmentStateRunning, start, time.Time{})
		if e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("update should fail when state doesn't match")
		}
		wantRawTimes(t, db, s.ID, millis(start), sql.NullInt64{})
		if got := e.get(t, s.ID).State; got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testLwtAppliedTrue_returnsTrue(t *testing.T) {
	t.Skip("dropped: Cassandra storage (LWT result handling)")
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testLwtAppliedFalse_returnsFalse(t *testing.T) {
	t.Skip("dropped: Cassandra storage (LWT result handling)")
}

func TestCassandraRepairSegmentDaoConditionalUpdate_testNullLwtRow_returnsFalse(t *testing.T) {
	t.Skip("dropped: Cassandra storage (LWT result handling)")
}

// DONE over a segment that already has both times keeps them.
func TestRepairSegmentDAO_conditionalDoneKeepsBothTimes(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		start, end := fixedNow.Add(-time.Hour), fixedNow.Add(-time.Minute)
		s := e.conditionalCase(t, core.SegmentStateDone, start, end)
		if !e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateDone) {
			t.Fatal("update should succeed")
		}
		wantRawTimes(t, db, s.ID, millis(start), millis(end))
	})
}

// Review Focus 1: of 16 goroutines racing NOT_STARTED -> RUNNING, exactly one wins, and the
// start time is the one its clock read gave.
func TestRepairSegmentDAO_conditionalUpdateConcurrentOneWinner(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 0, 10, map[string]string{"node1": "dc1"}, core.SegmentStateNotStarted))
		var clock atomic.Int64
		e.segs.now = func() time.Time { return fixedNow.Add(time.Duration(clock.Add(1)) * time.Second) }
		const n = 16
		var (
			wg      sync.WaitGroup
			winners atomic.Int32
			errs    = make(chan error, n)
			start   = make(chan struct{})
		)
		for range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				ok, err := e.segs.UpdateRepairSegmentStateConditional(context.Background(), e.runID, s.ID,
					core.SegmentStateRunning, core.SegmentStateNotStarted)
				if err != nil {
					errs <- err
				}
				if ok {
					winners.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		if w := winners.Load(); w != 1 {
			t.Errorf("winners = %d, want 1", w)
		}
		got, _ := rawTimes(t, db, s.ID)
		if !got.Valid || got.Int64 <= fixedNow.UnixMilli() || got.Int64 > fixedNow.Add(n*time.Second).UnixMilli() {
			t.Errorf("start_time = %v, want one clock read", got)
		}
		if st := e.get(t, s.ID).State; st != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", st)
		}
	})
}

// Review Focus 4: tokens at the Murmur3 extremes and RandomPartitioner tokens above 2^63 survive
// as decimal text and in token_ranges, and match by value.
func TestRepairSegmentDAO_extremeTokens(t *testing.T) {
	minTok, _ := new(big.Int).SetString("-9223372036854775808", 10)
	maxTok, _ := new(big.Int).SetString("9223372036854775807", 10)
	rpLo, _ := new(big.Int).SetString("9223372036854775808", 10)
	rpHi, _ := new(big.Int).SetString("170141183460469231731687303715884105727", 10)
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newSegEnv(t, db)
		m3 := e.add(t, core.NewRepairSegmentBuilder(tokenSegment(t, nil, minTok, maxTok, rpLo, rpHi), e.unitID).
			WithRunID(e.runID).WithID(core.NewTimeUUID()))
		rp := e.add(t, core.NewRepairSegmentBuilder(tokenSegment(t, nil, rpLo, rpHi), e.unitID).
			WithRunID(e.runID).WithID(core.NewTimeUUID()))
		var start, end, ranges string
		if err := db.SQL.QueryRow("SELECT start_token, end_token, token_ranges FROM repair_segment WHERE id = ?",
			uuidToBlob(m3.ID)).Scan(&start, &end, &ranges); err != nil {
			t.Fatal(err)
		}
		if start != "-9223372036854775808" || end != "9223372036854775807" ||
			ranges != `[{"start":-9223372036854775808,"end":9223372036854775807},`+
				`{"start":9223372036854775808,"end":170141183460469231731687303715884105727}]` {
			t.Errorf("columns = %s, %s, %s", start, end, ranges)
		}
		wantSegment(t, e.get(t, m3.ID), m3)
		wantSegment(t, e.get(t, rp.ID), rp)
		for _, c := range []struct {
			start, end *big.Int
			want       core.UUID
		}{
			{new(big.Int).Set(minTok), new(big.Int).Set(maxTok), m3.ID},
			{new(big.Int).Set(rpLo), new(big.Int).Set(rpHi), rp.ID},
		} {
			got, ok, err := e.segs.GetRepairSegmentByTokenRange(ctx, e.runID, e.unitID, c.start, c.end)
			if err != nil || !ok || got.ID != c.want {
				t.Errorf("GetRepairSegmentByTokenRange(%v, %v) = %v, %v, %v; want %v", c.start, c.end, got.ID, ok, err, c.want)
			}
		}
		if _, ok, err := e.segs.GetRepairSegmentByTokenRange(ctx, e.runID, e.unitID, minTok, new(big.Int).Sub(maxTok, big.NewInt(1))); err != nil || ok {
			t.Errorf("off-by-one end matched: %v, %v", ok, err)
		}
		if _, ok, err := e.segs.GetRepairSegmentByTokenRange(ctx, e.runID, core.NewTimeUUID(), minTok, maxTok); err != nil || ok {
			t.Errorf("other unit matched: %v, %v", ok, err)
		}
	})
}

// Review Focus 5: a lock on 127.0.0.1 does not filter a segment on 127.0.0.10, only NOT_STARTED
// segments are returned, in row order, and a key without the run id is an error.
func TestRepairSegmentDAO_nextFreePrefixReplicas(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newSegEnv(t, db)
		a := e.add(t, e.builder(t, 0, 10, map[string]string{"127.0.0.10": "dc1"}, core.SegmentStateNotStarted))
		e.add(t, e.builder(t, 10, 20, map[string]string{"127.0.0.1": "dc1"}, core.SegmentStateNotStarted))
		e.add(t, e.builder(t, 20, 30, map[string]string{"127.0.0.2": "dc1"}, core.SegmentStateRunning).WithStartTime(fixedNow))
		c := e.add(t, e.builder(t, 30, 40, map[string]string{"127.0.0.3": "dc1"}, core.SegmentStateNotStarted))
		d := e.add(t, e.builder(t, 40, 50, map[string]string{"127.0.0.11": "dc1"}, core.SegmentStateNotStarted))
		e.locks.lock(e.runID, "127.0.0.1")
		// A lock in another run does not count.
		e.locks.lock(core.NewTimeUUID(), "127.0.0.10")
		if got, want := segmentIDs(e.nextFree(t)), []core.UUID{a.ID, c.ID, d.ID}; !reflect.DeepEqual(got, want) {
			t.Errorf("free = %v, want %v", got, want)
		}
		e.locks.keys[e.runID] = append(e.locks.keys[e.runID], "no-run-id")
		if _, err := e.segs.GetNextFreeSegments(ctx, e.runID); err == nil {
			t.Error("GetNextFreeSegments accepted a lock key without the run id")
		}
	})
}

func TestRepairSegmentDAO_roundTrip(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newSegEnv(t, db)
		start := time.Date(2026, 12, 14, 10, 0, 0, 123e6, time.UTC)
		full := e.add(t, e.builder(t, -5, 5, map[string]string{"127.0.0.2": "dc1", "127.0.0.1": "dc1"}, core.SegmentStateDone).
			WithCoordinatorHost("127.0.0.1").
			WithFailCount(3).
			WithStartTime(start).
			WithEndTime(start.Add(time.Minute)).
			WithHostID(core.NewTimeUUID()))
		bare := e.add(t, e.builder(t, 5, 15, nil, core.SegmentStateNotStarted))
		wantSegment(t, e.get(t, full.ID), full)
		wantSegment(t, e.get(t, bare.ID), bare)

		var replicas, emptyReplicas string
		var coord, hostID any
		if err := db.SQL.QueryRow("SELECT replicas FROM repair_segment WHERE id = ?", uuidToBlob(full.ID)).Scan(&replicas); err != nil {
			t.Fatal(err)
		}
		if replicas != `{"127.0.0.1":"dc1","127.0.0.2":"dc1"}` {
			t.Errorf("replicas = %s", replicas)
		}
		if err := db.SQL.QueryRow("SELECT replicas, coordinator_host, host_id FROM repair_segment WHERE id = ?",
			uuidToBlob(bare.ID)).Scan(&emptyReplicas, &coord, &hostID); err != nil {
			t.Fatal(err)
		}
		if emptyReplicas != "{}" || coord != nil || hostID != nil {
			t.Errorf("bare: replicas, coordinator_host, host_id = %s, %v, %v; want {}, NULL, NULL", emptyReplicas, coord, hostID)
		}

		all, err := e.segs.GetRepairSegmentsForRun(ctx, e.runID)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := segmentIDs(all), []core.UUID{full.ID, bare.ID}; !reflect.DeepEqual(got, want) {
			t.Errorf("GetRepairSegmentsForRun = %v, want %v", got, want)
		}
		done, err := e.segs.GetSegmentsWithState(ctx, e.runID, core.SegmentStateDone)
		if err != nil || !reflect.DeepEqual(segmentIDs(done), []core.UUID{full.ID}) {
			t.Errorf("GetSegmentsWithState(DONE) = %v, %v", segmentIDs(done), err)
		}
		if n, err := e.segs.GetSegmentAmountForRepairRun(ctx, e.runID); err != nil || n != 2 {
			t.Errorf("GetSegmentAmountForRepairRun = %d, %v", n, err)
		}
		if n, err := e.segs.GetSegmentAmountForRepairRunWithState(ctx, e.runID, core.SegmentStateNotStarted); err != nil || n != 1 {
			t.Errorf("GetSegmentAmountForRepairRunWithState = %d, %v", n, err)
		}

		// UpdateRepairSegment writes state, coordinator, times and fail count only.
		upd := mustBuildSegment(t, bare.With().
			WithState(core.SegmentStateRunning).
			WithCoordinatorHost("127.0.0.9").
			WithStartTime(start).
			WithFailCount(1).
			WithReplicas(map[string]string{"ignored": "dc9"}))
		if ok, err := e.segs.UpdateRepairSegment(ctx, upd); err != nil || !ok {
			t.Fatalf("UpdateRepairSegment = %v, %v", ok, err)
		}
		want := upd
		want.Replicas = nil
		wantSegment(t, e.get(t, bare.ID), want)
		// UpdateRepairSegmentUnsafe is the same update.
		upd2 := mustBuildSegment(t, want.With().WithCoordinatorHost(""))
		if ok, err := e.segs.UpdateRepairSegmentUnsafe(ctx, upd2); err != nil || !ok {
			t.Fatalf("UpdateRepairSegmentUnsafe = %v, %v", ok, err)
		}
		wantSegment(t, e.get(t, bare.ID), upd2)

		if n, err := e.segs.DeleteRepairSegmentsForRun(ctx, e.runID); err != nil || n != 2 {
			t.Errorf("DeleteRepairSegmentsForRun = %d, %v", n, err)
		}
	})
}

// AddRepairSegments gives each builder the run id and a new time UUID, in order.
func TestRepairSegmentDAO_addRepairSegments(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newSegEnv(t, db)
		other := core.NewTimeUUID()
		bs := []core.RepairSegmentBuilder{
			core.NewRepairSegmentBuilder(tokenSegment(t, nil, big.NewInt(0), big.NewInt(1)), e.unitID).WithID(other),
			core.NewRepairSegmentBuilder(tokenSegment(t, nil, big.NewInt(1), big.NewInt(2)), e.unitID),
		}
		if err := e.segs.AddRepairSegments(ctx, bs, e.runID); err != nil {
			t.Fatal(err)
		}
		all, err := e.segs.GetRepairSegmentsForRun(ctx, e.runID)
		if err != nil || len(all) != 2 {
			t.Fatalf("segments = %d, %v", len(all), err)
		}
		for i, s := range all {
			if s.ID == other || s.ID.IsZero() || s.RunID != e.runID {
				t.Errorf("segment %d: id %v run %v", i, s.ID, s.RunID)
			}
		}
		if all[0].ID.Compare(all[1].ID) >= 0 || all[0].StartToken().Int64() != 0 {
			t.Errorf("order: %v", segmentIDs(all))
		}
	})
}

// Decision 2: Java ignores runId in getRepairSegment and the conditional update.
func TestRepairSegmentDAO_runIDIgnored(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newSegEnv(t, db)
		s := e.add(t, e.builder(t, 0, 10, nil, core.SegmentStateNotStarted))
		other := core.NewTimeUUID()
		got, ok, err := e.segs.GetRepairSegment(ctx, other, s.ID)
		if err != nil || !ok || got.ID != s.ID {
			t.Errorf("GetRepairSegment(other run) = %v, %v, %v", got.ID, ok, err)
		}
		if ok, err := e.segs.UpdateRepairSegmentStateConditional(ctx, other, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted); err != nil || !ok {
			t.Errorf("conditional update (other run) = %v, %v", ok, err)
		}
	})
}

func TestRepairSegmentDAO_updateMissingReturnsFalse(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSegEnv(t, db)
		s := mustBuildSegment(t, e.builder(t, 0, 10, nil, core.SegmentStateNotStarted))
		if ok, err := e.segs.UpdateRepairSegment(context.Background(), s); err != nil || ok {
			t.Errorf("UpdateRepairSegment(missing) = %v, %v", ok, err)
		}
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_segment"); n != 0 {
			t.Errorf("rows = %d, want 0", n)
		}
	})
}

// The conditional update logs Java's Debug messages.
func TestRepairSegmentDAO_conditionalUpdateLogs(t *testing.T) {
	var buf bytes.Buffer
	loggingtest.Capture(t, slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	db := openT(t, "")
	e := newSegEnv(t, db)
	s := e.add(t, e.builder(t, 0, 10, nil, core.SegmentStateNotStarted))
	e.conditional(t, s.ID, core.SegmentStateDone, core.SegmentStateRunning)
	e.conditional(t, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted)
	for _, want := range []string{
		"Segment " + s.ID.String() + " state mismatch: expected RUNNING, found NOT_STARTED",
		"Successfully updated segment " + s.ID.String() + " from NOT_STARTED to RUNNING",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log lacks %q:\n%s", want, buf.String())
		}
	}
}

// segmentBuilder returns a builder for a segment of unitID in the given state.
func segmentBuilder(t *testing.T, unitID core.UUID, state core.SegmentState) core.RepairSegmentBuilder {
	t.Helper()
	seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(10))).Build()
	if err != nil {
		t.Fatal(err)
	}
	b := core.NewRepairSegmentBuilder(seg, unitID).WithState(state)
	if state != core.SegmentStateNotStarted {
		b = b.WithStartTime(fixedNow.Add(-time.Minute))
	}
	if state == core.SegmentStateDone {
		b = b.WithEndTime(fixedNow)
	}
	return b
}

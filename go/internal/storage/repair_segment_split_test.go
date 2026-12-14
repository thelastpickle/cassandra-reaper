package storage

// The DAO-only tests of RepairRunnerSegmentSplittingTest (plan decision 4). RGO-29 ports the rest
// of that class and skips these.

import (
	"context"
	"math/big"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// splitEnv is RepairRunnerSegmentSplittingTest.setUp, without the RepairRunner (RGO-29).
type splitEnv struct {
	db          *DB
	segs        *SQLRepairSegmentDAO
	runs        *SQLRepairRunDAO
	clusterName string
	unitID      core.UUID
}

func randomAlphabetic(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.IntN(len(letters))]
	}
	return string(b)
}

func newSplitEnv(t *testing.T, db *DB) splitEnv {
	t.Helper()
	clusters, _ := newClusterDAOT(db)
	c := activeCluster(t, "test_"+randomAlphabetic(12), "127.0.0.1")
	mustAddCluster(t, clusters, c)
	name := core.ToSymbolicName(c.Name)
	units := NewRepairUnitDAO(db)
	unit := mustAddUnit(t, units, core.NewRepairUnitBuilder().
		WithClusterName(name).
		WithKeyspaceName("test_keyspace").
		WithColumnFamilies([]string{"table1"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithNodes([]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}).
		WithDatacenters(nil).
		WithBlacklistedTables(nil).
		WithRepairThreadCount(1).
		WithTimeout(30))
	segs := NewRepairSegmentDAO(db, fakeLocks{})
	e := splitEnv{db: db, segs: segs, runs: NewRepairRunDAO(db, units, segs), clusterName: name, unitID: unit.ID}
	e.addRun(t, 1) // Java's bootstrap run for the RepairRunner
	return e
}

func (e splitEnv) addRun(t *testing.T, segmentCount int) core.UUID {
	t.Helper()
	run, err := e.runs.AddRepairRun(context.Background(), core.NewRepairRunBuilder(e.clusterName, e.unitID).
		WithIntensity(0.5).
		WithSegmentCount(segmentCount).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	return run.ID
}

// createRepairRun is the Java helper of the same name.
func (e splitEnv) createRepairRun(t *testing.T) core.UUID { return e.addRun(t, 10) }

func (e splitEnv) rangeBuilder(t *testing.T, start, end int64, state core.SegmentState) core.RepairSegmentBuilder {
	t.Helper()
	return core.NewRepairSegmentBuilder(tokenSegment(t, nil, big.NewInt(start), big.NewInt(end)), e.unitID).WithState(state)
}

func (e splitEnv) addSegments(t *testing.T, runID core.UUID, bs ...core.RepairSegmentBuilder) {
	t.Helper()
	if err := e.segs.AddRepairSegments(context.Background(), bs, runID); err != nil {
		t.Fatal(err)
	}
}

func (e splitEnv) byTokenRange(t *testing.T, runID core.UUID, start, end int64) (core.RepairSegment, bool) {
	t.Helper()
	s, ok, err := e.segs.GetRepairSegmentByTokenRange(context.Background(), runID, e.unitID, big.NewInt(start), big.NewInt(end))
	if err != nil {
		t.Fatal(err)
	}
	return s, ok
}

func (e splitEnv) state(t *testing.T, runID, id core.UUID) core.SegmentState {
	t.Helper()
	s, ok, err := e.segs.GetRepairSegment(context.Background(), runID, id)
	if err != nil || !ok {
		t.Fatalf("segment should still exist: %v, %v", ok, err)
	}
	return s.State
}

func (e splitEnv) conditional(t *testing.T, runID, id core.UUID, newState, expected core.SegmentState) bool {
	t.Helper()
	ok, err := e.segs.UpdateRepairSegmentStateConditional(context.Background(), runID, id, newState, expected)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestRepairRunnerSegmentSplitting_testDaoFindsByTokenRange(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID, e.rangeBuilder(t, 1, 10, core.SegmentStateNotStarted).WithRunID(runID))
		found, ok := e.byTokenRange(t, runID, 1, 10)
		if !ok {
			t.Fatal("segment should be found by token range")
		}
		if found.StartToken().Cmp(big.NewInt(1)) != 0 || found.EndToken().Cmp(big.NewInt(10)) != 0 {
			t.Errorf("tokens = %v, %v; want 1, 10", found.StartToken(), found.EndToken())
		}
	})
}

func TestRepairRunnerSegmentSplitting_testDaoReturnsEmptyForNonExistentSegment(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		if _, ok := e.byTokenRange(t, runID, 999, 1000); ok {
			t.Error("non-existent segment should not be found")
		}
	})
}

func TestRepairRunnerSegmentSplitting_testDaoConditionalUpdateSucceedsWhenStateMatches(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID, e.rangeBuilder(t, 1, 10, core.SegmentStateNotStarted).WithRunID(runID))
		created, ok := e.byTokenRange(t, runID, 1, 10)
		if !ok {
			t.Fatal("segment should exist")
		}
		if !e.conditional(t, runID, created.ID, core.SegmentStateRunning, core.SegmentStateNotStarted) {
			t.Fatal("conditional update should succeed when state matches")
		}
		if got := e.state(t, runID, created.ID); got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

func TestRepairRunnerSegmentSplitting_testDaoConditionalUpdateFailsWhenStateDoesNotMatch(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID, e.rangeBuilder(t, 1, 10, core.SegmentStateNotStarted).WithRunID(runID))
		created, ok := e.byTokenRange(t, runID, 1, 10)
		if !ok {
			t.Fatal("segment should exist")
		}
		if e.conditional(t, runID, created.ID, core.SegmentStateRunning, core.SegmentStateRunning) {
			t.Fatal("conditional update should fail when state doesn't match")
		}
		if got := e.state(t, runID, created.ID); got != core.SegmentStateNotStarted {
			t.Errorf("state = %v, want NOT_STARTED", got)
		}
	})
}

func TestRepairRunnerSegmentSplitting_testAddRepairSegments_IsAppendOnly(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		b := e.rangeBuilder(t, 1, 10, core.SegmentStateNotStarted).WithRunID(runID)
		e.addSegments(t, runID, b)
		if _, ok := e.byTokenRange(t, runID, 1, 10); !ok {
			t.Fatal("segment must be findable after first insert")
		}
		e.addSegments(t, runID, b)
		if _, ok := e.byTokenRange(t, runID, 1, 10); !ok {
			t.Fatal("segment must still be findable after second insert")
		}
		// Not asserted in Java, but the contract its comment states: two rows.
		if n, err := e.segs.GetSegmentAmountForRepairRun(context.Background(), runID); err != nil || n != 2 {
			t.Errorf("segments = %d, %v; want 2", n, err)
		}
	})
}

func TestRepairRunnerSegmentSplitting_testBatchSegmentCreation(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID,
			e.rangeBuilder(t, 1, 4, core.SegmentStateNotStarted),
			e.rangeBuilder(t, 4, 7, core.SegmentStateNotStarted),
			e.rangeBuilder(t, 7, 10, core.SegmentStateNotStarted))
		for i, r := range [][2]int64{{1, 4}, {4, 7}, {7, 10}} {
			if _, ok := e.byTokenRange(t, runID, r[0], r[1]); !ok {
				t.Errorf("segment %d (%d, %d] should exist", i+1, r[0], r[1])
			}
		}
	})
}

func TestRepairRunnerSegmentSplitting_testConditionalUpdateToDone_Success(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID, e.rangeBuilder(t, 1, 10, core.SegmentStateNotStarted).WithRunID(runID))
		created, ok := e.byTokenRange(t, runID, 1, 10)
		if !ok {
			t.Fatal("segment should exist")
		}
		if !e.conditional(t, runID, created.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("conditional update to DONE should succeed")
		}
		if got := e.state(t, runID, created.ID); got != core.SegmentStateDone {
			t.Errorf("state = %v, want DONE", got)
		}
	})
}

func TestRepairRunnerSegmentSplitting_testConditionalUpdateToDone_FailsWhenStateChanged(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newSplitEnv(t, db)
		runID := e.createRepairRun(t)
		e.addSegments(t, runID, e.rangeBuilder(t, 1, 10, core.SegmentStateRunning).WithRunID(runID).WithStartTime(time.Now()))
		created, ok := e.byTokenRange(t, runID, 1, 10)
		if !ok {
			t.Fatal("segment should exist")
		}
		if e.conditional(t, runID, created.ID, core.SegmentStateDone, core.SegmentStateNotStarted) {
			t.Fatal("conditional update should fail when state doesn't match")
		}
		if got := e.state(t, runID, created.ID); got != core.SegmentStateRunning {
			t.Errorf("state = %v, want RUNNING", got)
		}
	})
}

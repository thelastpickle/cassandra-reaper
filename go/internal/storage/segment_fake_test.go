package storage

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// fakeSegments is a runSegmentStore backed by raw SQL on repair_segment, standing in for the
// segment DAO of RGO-10. Like the real one it never takes db.mu: the run DAO calls it while
// holding the lock, so a fake that locked would deadlock the tests.
type fakeSegments struct {
	db *DB
}

var _ runSegmentStore = (*fakeSegments)(nil)

func (f *fakeSegments) AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error {
	for _, b := range segments {
		s, err := b.WithRunID(runID).WithID(core.NewTimeUUID()).Build()
		if err != nil {
			return err
		}
		if _, err := f.db.SQL.ExecContext(ctx,
			"INSERT INTO repair_segment (id, run_id, repair_unit_id, start_token, end_token, state, fail_count) "+
				"VALUES (?, ?, ?, ?, ?, ?, ?)",
			uuidToBlob(s.ID), uuidToBlob(s.RunID), uuidToBlob(s.RepairUnitID),
			s.StartToken().String(), s.EndToken().String(), s.State.String(), int64(s.FailCount)); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeSegments) count(ctx context.Context, q string, args ...any) (int, error) {
	var n int
	err := f.db.SQL.QueryRowContext(ctx, q, args...).Scan(&n)
	return n, err
}

func (f *fakeSegments) GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error) {
	return f.count(ctx, "SELECT COUNT(*) FROM repair_segment WHERE run_id = ?", uuidToBlob(runID))
}

func (f *fakeSegments) GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error) {
	return f.count(ctx, "SELECT COUNT(*) FROM repair_segment WHERE run_id = ? AND state = ?", uuidToBlob(runID), state.String())
}

func (f *fakeSegments) DeleteRepairSegmentsForRun(ctx context.Context, runID core.UUID) (int, error) {
	res, err := f.db.SQL.ExecContext(ctx, "DELETE FROM repair_segment WHERE run_id = ?", uuidToBlob(runID))
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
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

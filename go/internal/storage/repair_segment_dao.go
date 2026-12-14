package storage

// Java member                                              | Go member                                          | Notes
// IRepairSegmentDao                                        | RepairSegmentDAO                                   | Same methods; ctx first. Optional becomes (segment, found, err).
// MemoryRepairSegmentDao(storage)                          | NewRepairSegmentDAO(db, locks)                     | Replica locks (RGO-11) come through lockedNodesSource. A now field stands in for DateTime.now().
// MemoryRepairSegmentDao.deleteRepairSegmentsForRun        | SQLRepairSegmentDAO.DeleteRepairSegmentsForRun     | Returns the number of rows deleted.
// MemoryRepairSegmentDao.addRepairSegments                 | SQLRepairSegmentDAO.AddRepairSegments              | Each builder gets runID and a new time UUID, inserted in order (INSERT OR REPLACE). Append-only.
// MemoryRepairSegmentDao.addRepairSegmentWithId            | SQLRepairSegmentDAO.AddRepairSegmentWithID         | Inserts the segment as given.
// MemoryRepairSegmentDao.updateRepairSegment               | SQLRepairSegmentDAO.UpdateRepairSegment            | Missing segment: false. Writes state, coordinator_host, start_time, end_time and fail_count only.
// MemoryRepairSegmentDao.updateRepairSegmentUnsafe         | SQLRepairSegmentDAO.UpdateRepairSegmentUnsafe      | Same as UpdateRepairSegment, as in Java Memory.
// MemoryRepairSegmentDao.getRepairSegment                  | SQLRepairSegmentDAO.GetRepairSegment               | runID is ignored, as in Java (plan decision 2).
// MemoryRepairSegmentDao.getRepairSegmentsForRun           | SQLRepairSegmentDAO.GetRepairSegmentsForRun        | Table order.
// MemoryRepairSegmentDao.getNextFreeSegments               | SQLRepairSegmentDAO.GetNextFreeSegments            | NOT_STARTED rows whose replicas hold no locked node. Node = key[:index(key, runID)]; a key without the run id is an error (Java StringIndexOutOfBoundsException).
// MemoryRepairSegmentDao.getSegmentsWithState              | SQLRepairSegmentDAO.GetSegmentsWithState           | Table order.
// MemoryRepairSegmentDao.getSegmentAmountForRepairRun      | SQLRepairSegmentDAO.GetSegmentAmountForRepairRun   |
// MemoryRepairSegmentDao.getSegmentAmountForRepairRunWithState | SQLRepairSegmentDAO.GetSegmentAmountForRepairRunWithState |
// MemoryRepairSegmentDao.getRepairSegmentByTokenRange      | SQLRepairSegmentDAO.GetRepairSegmentByTokenRange   | First row of the run with the same unit and the same base start and end tokens (big.Int Cmp).
// MemoryRepairSegmentDao.updateRepairSegmentStateConditional | SQLRepairSegmentDAO.UpdateRepairSegmentStateConditional | Holds db.mu (Java synchronized (connection)). runID ignored (plan decision 2). Three SQL variants, Java's bindings.
// MemoryRepairSegmentDao.insertSegment                     | insertSegment                                      | coordinator_host "" and a zero host_id are written as NULL; replicas "{}" when empty.
// MemoryRepairSegmentDao.mapRowToRepairSegment             | scanRepairSegment                                  | token_ranges NULL or empty: legacy single range from start_token/end_token.
//
// Locking: only UpdateRepairSegmentStateConditional takes db.mu, as only it synchronizes on the
// connection in Java. The run DAO calls the other methods while holding db.mu, so they must never
// take it.

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairSegmentDAO is IRepairSegmentDao.
type RepairSegmentDAO interface {
	UpdateRepairSegment(ctx context.Context, s core.RepairSegment) (bool, error)
	// UpdateRepairSegmentUnsafe is the same as UpdateRepairSegment, as in Java Memory.
	UpdateRepairSegmentUnsafe(ctx context.Context, s core.RepairSegment) (bool, error)
	GetRepairSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, bool, error)
	GetRepairSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error)
	GetNextFreeSegments(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error)
	GetSegmentsWithState(ctx context.Context, runID core.UUID, state core.SegmentState) ([]core.RepairSegment, error)
	GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error)
	GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error)
	AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error
	GetRepairSegmentByTokenRange(ctx context.Context, runID, unitID core.UUID, start, end *big.Int) (core.RepairSegment, bool, error)
	UpdateRepairSegmentStateConditional(ctx context.Context, runID, segmentID core.UUID, newState, expected core.SegmentState) (bool, error)
}

// lockedNodesSource returns the replica lock keys held for runID, in Java's format
// replica + runID.String(). RGO-11's Storage implements it. It must not take db.mu.
type lockedNodesSource interface {
	GetLockedNodesForRun(runID core.UUID) []string
}

// SQLRepairSegmentDAO is MemoryRepairSegmentDao.
type SQLRepairSegmentDAO struct {
	db    *DB
	locks lockedNodesSource
	now   func() time.Time // Java: DateTime.now()
}

var (
	_ RepairSegmentDAO = (*SQLRepairSegmentDAO)(nil)
	_ runSegmentStore  = (*SQLRepairSegmentDAO)(nil)
)

// NewRepairSegmentDAO returns the repair segment DAO on db, reading replica locks from locks.
func NewRepairSegmentDAO(db *DB, locks lockedNodesSource) *SQLRepairSegmentDAO {
	return &SQLRepairSegmentDAO{db: db, locks: locks, now: time.Now}
}

const (
	insertSegmentSQL = "INSERT OR REPLACE INTO repair_segment (id, run_id, repair_unit_id, start_token, " +
		"end_token, token_ranges, state, coordinator_host, start_time, end_time, " +
		"fail_count, replicas, host_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	getSegmentByIDSQL         = "SELECT * FROM repair_segment WHERE id = ?"
	getSegmentsByRunIDSQL     = "SELECT * FROM repair_segment WHERE run_id = ?"
	getSegmentsWithStateSQL   = "SELECT * FROM repair_segment WHERE run_id = ? AND state = ?"
	deleteSegmentsByRunIDSQL  = "DELETE FROM repair_segment WHERE run_id = ?"
	countSegmentsByRunIDSQL   = "SELECT COUNT(*) FROM repair_segment WHERE run_id = ?"
	countSegmentsWithStateSQL = "SELECT COUNT(*) FROM repair_segment WHERE run_id = ? AND state = ?"
	updateSegmentSQL          = "UPDATE repair_segment SET state = ?, coordinator_host = ?, start_time = ?, " +
		"end_time = ?, fail_count = ? WHERE id = ?"
	conditionalDoneSQL = "UPDATE repair_segment SET state = ?, start_time = ?, end_time = ? " +
		"WHERE id = ? AND state = ?"
	conditionalRunningSQL = "UPDATE repair_segment SET state = ?, start_time = ? " + "WHERE id = ? AND state = ?"
	conditionalDefaultSQL = "UPDATE repair_segment SET state = ? WHERE id = ? AND state = ?"
)

// DeleteRepairSegmentsForRun deletes the run's segments and returns how many were deleted.
//
// Java: MemoryRepairSegmentDao.deleteRepairSegmentsForRun
func (d *SQLRepairSegmentDAO) DeleteRepairSegmentsForRun(ctx context.Context, runID core.UUID) (int, error) {
	const msg = "Failed to delete repair segments for run"
	res, err := d.db.SQL.ExecContext(ctx, deleteSegmentsByRunIDSQL, uuidToBlob(runID))
	if err != nil {
		return 0, sqlError(msg, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, sqlError(msg, err)
	}
	return int(n), nil
}

// AddRepairSegments builds each segment with runID and a new time UUID and inserts it, in order.
//
// Java: MemoryRepairSegmentDao.addRepairSegments
func (d *SQLRepairSegmentDAO) AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error {
	for _, b := range segments {
		s, err := b.WithRunID(runID).WithID(core.NewTimeUUID()).Build()
		if err != nil {
			return err
		}
		if err := d.insertSegment(ctx, s); err != nil {
			return sqlError("Failed to add repair segments for run", err)
		}
	}
	return nil
}

// AddRepairSegmentWithID inserts s with its own id (for tests and migration).
//
// Java: MemoryRepairSegmentDao.addRepairSegmentWithId
func (d *SQLRepairSegmentDAO) AddRepairSegmentWithID(ctx context.Context, s core.RepairSegment) error {
	if err := d.insertSegment(ctx, s); err != nil {
		return sqlError("Failed to add repair segment", err)
	}
	return nil
}

// UpdateRepairSegment writes s's state, coordinator host, times and fail count over the row with
// its id. It returns false, writing nothing, when there is no such row.
//
// Java: MemoryRepairSegmentDao.updateRepairSegment
func (d *SQLRepairSegmentDAO) UpdateRepairSegment(ctx context.Context, s core.RepairSegment) (bool, error) {
	if _, ok, err := d.GetRepairSegment(ctx, s.RunID, s.ID); err != nil || !ok {
		return false, err
	}
	const msg = "Failed to update repair segment"
	res, err := d.db.SQL.ExecContext(ctx, updateSegmentSQL,
		s.State.String(),
		nullIfEmpty(s.CoordinatorHost),
		timeToMillis(s.StartTime),
		timeToMillis(s.EndTime),
		int64(s.FailCount),
		uuidToBlob(s.ID),
	)
	if err != nil {
		return false, sqlError(msg, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, sqlError(msg, err)
	}
	return n > 0, nil
}

// UpdateRepairSegmentUnsafe is UpdateRepairSegment.
//
// Java: MemoryRepairSegmentDao.updateRepairSegmentUnsafe
func (d *SQLRepairSegmentDAO) UpdateRepairSegmentUnsafe(ctx context.Context, s core.RepairSegment) (bool, error) {
	// For memory storage, unsafe update is the same as regular update
	return d.UpdateRepairSegment(ctx, s)
}

// GetRepairSegment returns the segment with segmentID, and whether it exists. runID is ignored,
// as in Java.
//
// Java: MemoryRepairSegmentDao.getRepairSegment
func (d *SQLRepairSegmentDAO) GetRepairSegment(ctx context.Context, _ core.UUID, segmentID core.UUID) (core.RepairSegment, bool, error) {
	segs, err := d.querySegments(ctx, "Failed to get repair segment", getSegmentByIDSQL, uuidToBlob(segmentID))
	if err != nil || len(segs) == 0 {
		return core.RepairSegment{}, false, err
	}
	return segs[0], true, nil
}

// GetRepairSegmentsForRun returns the run's segments, in table order.
//
// Java: MemoryRepairSegmentDao.getRepairSegmentsForRun
func (d *SQLRepairSegmentDAO) GetRepairSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error) {
	return d.querySegments(ctx, "Failed to get repair segments for run", getSegmentsByRunIDSQL, uuidToBlob(runID))
}

// GetNextFreeSegments returns the run's NOT_STARTED segments, in table order, without those that
// have a replica locked for the run.
//
// Java: MemoryRepairSegmentDao.getNextFreeSegments
func (d *SQLRepairSegmentDAO) GetNextFreeSegments(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error) {
	// Get all NOT_STARTED segments
	segments, err := d.GetSegmentsWithState(ctx, runID, core.SegmentStateNotStarted)
	if err != nil {
		return nil, err
	}
	// Get locked nodes for this run
	run := runID.String()
	lockedNodes := map[string]bool{}
	for _, key := range d.locks.GetLockedNodesForRun(runID) {
		i := strings.Index(key, run)
		if i < 0 {
			return nil, fmt.Errorf("lock key %q does not contain run id %s", key, run)
		}
		lockedNodes[key[:i]] = true
	}
	// Filter out segments which have a node that is locked by another segment in this run
	// We only allow one segment per node per run.
	free := []core.RepairSegment{}
	for _, s := range segments {
		disjoint := true
		for replica := range s.Replicas {
			if lockedNodes[replica] {
				disjoint = false
				break
			}
		}
		if disjoint {
			free = append(free, s)
		}
	}
	return free, nil
}

// GetSegmentsWithState returns the run's segments in state, in table order.
//
// Java: MemoryRepairSegmentDao.getSegmentsWithState
func (d *SQLRepairSegmentDAO) GetSegmentsWithState(ctx context.Context, runID core.UUID, state core.SegmentState) ([]core.RepairSegment, error) {
	return d.querySegments(ctx, "Failed to get segments with state", getSegmentsWithStateSQL, uuidToBlob(runID), state.String())
}

// GetSegmentAmountForRepairRun counts the run's segments.
//
// Java: MemoryRepairSegmentDao.getSegmentAmountForRepairRun
func (d *SQLRepairSegmentDAO) GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error) {
	return d.count(ctx, "Failed to count segments", countSegmentsByRunIDSQL, uuidToBlob(runID))
}

// GetSegmentAmountForRepairRunWithState counts the run's segments in state.
//
// Java: MemoryRepairSegmentDao.getSegmentAmountForRepairRunWithState
func (d *SQLRepairSegmentDAO) GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error) {
	return d.count(ctx, "Failed to count segments with state", countSegmentsWithStateSQL, uuidToBlob(runID), state.String())
}

func (d *SQLRepairSegmentDAO) count(ctx context.Context, javaMsg, query string, args ...any) (int, error) {
	var n int
	if err := d.db.SQL.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return 0, sqlError(javaMsg, err)
	}
	return n, nil
}

// GetRepairSegmentByTokenRange returns the first of the run's segments with unitID and the base
// range (start, end], and whether there is one.
//
// Java: MemoryRepairSegmentDao.getRepairSegmentByTokenRange
func (d *SQLRepairSegmentDAO) GetRepairSegmentByTokenRange(ctx context.Context, runID, unitID core.UUID, start, end *big.Int) (core.RepairSegment, bool, error) {
	// Use existing method to get all segments for the run, then filter by token range
	segments, err := d.GetRepairSegmentsForRun(ctx, runID)
	if err != nil {
		return core.RepairSegment{}, false, sqlError("Database error while retrieving segment by token range", err)
	}
	for _, s := range segments {
		if s.RepairUnitID == unitID && s.StartToken().Cmp(start) == 0 && s.EndToken().Cmp(end) == 0 {
			return s, true, nil
		}
	}
	return core.RepairSegment{}, false, nil
}

// UpdateRepairSegmentStateConditional sets the segment's state to newState if it is currently
// expected, and reports whether it did. DONE also sets each missing start and end time to now;
// RUNNING sets a missing start time to now. runID is ignored, as in Java.
//
// Java: MemoryRepairSegmentDao.updateRepairSegmentStateConditional
func (d *SQLRepairSegmentDAO) UpdateRepairSegmentStateConditional(ctx context.Context, _ core.UUID, segmentID core.UUID, newState, expected core.SegmentState) (bool, error) {
	// Synchronize on the shared connection: the check-then-update sequence must be atomic.
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	ok, err := d.conditionalUpdate(ctx, segmentID, newState, expected)
	if err != nil {
		slog.Default().Error(fmt.Sprintf("Failed to conditionally update segment %s from %s to %s", segmentID, expected, newState),
			"error", err)
		return false, sqlError("Database error during conditional segment update", err)
	}
	return ok, nil
}

func (d *SQLRepairSegmentDAO) conditionalUpdate(ctx context.Context, segmentID core.UUID, newState, expected core.SegmentState) (bool, error) {
	log := slog.Default()
	// Java: getCurrentSegmentForUpdate
	segs, err := d.querySegments(ctx, "Failed to get repair segment", getSegmentByIDSQL, uuidToBlob(segmentID))
	if err != nil {
		return false, err
	}
	if len(segs) == 0 {
		log.Debug(fmt.Sprintf("Segment %s not found for conditional update", segmentID))
		return false, nil
	}
	current := segs[0]
	// Java: validateExpectedState
	if current.State != expected {
		log.Debug(fmt.Sprintf("Segment %s state mismatch: expected %s, found %s", segmentID, expected, current.State))
		return false, nil
	}
	// Java: executeConditionalUpdate, buildUpdateSql, bindUpdateParameters
	nowMillis := d.now().UnixMilli()
	startTime := nowMillis
	if current.HasStartTime() {
		startTime = current.StartTime.UnixMilli()
	}
	var res sql.Result
	switch newState {
	case core.SegmentStateDone:
		endTime := nowMillis
		if current.HasEndTime() {
			endTime = current.EndTime.UnixMilli()
		}
		res, err = d.db.SQL.ExecContext(ctx, conditionalDoneSQL,
			newState.String(), startTime, endTime, uuidToBlob(segmentID), expected.String())
	case core.SegmentStateRunning:
		res, err = d.db.SQL.ExecContext(ctx, conditionalRunningSQL,
			newState.String(), startTime, uuidToBlob(segmentID), expected.String())
	default:
		res, err = d.db.SQL.ExecContext(ctx, conditionalDefaultSQL,
			newState.String(), uuidToBlob(segmentID), expected.String())
	}
	if err != nil {
		return false, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	success := rows > 0
	// Java: logUpdateResult
	if success {
		log.Debug(fmt.Sprintf("Successfully updated segment %s from %s to %s", segmentID, expected, newState))
	} else {
		log.Debug(fmt.Sprintf("Failed to update segment %s - state changed concurrently", segmentID))
	}
	return success, nil
}

// insertSegment writes s with INSERT OR REPLACE.
//
// Java: MemoryRepairSegmentDao.insertSegment
func (d *SQLRepairSegmentDAO) insertSegment(ctx context.Context, s core.RepairSegment) error {
	_, err := d.db.SQL.ExecContext(ctx, insertSegmentSQL,
		uuidToBlob(s.ID),
		uuidToBlob(s.RunID),
		uuidToBlob(s.RepairUnitID),
		s.StartToken().String(),
		s.EndToken().String(),
		core.WriteTokenRangesTxt(s.TokenRange.TokenRanges),
		s.State.String(),
		nullIfEmpty(s.CoordinatorHost),
		timeToMillis(s.StartTime),
		timeToMillis(s.EndTime),
		int64(s.FailCount),
		jsonStringMap(s.Replicas),
		uuidToBlob(s.HostID),
	)
	return err
}

// nullIfEmpty is the NULL Java writes for a null string, which Go holds as "".
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// querySegments runs a SELECT * FROM repair_segment query and reads every row.
func (d *SQLRepairSegmentDAO) querySegments(ctx context.Context, javaMsg, query string, args ...any) ([]core.RepairSegment, error) {
	rows, err := d.db.SQL.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, sqlError(javaMsg, err)
	}
	defer rows.Close()
	segs := []core.RepairSegment{}
	for rows.Next() {
		s, err := scanRepairSegment(rows)
		if err != nil {
			return nil, sqlError(javaMsg, err)
		}
		segs = append(segs, s)
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError(javaMsg, err)
	}
	return segs, nil
}

// scanRepairSegment reads a SELECT * row, in the column order of 001_init_schema.sql.
//
// Java: MemoryRepairSegmentDao.mapRowToRepairSegment
func scanRepairSegment(rows *sql.Rows) (core.RepairSegment, error) {
	var (
		id, runID, unitID, hostID        []byte
		startTok, endTok, tokenRanges    sql.NullString
		state, coordinator, replicasText sql.NullString
		start, end                       any
		failCount                        sql.NullInt64
	)
	if err := rows.Scan(&id, &runID, &unitID, &startTok, &endTok, &tokenRanges, &state, &coordinator,
		&start, &end, &failCount, &replicasText, &hostID); err != nil {
		return core.RepairSegment{}, err
	}
	startToken, ok := new(big.Int).SetString(startTok.String, 10)
	if !ok {
		return core.RepairSegment{}, fmt.Errorf("invalid start_token %q", startTok.String)
	}
	endToken, ok := new(big.Int).SetString(endTok.String, 10)
	if !ok {
		return core.RepairSegment{}, fmt.Errorf("invalid end_token %q", endTok.String)
	}
	segState, err := core.ParseSegmentState(state.String)
	if err != nil {
		return core.RepairSegment{}, err
	}
	var times [2]time.Time
	for i, v := range []any{start, end} {
		millis, err := toLong(v)
		if err != nil {
			return core.RepairSegment{}, err
		}
		times[i] = millisToTime(millis)
	}
	replicas := parseJSONStringMap(replicasText)

	// Parse the persisted token_ranges list. When non-empty, restore the complete set of ranges.
	// When empty or missing (legacy rows that stored "[]"), fall back to a single range from
	// start_token / end_token.
	var ranges []core.RingRange
	if tokenRanges.Valid {
		if ranges, err = core.ParseRingRangeList(tokenRanges.String); err != nil {
			return core.RepairSegment{}, err
		}
	}
	sb := core.NewSegmentBuilder()
	if len(ranges) > 0 {
		sb = sb.WithTokenRanges(ranges)
	} else {
		// Legacy / backward-compat path: token_ranges column was "[]" or null.
		sb = sb.WithTokenRange(core.NewRingRange(startToken, endToken))
	}
	seg, err := sb.WithReplicas(replicas).Build()
	if err != nil {
		return core.RepairSegment{}, err
	}
	return core.NewRepairSegmentBuilder(seg, blobToUUID(unitID)).
		WithRunID(blobToUUID(runID)).
		WithState(segState).
		WithCoordinatorHost(coordinator.String).
		WithStartTime(times[0]).
		WithEndTime(times[1]).
		WithFailCount(int(failCount.Int64)).
		WithHostID(blobToUUID(hostID)).
		WithID(blobToUUID(id)).
		Build()
}

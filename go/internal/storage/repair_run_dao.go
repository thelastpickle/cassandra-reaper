package storage

// Java member                                          | Go member                                        | Notes
// IRepairRunDao                                        | RepairRunDAO                                     | Same methods; ctx first.
// MemoryRepairRunDao(storage, segmentDao, unitDao)     | NewRepairRunDAO(db, units, segments)             | The segment DAO (RGO-10) is behind runSegmentStore. A now field stands in for DateTime.now().
// MemoryRepairRunDao.addRepairRun                      | SQLRepairRunDAO.AddRepairRun                     | Insert, then segments.AddRepairSegments, under db.mu. No transaction, as in Java.
// MemoryRepairRunDao.updateRepairRun(run)              | SQLRepairRunDAO.UpdateRepairRun                  | Missing id: false, nothing written.
// MemoryRepairRunDao.updateRepairRun(run, Optional)    | SQLRepairRunDAO.UpdateRepairRunKeepingState      | The Memory implementation ignores the flag (plan decision 3): same as UpdateRepairRun.
// (none)                                                | SQLRepairRunDAO.UpdateRepairRunLastEvent         | Deviation (decision 2026-12-16): RepairRunner.updateLastEvent's whole-row write lost a concurrent abort or pause.
// MemoryRepairRunDao.getRepairRun                      | SQLRepairRunDAO.GetRepairRun                     | Optional becomes (run, found, err).
// MemoryRepairRunDao.getRepairRunsForCluster           | SQLRepairRunDAO.GetRepairRunsForCluster          | Cluster name lower-cased (Locale.ROOT). limit <= 0 is Optional.empty(): 1000.
// MemoryRepairRunDao.getRepairRunsForClusterPrioritiseRunning | SQLRepairRunDAO.GetRepairRunsForClusterPrioritiseRunning | Four queries, concatenated, then cut to the limit (<= 0: 1000).
// MemoryRepairRunDao.getRepairRunsForUnit              | SQLRepairRunDAO.GetRepairRunsForUnit             |
// MemoryRepairRunDao.getRepairRunsWithState            | SQLRepairRunDAO.GetRepairRunsWithState           |
// MemoryRepairRunDao.getRepairRunIdsForCluster         | SQLRepairRunDAO.GetRepairRunIDsForCluster        | Deviation (plan decision 2): SQL order (creation_time DESC), no collapsing. Java's TreeSet compared (int)(timestamp difference), an inconsistent order that could merge ids; its only caller, deleteCluster, ignores order.
// MemoryRepairRunDao.deleteRepairRun                   | SQLRepairRunDAO.DeleteRepairRun                  | RUNNING segments: nothing deleted, run returned as is. Otherwise segments then run deleted; returned DELETED (pause time cleared by WithRunState, as Java's runState() does), start kept or now, end now.
// MemoryRepairRunDao.getClusterRunStatuses             | SQLRepairRunDAO.GetClusterRunStatuses            | Raw RepairRunStatusRow; RGO-37 renders RepairRunStatus. limit passed as is (Java Optional.of(limit)). A missing unit is a NotFoundError (Java NPE).
// MemoryRepairRunDao.mapRowToRepairRun                 | scanRepairRun                                    | NULL text reads "", NULL REAL/INTEGER 0, times via toLong then millisToTime.

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairRunDAO is IRepairRunDao.
type RepairRunDAO interface {
	AddRepairRun(ctx context.Context, b core.RepairRunBuilder, segments []core.RepairSegmentBuilder) (core.RepairRun, error)
	UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error)
	// UpdateRepairRunKeepingState is Java's updateRepairRun(run, Optional.of(false)). On Cassandra
	// it leaves the state and the start, end and pause times to whoever writes them meanwhile.
	UpdateRepairRunKeepingState(ctx context.Context, run core.RepairRun) (bool, error)
	// UpdateRepairRunLastEvent writes only the last event of a run that is not terminated.
	UpdateRepairRunLastEvent(ctx context.Context, id core.UUID, lastEvent string) (bool, error)
	GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
	// GetRepairRunsForCluster: limit <= 0 means Java's Optional.empty() (1000).
	GetRepairRunsForCluster(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error)
	// GetRepairRunsForClusterPrioritiseRunning: limit <= 0 means Java's Optional.empty() (1000).
	GetRepairRunsForClusterPrioritiseRunning(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error)
	GetRepairRunsForUnit(ctx context.Context, unitID core.UUID) ([]core.RepairRun, error)
	GetRepairRunsWithState(ctx context.Context, state core.RunState) ([]core.RepairRun, error)
	// GetRepairRunIDsForCluster: limit <= 0 means Java's Optional.empty() (1000).
	GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error)
	DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
	GetClusterRunStatuses(ctx context.Context, clusterName string, limit int) ([]RepairRunStatusRow, error)
}

// runSegmentStore is the part of the repair segment DAO (RGO-10) that the run DAO uses.
//
// The four Java methods are not synchronized, so implementations must not take db.mu: the run
// DAO calls them while holding it.
type runSegmentStore interface {
	// AddRepairSegments builds each segment with runID and a new time UUID and inserts it.
	AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error
	GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error)
	GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error)
	// DeleteRepairSegmentsForRun returns the number of rows deleted.
	DeleteRepairSegmentsForRun(ctx context.Context, runID core.UUID) (int, error)
}

// RepairRunStatusRow is what Java's getClusterRunStatuses reads for one RepairRunStatus; RGO-37
// renders it.
type RepairRunStatusRow struct {
	Run              core.RepairRun
	Unit             core.RepairUnit
	SegmentsRepaired int // DONE segments
	TotalSegments    int
}

// SQLRepairRunDAO is MemoryRepairRunDao.
type SQLRepairRunDAO struct {
	db       *DB
	units    *SQLRepairUnitDAO
	segments runSegmentStore
	now      func() time.Time // Java: DateTime.now()
}

var (
	_ RepairRunDAO    = (*SQLRepairRunDAO)(nil)
	_ clusterRunStore = (*SQLRepairRunDAO)(nil)
)

// NewRepairRunDAO returns the repair run DAO on db.
func NewRepairRunDAO(db *DB, units *SQLRepairUnitDAO, segments runSegmentStore) *SQLRepairRunDAO {
	return &SQLRepairRunDAO{db: db, units: units, segments: segments, now: time.Now}
}

// defaultRunLimit is Java's limit.orElse(1000).
const defaultRunLimit = 1000

const (
	insertRepairRunSQL = "INSERT INTO repair_run (id, cluster_name, repair_unit_id, cause, owner, state, " +
		"creation_time, start_time, end_time, pause_time, intensity, last_event, segment_count, " +
		"repair_parallelism, tables, adaptive_schedule) " +
		"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	updateRepairRunSQL = "UPDATE repair_run SET cluster_name = ?, repair_unit_id = ?, cause = ?, owner = ?, state = ?, " +
		"creation_time = ?, start_time = ?, end_time = ?, pause_time = ?, intensity = ?, " +
		"last_event = ?, segment_count = ?, repair_parallelism = ?, tables = ?, adaptive_schedule = ? " +
		"WHERE id = ?"
	// updateRepairRunLastEventSQL skips terminated runs (core.RunState.IsTerminated).
	updateRepairRunLastEventSQL = "UPDATE repair_run SET last_event = ? " +
		"WHERE id = ? AND state NOT IN ('DONE', 'ERROR', 'ABORTED', 'DELETED')"
	getRepairRunByIDSQL          = "SELECT * FROM repair_run WHERE id = ?"
	getRepairRunsForClusterSQL   = "SELECT * FROM repair_run WHERE cluster_name = ? ORDER BY creation_time DESC LIMIT ?"
	getRepairRunsForUnitSQL      = "SELECT * FROM repair_run WHERE repair_unit_id = ?"
	getRepairRunsWithStateSQL    = "SELECT * FROM repair_run WHERE state = ?"
	deleteRepairRunSQL           = "DELETE FROM repair_run WHERE id = ?"
	getRepairRunsForClusterState = "SELECT * FROM repair_run WHERE cluster_name = ? AND state = ? ORDER BY creation_time DESC"
	getRepairRunsForClusterOther = "SELECT * FROM repair_run WHERE cluster_name = ? AND state NOT IN ('RUNNING', 'PAUSED', 'NOT_STARTED') ORDER BY creation_time DESC"
)

// prioritisedRunStates are the states listed first, in order, by
// GetRepairRunsForClusterPrioritiseRunning.
var prioritisedRunStates = []string{"RUNNING", "PAUSED", "NOT_STARTED"}

func runLimit(limit int) int {
	if limit <= 0 {
		return defaultRunLimit
	}
	return limit
}

// GetClusterRunStatuses returns, for the cluster's latest runs (GetRepairRunsForCluster order),
// the run, its unit and its DONE and total segment counts.
//
// Java: MemoryRepairRunDao.getClusterRunStatuses
func (d *SQLRepairRunDAO) GetClusterRunStatuses(ctx context.Context, clusterName string, limit int) ([]RepairRunStatusRow, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	runs, err := d.getRepairRunsForCluster(ctx, clusterName, limit) // Java: Optional.of(limit)
	if err != nil {
		return nil, err
	}
	statuses := []RepairRunStatusRow{}
	for _, run := range runs {
		unit, err := d.units.getRepairUnit(ctx, run.RepairUnitID)
		if err != nil {
			return nil, err
		}
		segmentsRepaired, err := d.segments.GetSegmentAmountForRepairRunWithState(ctx, run.ID, core.SegmentStateDone)
		if err != nil {
			return nil, err
		}
		totalSegments, err := d.segments.GetSegmentAmountForRepairRun(ctx, run.ID)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, RepairRunStatusRow{
			Run: run, Unit: unit, SegmentsRepaired: segmentsRepaired, TotalSegments: totalSegments,
		})
	}
	return statuses, nil
}

// AddRepairRun builds b with a new time UUID, inserts it, then adds its segments.
//
// Java: MemoryRepairRunDao.addRepairRun
func (d *SQLRepairRunDAO) AddRepairRun(ctx context.Context, b core.RepairRunBuilder, segments []core.RepairSegmentBuilder) (core.RepairRun, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	run, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairRun{}, err
	}
	if _, err := d.db.SQL.ExecContext(ctx, insertRepairRunSQL,
		uuidToBlob(run.ID),
		run.ClusterName,
		uuidToBlob(run.RepairUnitID),
		run.Cause,
		run.Owner,
		run.RunState.String(),
		timeToMillis(run.CreationTime),
		timeToMillis(run.StartTime),
		timeToMillis(run.EndTime),
		timeToMillis(run.PauseTime),
		run.Intensity,
		run.LastEvent,
		int64(run.SegmentCount),
		run.RepairParallelism.String(),
		jsonStrings(run.Tables),
		boolToInt(run.AdaptiveSchedule),
	); err != nil {
		return core.RepairRun{}, sqlError("Failed to add repair run", err)
	}
	if err := d.segments.AddRepairSegments(ctx, segments, run.ID); err != nil {
		return core.RepairRun{}, err
	}
	return run, nil
}

// UpdateRepairRun writes run over the row with its id. It returns false, writing nothing, when
// there is no such row.
//
// Java: MemoryRepairRunDao.updateRepairRun(RepairRun)
func (d *SQLRepairRunDAO) UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	if _, ok, err := d.getRepairRun(ctx, run.ID); err != nil || !ok {
		return false, err
	}
	res, err := d.db.SQL.ExecContext(ctx, updateRepairRunSQL,
		run.ClusterName,
		uuidToBlob(run.RepairUnitID),
		run.Cause,
		run.Owner,
		run.RunState.String(),
		timeToMillis(run.CreationTime),
		timeToMillis(run.StartTime),
		timeToMillis(run.EndTime),
		timeToMillis(run.PauseTime),
		run.Intensity,
		run.LastEvent,
		int64(run.SegmentCount),
		run.RepairParallelism.String(),
		jsonStrings(run.Tables),
		boolToInt(run.AdaptiveSchedule),
		uuidToBlob(run.ID),
	)
	if err != nil {
		return false, sqlError("Failed to update repair run", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, sqlError("Failed to update repair run", err)
	}
	return n > 0, nil
}

// UpdateRepairRunKeepingState is UpdateRepairRun: Java's in-memory storage writes the state too.
//
// Java: MemoryRepairRunDao.updateRepairRun(RepairRun, Optional<Boolean>)
func (d *SQLRepairRunDAO) UpdateRepairRunKeepingState(ctx context.Context, run core.RepairRun) (bool, error) {
	return d.UpdateRepairRun(ctx, run)
}

// UpdateRepairRunLastEvent stores lastEvent on the run with id, unless the run is missing or
// terminated, and reports whether it did. Only last_event is written, so a state change made
// since the caller read the run is kept.
//
// Deviation (decision 2026-12-16): Java's RepairRunner.updateLastEvent reads the run and writes
// the whole row back, which overwrites an abort or pause landing in between.
func (d *SQLRepairRunDAO) UpdateRepairRunLastEvent(ctx context.Context, id core.UUID, lastEvent string) (bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	res, err := d.db.SQL.ExecContext(ctx, updateRepairRunLastEventSQL, lastEvent, uuidToBlob(id))
	if err != nil {
		return false, sqlError("Failed to update repair run", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, sqlError("Failed to update repair run", err)
	}
	return n > 0, nil
}

// GetRepairRun returns the run with id, and whether it exists.
//
// Java: MemoryRepairRunDao.getRepairRun
func (d *SQLRepairRunDAO) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.getRepairRun(ctx, id)
}

// getRepairRun is GetRepairRun without the lock. The caller holds db.mu.
func (d *SQLRepairRunDAO) getRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	runs, err := d.queryRuns(ctx, "Failed to get repair run", getRepairRunByIDSQL, uuidToBlob(id))
	if err != nil || len(runs) == 0 {
		return core.RepairRun{}, false, err
	}
	return runs[0], true, nil
}

// GetRepairRunsForCluster returns the cluster's runs, newest creation time first, at most limit
// (<= 0: 1000). The cluster name is matched lower-cased.
//
// Java: MemoryRepairRunDao.getRepairRunsForCluster
func (d *SQLRepairRunDAO) GetRepairRunsForCluster(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.getRepairRunsForCluster(ctx, clusterName, runLimit(limit))
}

// getRepairRunsForCluster runs the query with sqlLimit as given. The caller holds db.mu.
func (d *SQLRepairRunDAO) getRepairRunsForCluster(ctx context.Context, clusterName string, sqlLimit int) ([]core.RepairRun, error) {
	// Normalize cluster name to lowercase for case-insensitive matching
	return d.queryRuns(ctx, "Failed to get repair runs for cluster", getRepairRunsForClusterSQL,
		strings.ToLower(clusterName), int64(sqlLimit))
}

// GetRepairRunsForClusterPrioritiseRunning returns the cluster's RUNNING, then PAUSED, then
// NOT_STARTED, then other runs, each group newest creation time first, cut to limit (<= 0: 1000).
//
// Java: MemoryRepairRunDao.getRepairRunsForClusterPrioritiseRunning
func (d *SQLRepairRunDAO) GetRepairRunsForClusterPrioritiseRunning(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	const msg = "Failed to get repair runs for cluster prioritized"
	name := strings.ToLower(clusterName)
	found := []core.RepairRun{}
	// Query for priority states first (RUNNING, PAUSED, NOT_STARTED)
	for _, state := range prioritisedRunStates {
		runs, err := d.queryRuns(ctx, msg, getRepairRunsForClusterState, name, state)
		if err != nil {
			return nil, err
		}
		found = append(found, runs...)
	}
	// Then get all other states
	runs, err := d.queryRuns(ctx, msg, getRepairRunsForClusterOther, name)
	if err != nil {
		return nil, err
	}
	found = append(found, runs...)
	return found[:min(len(found), runLimit(limit))], nil
}

// GetRepairRunsForUnit returns the unit's runs, in table order.
//
// Java: MemoryRepairRunDao.getRepairRunsForUnit
func (d *SQLRepairRunDAO) GetRepairRunsForUnit(ctx context.Context, unitID core.UUID) ([]core.RepairRun, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.queryRuns(ctx, "Failed to get repair runs for unit", getRepairRunsForUnitSQL, uuidToBlob(unitID))
}

// GetRepairRunsWithState returns the runs in state, in table order.
//
// Java: MemoryRepairRunDao.getRepairRunsWithState
func (d *SQLRepairRunDAO) GetRepairRunsWithState(ctx context.Context, state core.RunState) ([]core.RepairRun, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.queryRuns(ctx, "Failed to get repair runs with state", getRepairRunsWithStateSQL, state.String())
}

// DeleteRepairRun deletes the run and its segments unless a segment is RUNNING, and returns the
// run: as stored when nothing was deleted, otherwise DELETED with the start time kept (or now)
// and the end time now. found is false when there is no such run.
//
// Java: MemoryRepairRunDao.deleteRepairRun
func (d *SQLRepairRunDAO) DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	deletedRun, ok, err := d.getRepairRun(ctx, id)
	if err != nil || !ok {
		return core.RepairRun{}, false, err
	}
	running, err := d.segments.GetSegmentAmountForRepairRunWithState(ctx, id, core.SegmentStateRunning)
	if err != nil {
		return core.RepairRun{}, false, err
	}
	if running == 0 {
		if _, err := d.segments.DeleteRepairSegmentsForRun(ctx, id); err != nil {
			return core.RepairRun{}, false, err
		}
		if _, err := d.db.SQL.ExecContext(ctx, deleteRepairRunSQL, uuidToBlob(id)); err != nil {
			return core.RepairRun{}, false, sqlError("Failed to delete repair run", err)
		}
		startTime := deletedRun.StartTime
		if startTime.IsZero() {
			startTime = d.now()
		}
		deletedRun, err = deletedRun.With().
			WithRunState(core.RunStateDeleted).
			WithStartTime(startTime).
			WithEndTime(d.now()).
			Build(id)
		if err != nil {
			return core.RepairRun{}, false, err
		}
	}
	return deletedRun, true, nil
}

// GetRepairRunIDsForCluster returns the ids of the cluster's runs, newest creation time first, at
// most limit (<= 0: 1000). See the parity table for the deviation from Java's TreeSet.
//
// Java: MemoryRepairRunDao.getRepairRunIdsForCluster
func (d *SQLRepairRunDAO) GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	runs, err := d.getRepairRunsForCluster(ctx, clusterName, runLimit(limit))
	if err != nil {
		return nil, err
	}
	ids := make([]core.UUID, len(runs))
	for i, r := range runs {
		ids[i] = r.ID
	}
	return ids, nil
}

// queryRuns runs a SELECT * FROM repair_run query and reads every row. The caller holds db.mu.
func (d *SQLRepairRunDAO) queryRuns(ctx context.Context, javaMsg, query string, args ...any) ([]core.RepairRun, error) {
	return queryRows(ctx, d.db, scanRepairRun, javaMsg, query, args...)
}

// scanRepairRun reads a SELECT * row, in the column order of 001_init_schema.sql.
//
// Java: MemoryRepairRunDao.mapRowToRepairRun
func scanRepairRun(rows *sql.Rows) (core.RepairRun, error) {
	var (
		id, unitID                       []byte
		clusterName, cause, owner, state sql.NullString
		creation, start, end, pause      any
		intensity                        sql.NullFloat64
		lastEvent, parallelism, tables   sql.NullString
		segmentCount, adaptiveSchedule   sql.NullInt64
	)
	if err := rows.Scan(&id, &clusterName, &unitID, &cause, &owner, &state, &creation, &start, &end, &pause,
		&intensity, &lastEvent, &segmentCount, &parallelism, &tables, &adaptiveSchedule); err != nil {
		return core.RepairRun{}, err
	}
	runState, err := core.ParseRunState(state.String)
	if err != nil {
		return core.RepairRun{}, err
	}
	par, err := core.ParseRepairParallelism(parallelism.String)
	if err != nil {
		return core.RepairRun{}, err
	}
	var times [4]time.Time
	for i, v := range []any{creation, start, end, pause} {
		millis, err := toLong(v)
		if err != nil {
			return core.RepairRun{}, err
		}
		times[i] = millisToTime(millis)
	}
	return core.NewRepairRunBuilder(clusterName.String, blobToUUID(unitID)).
		WithCause(cause.String).
		WithOwner(owner.String).
		WithRunState(runState).
		WithCreationTime(times[0]).
		WithStartTime(times[1]).
		WithEndTime(times[2]).
		WithPauseTime(times[3]).
		WithIntensity(intensity.Float64).
		WithLastEvent(lastEvent.String).
		WithSegmentCount(int(segmentCount.Int64)).
		WithRepairParallelism(par).
		WithTables(parseJSONStrings(tables)).
		WithAdaptiveSchedule(intToBool(adaptiveSchedule.Int64)).
		Build(blobToUUID(id))
}

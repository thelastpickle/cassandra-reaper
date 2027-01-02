package cassandra

// Java member (CassandraRepairRunDao)      | Go member                                   | Notes
// CassandraRepairRunDao(units, clusters, segments, session, mapper) | NewRepairRunDAO    |
// addRepairRun                             | RepairRunDAO.AddRepairRun                   | Unlogged batches, cut after 100 token ranges. Deviations: an error is returned (Java logs it and returns the run as added); the index rows come last, so no list shows half a run.
// updateRepairRun(run)                     | RepairRunDAO.UpdateRepairRun                | Always true, and it adds a missing run, unlike SQLite.
// updateRepairRun(run, Optional.of(false)) | RepairRunDAO.UpdateRepairRunKeepingState    |
// (none)                                   | RepairRunDAO.UpdateRepairRunLastEvent       | Deviation (decision 2026-12-16). Java: RepairRunner.updateLastEvent writes the whole run.
// getRepairRun                             | RepairRunDAO.GetRepairRun                   | As Java, a run that cannot be read is no run; Go warns.
// buildRepairRunFromRow                    | runRow.build                                | Parallelism by Cassandra's name ("dc_parallel"). Deviation: a NULL creation time is none (Java: NPE).
// getRepairRunsForCluster, getRepairRunIdsForCluster | GetRepairRunsForCluster, GetRepairRunIDsForCluster | The latest runs. Deviation: newest first. Java's comparator overflows on ids more than 214 s apart, which shuffles them and may drop one.
// getRepairRunsForClusterPrioritiseRunning | GetRepairRunsForClusterPrioritiseRunning     | Deviation: cut to the limit (Java returns up to the limit of each state).
// getRepairRunsForUnit                     | RepairRunDAO.GetRepairRunsForUnit           | Oldest first.
// getRepairRunsWithState                   | RepairRunDAO.GetRepairRunsWithState         | The clusters come from the 10 s cache, and only their latest 1000 runs count.
// deleteRepairRun                          | RepairRunDAO.DeleteRepairRun                | Whatever its segments do, unlike SQLite; returned as it was stored. Without a run its rows still go (zombie segments).
// getClusterRunStatuses                    | RepairRunDAO.GetClusterRunStatuses          | The total is the run's segment count. Deviation: limit 0 is no run (Java: InvalidQueryException).
// (NullPointerException in lists)          | readRuns                                    | Deviation: a row without a state (zombie segments) is skipped.
// executeAsync                             | inParallel                                  |
//
// Consistency, as traced from Java: QUORUM to read repair_run and for the updates that are not
// batches, LOCAL_ONE otherwise. Deviation (decision 2026-12-30): the batches run at QUORUM too.
// Java prepares their statements at QUORUM, but its driver ignores the level of a statement in a
// batch and runs them at LOCAL_ONE, so that the next read may miss a pause or an abort.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const (
	repairRunDaoLogger = "io.cassandrareaper.storage.repairrun.CassandraRepairRunDao"

	maxReturnedRepairRuns = 1000
	maxBatchRanges        = 100
)

const (
	insertRun = "INSERT INTO repair_run(id, cluster_name, repair_unit_id, cause, owner, state, creation_time, " +
		"start_time, end_time, pause_time, intensity, last_event, segment_count, repair_parallelism, tables, " +
		"adaptive_schedule) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	insertRunNoState = "INSERT INTO repair_run(id, cluster_name, repair_unit_id, cause, owner, creation_time, " +
		"intensity, last_event, segment_count, repair_parallelism, tables, adaptive_schedule) " +
		"VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	insertRunByCluster = "INSERT INTO repair_run_by_cluster_v2(cluster_name, id, repair_run_state) values(?, ?, ?)"
	insertRunByUnit    = "INSERT INTO repair_run_by_unit(repair_unit_id, id) values(?, ?)"
	updateLastEvent    = "UPDATE repair_run SET last_event = ? WHERE id = ?"

	getRun = "SELECT cluster_name, repair_unit_id, cause, owner, state, creation_time, start_time, end_time, " +
		"pause_time, intensity, last_event, segment_count, repair_parallelism, tables, adaptive_schedule " +
		"FROM repair_run WHERE id = ? LIMIT 1"
	getRunState            = "SELECT state FROM repair_run WHERE id = ? LIMIT 1"
	getRunsOfCluster       = "SELECT id, repair_run_state FROM repair_run_by_cluster_v2 WHERE cluster_name = ? LIMIT ?"
	getRunsOfClusterStatus = "SELECT id, repair_run_state FROM repair_run_by_cluster_v2 WHERE cluster_name = ? AND repair_run_state = ? LIMIT ?"
	getRunsOfUnit          = "SELECT id FROM repair_run_by_unit WHERE repair_unit_id = ?"

	deleteRun          = "DELETE FROM repair_run WHERE id = ?"
	deleteRunByCluster = "DELETE FROM repair_run_by_cluster_v2 WHERE id = ? and cluster_name = ?"
	deleteRunByUnit    = "DELETE FROM repair_run_by_unit WHERE id = ? and repair_unit_id = ?"
)

// RepairRunDAO is CassandraRepairRunDao.
type RepairRunDAO struct {
	session  *gocql.Session
	units    *RepairUnitDAO
	clusters *ClusterDAO
	segments *RepairSegmentDAO
}

var _ storage.RepairRunDAO = (*RepairRunDAO)(nil)

// NewRepairRunDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewRepairRunDAO(units *RepairUnitDAO, clusters *ClusterDAO, segments *RepairSegmentDAO, session *gocql.Session) *RepairRunDAO {
	return &RepairRunDAO{session: session, units: units, clusters: clusters, segments: segments}
}

// AddRepairRun writes b with a new time UUID, its segments, then its index rows.
//
// Java: CassandraRepairRunDao.addRepairRun
func (d *RepairRunDAO) AddRepairRun(ctx context.Context, b core.RepairRunBuilder, segments []core.RepairSegmentBuilder) (core.RepairRun, error) {
	run, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairRun{}, err
	}
	built := make([]core.RepairSegment, len(segments))
	for i, s := range segments {
		if built[i], err = s.WithRunID(run.ID).WithID(core.NewTimeUUID()).Build(); err != nil {
			return core.RepairRun{}, err
		}
	}
	parts := batchParts(built)
	if err := inParallel(ctx, len(parts), func(ctx context.Context, i int) error {
		batch := d.quorumBatch(gocql.UnloggedBatch)
		if i == 0 {
			batch.Query(insertRun, runValues(run)...)
		}
		for _, s := range parts[i] {
			statement, values := segmentInsert(s)
			batch.Query(statement, values...)
		}
		return batch.ExecContext(ctx)
	}); err != nil {
		return core.RepairRun{}, fmt.Errorf("write repair run %s: %w", run.ID, err)
	}
	if err := d.session.Query(insertRunByCluster, runByClusterValues(run)...).ExecContext(ctx); err != nil {
		return core.RepairRun{}, fmt.Errorf("write repair run %s of cluster %s: %w", run.ID, run.ClusterName, err)
	}
	if err := d.session.Query(insertRunByUnit, gocql.UUID(run.RepairUnitID), gocql.UUID(run.ID)).ExecContext(ctx); err != nil {
		return core.RepairRun{}, fmt.Errorf("write repair run %s of unit %s: %w", run.ID, run.RepairUnitID, err)
	}
	return run, nil
}

// quorumBatch is a new batch whose writes the next read of the run sees.
func (d *RepairRunDAO) quorumBatch(kind gocql.BatchType) *gocql.Batch {
	return d.session.Batch(kind).Consistency(gocql.Quorum)
}

// batchParts cuts segments into one part or more, each ending with the segment that brings it to
// maxBatchRanges token ranges, so that Cassandra does not refuse a batch.
func batchParts(segments []core.RepairSegment) [][]core.RepairSegment {
	parts, start, ranges := [][]core.RepairSegment{}, 0, 0
	for i, s := range segments {
		if ranges += len(s.TokenRange.TokenRanges); ranges >= maxBatchRanges {
			parts, start, ranges = append(parts, segments[start:i+1]), i+1, 0
		}
	}
	if start < len(segments) || len(parts) == 0 {
		parts = append(parts, segments[start:])
	}
	return parts
}

// UpdateRepairRun writes every column of run, and its state in the cluster's index. It returns
// true: a run that is not stored is added.
//
// Java: CassandraRepairRunDao.updateRepairRun(RepairRun)
func (d *RepairRunDAO) UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error) {
	if err := d.quorumBatch(gocql.LoggedBatch).
		Query(insertRunByCluster, runByClusterValues(run)...).
		Query(insertRun, runValues(run)...).
		ExecContext(ctx); err != nil {
		return false, fmt.Errorf("update repair run %s: %w", run.ID, err)
	}
	return true, nil
}

// UpdateRepairRunKeepingState writes run but for its state and its start, end and pause times, so
// that a change of state by another instance survives. It returns true, as UpdateRepairRun.
//
// Java: CassandraRepairRunDao.updateRepairRun(RepairRun, Optional.of(false))
func (d *RepairRunDAO) UpdateRepairRunKeepingState(ctx context.Context, run core.RepairRun) (bool, error) {
	if err := d.session.Query(insertRunNoState, gocql.UUID(run.ID), run.ClusterName, gocql.UUID(run.RepairUnitID), run.Cause,
		run.Owner, timestamp(run.CreationTime), run.Intensity, run.LastEvent, run.SegmentCount, run.RepairParallelism.Name(),
		run.Tables, run.AdaptiveSchedule).Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		return false, fmt.Errorf("update repair run %s: %w", run.ID, err)
	}
	return true, nil
}

// UpdateRepairRunLastEvent stores lastEvent on the run with id, unless the run is missing or
// terminated, and reports whether it did.
//
// The state is read first, not made a condition of the write: a lightweight transaction would
// compete with those that claim the run's segments, which are in the same partition. A run that
// ends in between gets this last event, and keeps its state.
func (d *RepairRunDAO) UpdateRepairRunLastEvent(ctx context.Context, id core.UUID, lastEvent string) (bool, error) {
	var state *string
	err := d.session.Query(getRunState, gocql.UUID(id)).Consistency(gocql.Quorum).ScanContext(ctx, &state)
	if errors.Is(err, gocql.ErrNotFound) || err == nil && state == nil {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the state of repair run %s: %w", id, err)
	}
	if s, err := core.ParseRunState(*state); err != nil || s.IsTerminated() {
		return false, err
	}
	if err := d.session.Query(updateLastEvent, lastEvent, gocql.UUID(id)).Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		return false, fmt.Errorf("write the last event of repair run %s: %w", id, err)
	}
	return true, nil
}

// GetRepairRun returns the run with id, and whether it exists.
//
// Java: CassandraRepairRunDao.getRepairRun
func (d *RepairRunDAO) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	r, ok, err := d.readRow(ctx, id)
	if err != nil || !ok {
		return core.RepairRun{}, false, err
	}
	run, err := r.build(id)
	if err != nil {
		logging.For(repairRunDaoLogger).Warn("Ignoring a repair run that cannot be read", "error", err)
		return core.RepairRun{}, false, nil
	}
	return run, true, nil
}

// readRow reads the row of the run with id. A partition without a state holds no run: its segments
// were written after the run was deleted.
func (d *RepairRunDAO) readRow(ctx context.Context, id core.UUID) (runRow, bool, error) {
	var r runRow
	err := d.session.Query(getRun, gocql.UUID(id)).Consistency(gocql.Quorum).ScanContext(ctx, r.dest()...)
	if errors.Is(err, gocql.ErrNotFound) {
		return runRow{}, false, nil
	}
	if err != nil {
		return runRow{}, false, fmt.Errorf("read repair run %s: %w", id, err)
	}
	return r, r.state != nil, nil
}

// readRuns reads the runs with ids, in that order, without those that are missing.
//
// Java: CassandraRepairRunDao.getRepairRunsAsync
func (d *RepairRunDAO) readRuns(ctx context.Context, ids []core.UUID) ([]core.RepairRun, error) {
	runs := make([]core.RepairRun, len(ids))
	if err := inParallel(ctx, len(ids), func(ctx context.Context, i int) error {
		r, ok, err := d.readRow(ctx, ids[i])
		if err != nil || !ok {
			return err
		}
		runs[i], err = r.build(ids[i])
		return err
	}); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(runs, func(r core.RepairRun) bool { return r.ID.IsZero() }), nil
}

// GetRepairRunsForCluster returns the cluster's latest runs, newest first, at most limit (<= 0: 1000).
//
// Java: CassandraRepairRunDao.getRepairRunsForCluster
func (d *RepairRunDAO) GetRepairRunsForCluster(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error) {
	ids, err := d.GetRepairRunIDsForCluster(ctx, clusterName, limit)
	if err != nil {
		return nil, err
	}
	return d.readRuns(ctx, ids)
}

// GetRepairRunIDsForCluster returns the ids of the cluster's latest runs, newest first, at most
// limit (<= 0: 1000).
//
// Java: CassandraRepairRunDao.getRepairRunIdsForCluster
func (d *RepairRunDAO) GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error) {
	return d.indexedRuns(ctx, clusterName, nil, getRunsOfCluster, clusterName, runLimit(limit))
}

func runLimit(limit int) int {
	if limit <= 0 {
		return maxReturnedRepairRuns
	}
	return limit
}

// indexedRuns returns the ids that query reads from repair_run_by_cluster_v2, but for the rows
// that are not in state, if one is given.
func (d *RepairRunDAO) indexedRuns(ctx context.Context, clusterName string, state *core.RunState, query string, values ...any) ([]core.UUID, error) {
	iter := d.session.Query(query, values...).IterContext(ctx)
	var (
		ids      []core.UUID
		id       gocql.UUID
		rowState string
	)
	for iter.Scan(&id, &rowState) {
		if state == nil || rowState == state.String() {
			ids = append(ids, core.UUID(id))
		}
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the repair runs of cluster %s: %w", clusterName, err)
	}
	return ids, nil
}

// GetRepairRunsForClusterPrioritiseRunning returns the cluster's RUNNING, then PAUSED, then
// NOT_STARTED, then other runs, each group newest first, at most limit (<= 0: 1000).
//
// Java: CassandraRepairRunDao.getRepairRunsForClusterPrioritiseRunning
func (d *RepairRunDAO) GetRepairRunsForClusterPrioritiseRunning(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error) {
	limit = runLimit(limit)
	var ids []core.UUID
	for _, state := range []core.RunState{core.RunStateRunning, core.RunStatePaused, core.RunStateNotStarted} {
		inState, err := d.indexedRuns(ctx, clusterName, nil, getRunsOfClusterStatus, clusterName, state.String(), limit)
		if err != nil {
			return nil, err
		}
		ids = append(ids, inState...)
	}
	latest, err := d.GetRepairRunIDsForCluster(ctx, clusterName, limit)
	if err != nil {
		return nil, err
	}
	listed := map[core.UUID]bool{}
	for _, id := range ids {
		listed[id] = true
	}
	for _, id := range latest {
		if !listed[id] {
			ids = append(ids, id)
		}
	}
	return d.readRuns(ctx, ids[:min(len(ids), limit)])
}

// GetRepairRunsForUnit returns the unit's runs, oldest first.
//
// Java: CassandraRepairRunDao.getRepairRunsForUnit
func (d *RepairRunDAO) GetRepairRunsForUnit(ctx context.Context, unitID core.UUID) ([]core.RepairRun, error) {
	iter := d.session.Query(getRunsOfUnit, gocql.UUID(unitID)).IterContext(ctx)
	var (
		ids []core.UUID
		id  gocql.UUID
	)
	for iter.Scan(&id) {
		ids = append(ids, core.UUID(id))
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the repair runs of unit %s: %w", unitID, err)
	}
	return d.readRuns(ctx, ids)
}

// GetRepairRunsWithState returns the runs in state among the latest 1000 of each cluster.
//
// Java: CassandraRepairRunDao.getRepairRunsWithState
func (d *RepairRunDAO) GetRepairRunsWithState(ctx context.Context, state core.RunState) ([]core.RepairRun, error) {
	clusters, err := d.clusters.GetClusters(ctx)
	if err != nil {
		return nil, err
	}
	var ids []core.UUID
	for _, c := range clusters {
		inState, err := d.indexedRuns(ctx, c.Name, &state, getRunsOfCluster, c.Name, maxReturnedRepairRuns)
		if err != nil {
			return nil, err
		}
		ids = append(ids, inState...)
	}
	runs, err := d.readRuns(ctx, ids)
	return slices.DeleteFunc(runs, func(r core.RepairRun) bool { return r.RunState != state }), err
}

// DeleteRepairRun deletes the run from every table, with its segments, and returns it as it was
// stored. Without such a run it still deletes the segments left under id.
//
// Java: CassandraRepairRunDao.deleteRepairRun
func (d *RepairRunDAO) DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	run, ok, err := d.GetRepairRun(ctx, id)
	if err != nil {
		return core.RepairRun{}, false, err
	}
	if ok {
		if err := d.session.Query(deleteRunByUnit, gocql.UUID(id), gocql.UUID(run.RepairUnitID)).ExecContext(ctx); err != nil {
			return core.RepairRun{}, false, fmt.Errorf("delete repair run %s of unit %s: %w", id, run.RepairUnitID, err)
		}
		if err := d.session.Query(deleteRunByCluster, gocql.UUID(id), run.ClusterName).ExecContext(ctx); err != nil {
			return core.RepairRun{}, false, fmt.Errorf("delete repair run %s of cluster %s: %w", id, run.ClusterName, err)
		}
	}
	if err := d.session.Query(deleteRun, gocql.UUID(id)).ExecContext(ctx); err != nil {
		return core.RepairRun{}, false, fmt.Errorf("delete repair run %s: %w", id, err)
	}
	return run, ok, nil
}

// GetClusterRunStatuses returns, for at most limit of the cluster's latest runs (newest first), the
// run, its unit, its number of DONE segments and its segment count.
//
// Java: CassandraRepairRunDao.getClusterRunStatuses
func (d *RepairRunDAO) GetClusterRunStatuses(ctx context.Context, clusterName string, limit int) ([]storage.RepairRunStatusRow, error) {
	if limit <= 0 {
		return []storage.RepairRunStatusRow{}, nil
	}
	runs, err := d.GetRepairRunsForCluster(ctx, clusterName, limit)
	if err != nil {
		return nil, err
	}
	statuses := make([]storage.RepairRunStatusRow, len(runs))
	if err := inParallel(ctx, len(runs), func(ctx context.Context, i int) error {
		unit, err := d.units.GetRepairUnit(ctx, runs[i].RepairUnitID)
		if err != nil {
			return err
		}
		done, err := d.segments.GetSegmentAmountForRepairRunWithState(ctx, runs[i].ID, core.SegmentStateDone)
		statuses[i] = storage.RepairRunStatusRow{Run: runs[i], Unit: unit, SegmentsRepaired: done, TotalSegments: runs[i].SegmentCount}
		return err
	}); err != nil {
		return nil, err
	}
	return statuses, nil
}

// timestamp is t for a statement: NULL when it is not set.
func timestamp(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// runValues are the values of insertRun.
func runValues(r core.RepairRun) []any {
	return []any{gocql.UUID(r.ID), r.ClusterName, gocql.UUID(r.RepairUnitID), r.Cause, r.Owner, r.RunState.String(),
		timestamp(r.CreationTime), timestamp(r.StartTime), timestamp(r.EndTime), timestamp(r.PauseTime), r.Intensity,
		r.LastEvent, r.SegmentCount, r.RepairParallelism.Name(), r.Tables, r.AdaptiveSchedule}
}

// runByClusterValues are the values of insertRunByCluster.
func runByClusterValues(r core.RepairRun) []any {
	return []any{r.ClusterName, gocql.UUID(r.ID), r.RunState.String()}
}

// runRow is the row of getRun.
type runRow struct {
	clusterName                 string
	unitID                      gocql.UUID
	cause, owner, lastEvent     string
	state                       *string
	creation, start, end, pause time.Time // zero when NULL
	intensity                   float64
	segmentCount                int
	parallelism                 string
	tables                      []string
	adaptiveSchedule            bool
}

func (r *runRow) dest() []any {
	return []any{&r.clusterName, &r.unitID, &r.cause, &r.owner, &r.state, &r.creation, &r.start, &r.end, &r.pause,
		&r.intensity, &r.lastEvent, &r.segmentCount, &r.parallelism, &r.tables, &r.adaptiveSchedule}
}

// build is the row, whose state is not NULL, as the run with id.
//
// Java: CassandraRepairRunDao.buildRepairRunFromRow
func (r *runRow) build(id core.UUID) (core.RepairRun, error) {
	state, err := core.ParseRunState(*r.state)
	if err != nil {
		return core.RepairRun{}, fmt.Errorf("repair run %s: %w", id, err)
	}
	run, err := core.NewRepairRunBuilder(r.clusterName, core.UUID(r.unitID)).
		WithCause(r.cause).
		WithOwner(r.owner).
		WithRunState(state).
		WithCreationTime(r.creation).
		WithStartTime(r.start).
		WithEndTime(r.end).
		WithPauseTime(r.pause).
		WithIntensity(r.intensity).
		WithLastEvent(r.lastEvent).
		WithSegmentCount(r.segmentCount).
		WithRepairParallelism(core.RepairParallelismFromName(r.parallelism)).
		WithTables(r.tables).
		WithAdaptiveSchedule(r.adaptiveSchedule).
		Build(id)
	if err != nil {
		return core.RepairRun{}, fmt.Errorf("repair run %s: %w", id, err)
	}
	return run, nil
}

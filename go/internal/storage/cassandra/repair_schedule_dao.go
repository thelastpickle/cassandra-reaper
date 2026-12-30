package cassandra

// Java member (CassandraRepairScheduleDao) | Go member                                   | Notes
// CassandraRepairScheduleDao(units, session) | NewRepairScheduleDAO                      |
// addRepairSchedule                        | RepairScheduleDAO.AddRepairSchedule         |
// updateRepairSchedule                     | RepairScheduleDAO.UpdateRepairSchedule      | Always true, and it adds a missing schedule, unlike SQLite. The run history is not written. Deviation: an error is returned (Java logs it and returns true), and the index rows come after the schedule.
// getRepairSchedule                        | RepairScheduleDAO.GetRepairSchedule         |
// createRepairScheduleFromRow              | scheduleRow.build                           | Parallelism by Cassandra's name ("dc_parallel").
// getRepairSchedulesForCluster(String)     | RepairScheduleDAO.GetRepairSchedulesForCluster | Oldest first, as every list but the full one.
// getRepairSchedulesForCluster(String, boolean) | RepairScheduleDAO.GetRepairSchedulesForClusterIncremental |
// getRepairSchedulesForKeyspace            | RepairScheduleDAO.GetRepairSchedulesForKeyspace |
// getRepairSchedulesForClusterAndKeyspace  | RepairScheduleDAO.GetRepairSchedulesForClusterAndKeyspace |
// getAllRepairSchedules                    | RepairScheduleDAO.GetAllRepairSchedules     |
// deleteRepairSchedule                     | RepairScheduleDAO.DeleteRepairSchedule      | Returned as it was stored. Without its unit, whose names lead to the index rows, a schedule is not deleted.
// getClusterScheduleStatuses               | RepairScheduleDAO.GetClusterScheduleStatuses |
//
// Consistency, as traced from Java: QUORUM to write repair_schedule_v1 and to read it by id,
// LOCAL_ONE otherwise.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const (
	selectSchedule = "SELECT id, repair_unit_id, state, days_between, next_activation, run_history, repair_parallelism, " +
		"intensity, creation_time, owner, pause_time, segment_count_per_node, adaptive, percent_unrepaired_threshold, " +
		"last_run FROM repair_schedule_v1"
	getSchedule    = selectSchedule + " WHERE id = ?"
	insertSchedule = "INSERT INTO repair_schedule_v1(id, repair_unit_id, state, days_between, next_activation, " +
		"repair_parallelism, intensity, creation_time, owner, pause_time, segment_count_per_node, adaptive, " +
		"percent_unrepaired_threshold, last_run) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	deleteSchedule = "DELETE FROM repair_schedule_v1 WHERE id = ?"

	getScheduleIndex = "SELECT repair_schedule_id FROM repair_schedule_by_cluster_and_keyspace " +
		"WHERE cluster_name = ? and keyspace_name = ?"
	insertScheduleIndex = "INSERT INTO repair_schedule_by_cluster_and_keyspace(cluster_name, keyspace_name, " +
		"repair_schedule_id) VALUES(?, ?, ?)"
	deleteScheduleIndex = "DELETE FROM repair_schedule_by_cluster_and_keyspace " +
		"WHERE cluster_name = ? and keyspace_name = ? and repair_schedule_id = ?"

	// anyName is the cluster or keyspace name of the index rows that stand for all of them.
	anyName = " "
)

// RepairScheduleDAO is CassandraRepairScheduleDao.
type RepairScheduleDAO struct {
	session *gocql.Session
	units   *RepairUnitDAO
}

var (
	_ storage.RepairScheduleDAO = (*RepairScheduleDAO)(nil)
	_ clusterSchedules          = (*RepairScheduleDAO)(nil)
)

// NewRepairScheduleDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewRepairScheduleDAO(units *RepairUnitDAO, session *gocql.Session) *RepairScheduleDAO {
	return &RepairScheduleDAO{session: session, units: units}
}

// AddRepairSchedule writes b with a new time UUID.
//
// Java: CassandraRepairScheduleDao.addRepairSchedule
func (d *RepairScheduleDAO) AddRepairSchedule(ctx context.Context, b core.RepairScheduleBuilder) (core.RepairSchedule, error) {
	s, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairSchedule{}, err
	}
	if _, err := d.UpdateRepairSchedule(ctx, s); err != nil {
		return core.RepairSchedule{}, err
	}
	return s, nil
}

// UpdateRepairSchedule writes s, but for its run history, and its index rows. It returns true: a
// schedule that is not stored is added.
//
// Java: CassandraRepairScheduleDao.updateRepairSchedule
func (d *RepairScheduleDAO) UpdateRepairSchedule(ctx context.Context, s core.RepairSchedule) (bool, error) {
	unit, err := d.units.GetRepairUnit(ctx, s.RepairUnitID)
	if err != nil {
		return false, err
	}
	var lastRun *gocql.UUID
	if !s.LastRun.IsZero() {
		id := gocql.UUID(s.LastRun)
		lastRun = &id
	}
	if err := d.session.Query(insertSchedule, gocql.UUID(s.ID), gocql.UUID(s.RepairUnitID), s.State.String(), s.DaysBetween,
		timestamp(s.NextActivation), s.RepairParallelism.Name(), s.Intensity, timestamp(s.CreationTime), s.Owner,
		timestamp(s.PauseTime), s.SegmentCountPerNode, s.Adaptive, s.PercentUnrepairedThreshold, lastRun).
		Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		return false, fmt.Errorf("write repair schedule %s: %w", s.ID, err)
	}
	if err := d.execOnIndex(ctx, insertScheduleIndex, unit, s.ID); err != nil {
		return false, fmt.Errorf("write the index of repair schedule %s: %w", s.ID, err)
	}
	return true, nil
}

// execOnIndex runs statement for the three index rows of the schedule with id.
func (d *RepairScheduleDAO) execOnIndex(ctx context.Context, statement string, unit core.RepairUnit, id core.UUID) error {
	for _, key := range [][2]string{{unit.ClusterName, unit.KeyspaceName}, {unit.ClusterName, anyName}, {anyName, unit.KeyspaceName}} {
		if err := d.session.Query(statement, key[0], key[1], gocql.UUID(id)).ExecContext(ctx); err != nil {
			return err
		}
	}
	return nil
}

// GetRepairSchedule returns the schedule with id, and whether it exists.
//
// Java: CassandraRepairScheduleDao.getRepairSchedule
func (d *RepairScheduleDAO) GetRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	var r scheduleRow
	err := d.session.Query(getSchedule, gocql.UUID(id)).Consistency(gocql.Quorum).ScanContext(ctx, r.dest()...)
	if errors.Is(err, gocql.ErrNotFound) {
		return core.RepairSchedule{}, false, nil
	}
	if err != nil {
		return core.RepairSchedule{}, false, fmt.Errorf("read repair schedule %s: %w", id, err)
	}
	s, err := r.build()
	return s, err == nil, err
}

// indexed returns the schedules of the index rows for clusterName and keyspaceName, oldest first.
func (d *RepairScheduleDAO) indexed(ctx context.Context, clusterName, keyspaceName string) ([]core.RepairSchedule, error) {
	iter := d.session.Query(getScheduleIndex, clusterName, keyspaceName).IterContext(ctx)
	var (
		ids []core.UUID
		id  gocql.UUID
	)
	for iter.Scan(&id) {
		ids = append(ids, core.UUID(id))
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the repair schedules of cluster %q, keyspace %q: %w", clusterName, keyspaceName, err)
	}
	schedules := make([]core.RepairSchedule, len(ids))
	if err := inParallel(ctx, len(ids), func(ctx context.Context, i int) (err error) {
		schedules[i], _, err = d.GetRepairSchedule(ctx, ids[i])
		return err
	}); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(schedules, func(s core.RepairSchedule) bool { return s.ID.IsZero() }), nil
}

// GetRepairSchedulesForCluster returns the cluster's schedules, oldest first.
//
// Java: CassandraRepairScheduleDao.getRepairSchedulesForCluster(String)
func (d *RepairScheduleDAO) GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error) {
	return d.indexed(ctx, clusterName, anyName)
}

// GetRepairSchedulesForClusterIncremental returns the cluster's schedules whose unit's incremental
// flag is incremental, oldest first.
//
// Java: CassandraRepairScheduleDao.getRepairSchedulesForCluster(String, boolean)
func (d *RepairScheduleDAO) GetRepairSchedulesForClusterIncremental(ctx context.Context, clusterName string, incremental bool) ([]core.RepairSchedule, error) {
	statuses, err := d.GetClusterScheduleStatuses(ctx, clusterName)
	if err != nil {
		return nil, err
	}
	schedules := []core.RepairSchedule{}
	for _, s := range statuses {
		if s.Unit.IncrementalRepair == incremental {
			schedules = append(schedules, s.Schedule)
		}
	}
	return schedules, nil
}

// GetRepairSchedulesForKeyspace returns the schedules of the keyspace in every cluster, oldest first.
//
// Java: CassandraRepairScheduleDao.getRepairSchedulesForKeyspace
func (d *RepairScheduleDAO) GetRepairSchedulesForKeyspace(ctx context.Context, keyspaceName string) ([]core.RepairSchedule, error) {
	return d.indexed(ctx, anyName, keyspaceName)
}

// GetRepairSchedulesForClusterAndKeyspace returns the schedules of the cluster's keyspace, oldest first.
//
// Java: CassandraRepairScheduleDao.getRepairSchedulesForClusterAndKeyspace
func (d *RepairScheduleDAO) GetRepairSchedulesForClusterAndKeyspace(ctx context.Context, clusterName, keyspaceName string) ([]core.RepairSchedule, error) {
	return d.indexed(ctx, clusterName, keyspaceName)
}

// GetAllRepairSchedules returns every schedule, in table order.
//
// Java: CassandraRepairScheduleDao.getAllRepairSchedules
func (d *RepairScheduleDAO) GetAllRepairSchedules(ctx context.Context) ([]core.RepairSchedule, error) {
	iter := d.session.Query(selectSchedule).Idempotent(true).IterContext(ctx)
	schedules := []core.RepairSchedule{}
	for {
		var r scheduleRow // a new history for each row
		if !iter.Scan(r.dest()...) {
			break
		}
		s, err := r.build()
		if err != nil {
			_ = iter.Close()
			return nil, err
		}
		schedules = append(schedules, s)
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the repair schedules: %w", err)
	}
	return schedules, nil
}

// GetClusterScheduleStatuses returns the cluster's schedules with their units, oldest first.
//
// Java: CassandraRepairScheduleDao.getClusterScheduleStatuses
func (d *RepairScheduleDAO) GetClusterScheduleStatuses(ctx context.Context, clusterName string) ([]storage.RepairScheduleStatusRow, error) {
	schedules, err := d.GetRepairSchedulesForCluster(ctx, clusterName)
	if err != nil {
		return nil, err
	}
	statuses := make([]storage.RepairScheduleStatusRow, len(schedules))
	for i, s := range schedules {
		unit, err := d.units.GetRepairUnit(ctx, s.RepairUnitID)
		if err != nil {
			return nil, err
		}
		statuses[i] = storage.RepairScheduleStatusRow{Schedule: s, Unit: unit}
	}
	return statuses, nil
}

// DeleteRepairSchedule deletes the schedule's index rows, then the schedule, and returns it as it
// was stored.
//
// Java: CassandraRepairScheduleDao.deleteRepairSchedule
func (d *RepairScheduleDAO) DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	s, ok, err := d.GetRepairSchedule(ctx, id)
	if err != nil || !ok {
		return core.RepairSchedule{}, false, err
	}
	unit, err := d.units.GetRepairUnit(ctx, s.RepairUnitID)
	if err != nil {
		return core.RepairSchedule{}, false, err
	}
	if err := d.execOnIndex(ctx, deleteScheduleIndex, unit, id); err != nil {
		return core.RepairSchedule{}, false, fmt.Errorf("delete the index of repair schedule %s: %w", id, err)
	}
	if err := d.session.Query(deleteSchedule, gocql.UUID(id)).ExecContext(ctx); err != nil {
		return core.RepairSchedule{}, false, fmt.Errorf("delete repair schedule %s: %w", id, err)
	}
	return s, true, nil
}

// scheduleRow is one row of selectSchedule.
type scheduleRow struct {
	id, unitID            gocql.UUID
	state                 string
	daysBetween           int
	next, creation, pause time.Time // zero when NULL
	runHistory            []gocql.UUID
	parallelism, owner    string
	intensity             float64
	segmentCountPerNode   int
	adaptive              bool
	threshold             *int
	lastRun               gocql.UUID // zero when NULL
}

func (r *scheduleRow) dest() []any {
	return []any{&r.id, &r.unitID, &r.state, &r.daysBetween, &r.next, &r.runHistory, &r.parallelism, &r.intensity,
		&r.creation, &r.owner, &r.pause, &r.segmentCountPerNode, &r.adaptive, &r.threshold, &r.lastRun}
}

// build is the row as a schedule.
//
// Java: CassandraRepairScheduleDao.createRepairScheduleFromRow
func (r *scheduleRow) build() (core.RepairSchedule, error) {
	id := core.UUID(r.id)
	state, err := core.ParseScheduleState(r.state)
	if err != nil {
		return core.RepairSchedule{}, fmt.Errorf("repair schedule %s: %w", id, err)
	}
	history := make([]core.UUID, len(r.runHistory))
	for i, run := range r.runHistory {
		history[i] = core.UUID(run)
	}
	b := core.NewRepairScheduleBuilder(core.UUID(r.unitID)).
		WithState(state).
		WithDaysBetween(r.daysBetween).
		WithNextActivation(r.next).
		WithRunHistory(history).
		WithRepairParallelism(core.RepairParallelismFromName(r.parallelism)).
		WithIntensity(r.intensity).
		WithCreationTime(r.creation).
		WithSegmentCountPerNode(r.segmentCountPerNode).
		WithOwner(r.owner).
		WithPauseTime(r.pause).
		WithAdaptive(r.adaptive).
		WithLastRun(core.UUID(r.lastRun))
	if r.threshold != nil { // otherwise the builder's -1, as Java
		b = b.WithPercentUnrepairedThreshold(*r.threshold)
	}
	s, err := b.Build(id)
	if err != nil {
		return core.RepairSchedule{}, fmt.Errorf("repair schedule %s: %w", id, err)
	}
	return s, nil
}

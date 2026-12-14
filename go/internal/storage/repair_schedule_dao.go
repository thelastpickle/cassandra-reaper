package storage

// Java member                                              | Go member                                                | Notes
// IRepairScheduleDao                                       | RepairScheduleDAO                                        | Same methods; ctx first.
// MemoryRepairScheduleDao(storage, unitDao)                | NewRepairScheduleDAO(db, units)                          |
// MemoryRepairScheduleDao.addRepairSchedule                | SQLRepairScheduleDAO.AddRepairSchedule                   | Built with a new time UUID. segment_count is never written (stays NULL), as in Java.
// MemoryRepairScheduleDao.getRepairSchedule                | SQLRepairScheduleDAO.GetRepairSchedule                   | Optional becomes (schedule, found, err).
// MemoryRepairScheduleDao.getRepairSchedulesForCluster(String) | SQLRepairScheduleDAO.GetRepairSchedulesForCluster    | Cluster name passed unchanged (not lower-cased), as in Java. Join order.
// MemoryRepairScheduleDao.getRepairSchedulesForCluster(String, boolean) | SQLRepairScheduleDAO.GetRepairSchedulesForClusterIncremental | Go has no overloads.
// MemoryRepairScheduleDao.getRepairSchedulesForKeyspace    | SQLRepairScheduleDAO.GetRepairSchedulesForKeyspace       |
// MemoryRepairScheduleDao.getRepairSchedulesForClusterAndKeyspace | SQLRepairScheduleDAO.GetRepairSchedulesForClusterAndKeyspace |
// MemoryRepairScheduleDao.getAllRepairSchedules            | SQLRepairScheduleDAO.GetAllRepairSchedules               | Table (rowid) order.
// MemoryRepairScheduleDao.updateRepairSchedule             | SQLRepairScheduleDAO.UpdateRepairSchedule                | Missing id: false, nothing written.
// MemoryRepairScheduleDao.getClusterScheduleStatuses       | SQLRepairScheduleDAO.GetClusterScheduleStatuses          | Not synchronized, as in Java. Raw RepairScheduleStatusRow; RGO-37 renders RepairScheduleStatus. A missing unit is a NotFoundError.
// MemoryRepairScheduleDao.deleteRepairSchedule             | SQLRepairScheduleDAO.DeleteRepairSchedule                | Row removed; returns a copy with state DELETED (the row is not marked).
// MemoryRepairScheduleDao.insertSchedule                   | SQLRepairScheduleDAO.insertSchedule                      | percent_unrepaired_threshold -1 → NULL; run_history JSON ("[]" when empty); zero LastRun → NULL.
// MemoryRepairScheduleDao.mapRowToRepairSchedule           | scanRepairSchedule                                       | NULL ints read 0, NULL/<=0 millis zero time, NULL text "". NULL threshold leaves the builder default (-1). Empty, NULL or malformed run_history reads empty.

import (
	"context"
	"database/sql"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairScheduleDAO is IRepairScheduleDao.
type RepairScheduleDAO interface {
	AddRepairSchedule(ctx context.Context, b core.RepairScheduleBuilder) (core.RepairSchedule, error)
	GetRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
	GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error)
	// GetRepairSchedulesForClusterIncremental is Java's getRepairSchedulesForCluster(String, boolean).
	GetRepairSchedulesForClusterIncremental(ctx context.Context, clusterName string, incremental bool) ([]core.RepairSchedule, error)
	GetRepairSchedulesForKeyspace(ctx context.Context, keyspaceName string) ([]core.RepairSchedule, error)
	GetRepairSchedulesForClusterAndKeyspace(ctx context.Context, clusterName, keyspaceName string) ([]core.RepairSchedule, error)
	GetAllRepairSchedules(ctx context.Context) ([]core.RepairSchedule, error)
	UpdateRepairSchedule(ctx context.Context, s core.RepairSchedule) (bool, error)
	GetClusterScheduleStatuses(ctx context.Context, clusterName string) ([]RepairScheduleStatusRow, error)
	// DeleteRepairSchedule removes the row and returns the schedule with State DELETED.
	DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
}

// RepairScheduleStatusRow is what Java's getClusterScheduleStatuses reads for one
// RepairScheduleStatus; RGO-37 renders it.
type RepairScheduleStatusRow struct {
	Schedule core.RepairSchedule
	Unit     core.RepairUnit
}

// SQLRepairScheduleDAO is MemoryRepairScheduleDao.
type SQLRepairScheduleDAO struct {
	db    *DB
	units *SQLRepairUnitDAO
}

var (
	_ RepairScheduleDAO    = (*SQLRepairScheduleDAO)(nil)
	_ clusterScheduleStore = (*SQLRepairScheduleDAO)(nil)
)

// NewRepairScheduleDAO returns the repair schedule DAO on db.
func NewRepairScheduleDAO(db *DB, units *SQLRepairUnitDAO) *SQLRepairScheduleDAO {
	return &SQLRepairScheduleDAO{db: db, units: units}
}

const (
	insertScheduleSQL = "INSERT INTO repair_schedule (id, repair_unit_id, owner, state, " +
		"days_between, next_activation, creation_time, pause_time, intensity, " +
		"segment_count_per_node, repair_parallelism, adaptive, " +
		"percent_unrepaired_threshold, run_history, last_run) " +
		"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	updateScheduleSQL = "UPDATE repair_schedule SET repair_unit_id = ?, owner = ?, state = ?, " +
		"days_between = ?, next_activation = ?, creation_time = ?, pause_time = ?, " +
		"intensity = ?, segment_count_per_node = ?, repair_parallelism = ?, adaptive = ?, " +
		"percent_unrepaired_threshold = ?, run_history = ?, last_run = ? " +
		"WHERE id = ?"
	getScheduleByIDSQL        = "SELECT * FROM repair_schedule WHERE id = ?"
	getAllSchedulesSQL        = "SELECT * FROM repair_schedule"
	deleteScheduleSQL         = "DELETE FROM repair_schedule WHERE id = ?"
	getSchedulesForClusterSQL = "SELECT s.* FROM repair_schedule s " +
		"INNER JOIN repair_unit u ON s.repair_unit_id = u.id " +
		"WHERE u.cluster_name = ?"
	getSchedulesForClusterIncrementalSQL = "SELECT s.* FROM repair_schedule s " +
		"INNER JOIN repair_unit u ON s.repair_unit_id = u.id " +
		"WHERE u.cluster_name = ? AND u.incremental_repair = ?"
	getSchedulesForKeyspaceSQL = "SELECT s.* FROM repair_schedule s " +
		"INNER JOIN repair_unit u ON s.repair_unit_id = u.id " +
		"WHERE u.keyspace_name = ?"
	getSchedulesForClusterAndKeyspaceSQL = "SELECT s.* FROM repair_schedule s " +
		"INNER JOIN repair_unit u ON s.repair_unit_id = u.id " +
		"WHERE u.cluster_name = ? AND u.keyspace_name = ?"
)

// AddRepairSchedule builds b with a new time UUID and inserts it.
//
// Java: MemoryRepairScheduleDao.addRepairSchedule
func (d *SQLRepairScheduleDAO) AddRepairSchedule(ctx context.Context, b core.RepairScheduleBuilder) (core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	s, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairSchedule{}, err
	}
	if err := d.insertSchedule(ctx, s); err != nil {
		return core.RepairSchedule{}, sqlError("Failed to add repair schedule", err)
	}
	return s, nil
}

// GetRepairSchedule returns the schedule with id, and whether it exists.
//
// Java: MemoryRepairScheduleDao.getRepairSchedule
func (d *SQLRepairScheduleDAO) GetRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.getRepairSchedule(ctx, id)
}

// getRepairSchedule is GetRepairSchedule without the lock. The caller holds db.mu.
func (d *SQLRepairScheduleDAO) getRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	ss, err := d.querySchedules(ctx, "Failed to get repair schedule", getScheduleByIDSQL, uuidToBlob(id))
	if err != nil || len(ss) == 0 {
		return core.RepairSchedule{}, false, err
	}
	return ss[0], true, nil
}

// GetRepairSchedulesForCluster returns the schedules whose unit belongs to the cluster. The name
// is matched as given.
//
// Java: MemoryRepairScheduleDao.getRepairSchedulesForCluster(String)
func (d *SQLRepairScheduleDAO) GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.querySchedules(ctx, "Failed to get repair schedules for cluster", getSchedulesForClusterSQL, clusterName)
}

// GetRepairSchedulesForClusterIncremental returns the cluster's schedules whose unit's
// incremental_repair equals incremental.
//
// Java: MemoryRepairScheduleDao.getRepairSchedulesForCluster(String, boolean)
func (d *SQLRepairScheduleDAO) GetRepairSchedulesForClusterIncremental(ctx context.Context, clusterName string, incremental bool) ([]core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.querySchedules(ctx, "Failed to get repair schedules for cluster with incremental",
		getSchedulesForClusterIncrementalSQL, clusterName, boolToInt(incremental))
}

// GetRepairSchedulesForKeyspace returns the schedules whose unit is on the keyspace, in any
// cluster.
//
// Java: MemoryRepairScheduleDao.getRepairSchedulesForKeyspace
func (d *SQLRepairScheduleDAO) GetRepairSchedulesForKeyspace(ctx context.Context, keyspaceName string) ([]core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.querySchedules(ctx, "Failed to get repair schedules for keyspace", getSchedulesForKeyspaceSQL, keyspaceName)
}

// GetRepairSchedulesForClusterAndKeyspace returns the schedules whose unit is on the cluster and
// keyspace.
//
// Java: MemoryRepairScheduleDao.getRepairSchedulesForClusterAndKeyspace
func (d *SQLRepairScheduleDAO) GetRepairSchedulesForClusterAndKeyspace(ctx context.Context, clusterName, keyspaceName string) ([]core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.querySchedules(ctx, "Failed to get repair schedules for cluster and keyspace",
		getSchedulesForClusterAndKeyspaceSQL, clusterName, keyspaceName)
}

// GetAllRepairSchedules returns every schedule, in table order.
//
// Java: MemoryRepairScheduleDao.getAllRepairSchedules
func (d *SQLRepairScheduleDAO) GetAllRepairSchedules(ctx context.Context) ([]core.RepairSchedule, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.querySchedules(ctx, "Failed to get all repair schedules", getAllSchedulesSQL)
}

// UpdateRepairSchedule writes s over the row with its id. It returns false, writing nothing,
// when there is no such row.
//
// Java: MemoryRepairScheduleDao.updateRepairSchedule
func (d *SQLRepairScheduleDAO) UpdateRepairSchedule(ctx context.Context, s core.RepairSchedule) (bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	// Check if the schedule exists
	if _, ok, err := d.getRepairSchedule(ctx, s.ID); err != nil || !ok {
		return false, err
	}
	res, err := d.db.SQL.ExecContext(ctx, updateScheduleSQL, append(scheduleColumns(s), uuidToBlob(s.ID))...)
	if err != nil {
		return false, sqlError("Failed to update repair schedule", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, sqlError("Failed to update repair schedule", err)
	}
	return n > 0, nil
}

// GetClusterScheduleStatuses returns each of the cluster's schedules with its unit.
//
// Java: MemoryRepairScheduleDao.getClusterScheduleStatuses
func (d *SQLRepairScheduleDAO) GetClusterScheduleStatuses(ctx context.Context, clusterName string) ([]RepairScheduleStatusRow, error) {
	schedules, err := d.GetRepairSchedulesForCluster(ctx, clusterName)
	if err != nil {
		return nil, err
	}
	statuses := []RepairScheduleStatusRow{}
	for _, s := range schedules {
		unit, err := d.units.GetRepairUnit(ctx, s.RepairUnitID)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, RepairScheduleStatusRow{Schedule: s, Unit: unit})
	}
	return statuses, nil
}

// DeleteRepairSchedule deletes the row and returns the schedule with state DELETED. found is
// false when there is no such schedule.
//
// Java: MemoryRepairScheduleDao.deleteRepairSchedule
func (d *SQLRepairScheduleDAO) DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	s, ok, err := d.getRepairSchedule(ctx, id)
	if err != nil || !ok {
		return core.RepairSchedule{}, false, err
	}
	if _, err := d.db.SQL.ExecContext(ctx, deleteScheduleSQL, uuidToBlob(id)); err != nil {
		return core.RepairSchedule{}, false, sqlError("Failed to delete repair schedule", err)
	}
	// Return the schedule with state set to DELETED
	deleted, err := s.With().WithState(core.ScheduleStateDeleted).Build(id)
	if err != nil {
		return core.RepairSchedule{}, false, err
	}
	return deleted, true, nil
}

// insertSchedule runs Java's INSERT. The caller holds db.mu.
//
// Java: MemoryRepairScheduleDao.insertSchedule
func (d *SQLRepairScheduleDAO) insertSchedule(ctx context.Context, s core.RepairSchedule) error {
	_, err := d.db.SQL.ExecContext(ctx, insertScheduleSQL, append([]any{uuidToBlob(s.ID)}, scheduleColumns(s)...)...)
	return err
}

// scheduleColumns are the values of every written column after id, in the order shared by the
// INSERT and UPDATE statements.
func scheduleColumns(s core.RepairSchedule) []any {
	var threshold any
	if s.PercentUnrepairedThreshold != -1 {
		threshold = int64(s.PercentUnrepairedThreshold)
	}
	return []any{
		uuidToBlob(s.RepairUnitID),
		s.Owner,
		s.State.String(),
		int64(s.DaysBetween),
		timeToMillis(s.NextActivation),
		timeToMillis(s.CreationTime),
		timeToMillis(s.PauseTime),
		s.Intensity,
		int64(s.SegmentCountPerNode),
		s.RepairParallelism.String(),
		boolToInt(s.Adaptive),
		threshold,
		jsonUUIDs(s.RunHistory),
		uuidToBlob(s.LastRun), // zero (Java null) → NULL
	}
}

// querySchedules runs a SELECT of repair_schedule columns and reads every row. The caller holds
// db.mu.
func (d *SQLRepairScheduleDAO) querySchedules(ctx context.Context, javaMsg, query string, args ...any) ([]core.RepairSchedule, error) {
	rows, err := d.db.SQL.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, sqlError(javaMsg, err)
	}
	defer rows.Close()
	schedules := []core.RepairSchedule{}
	for rows.Next() {
		s, err := scanRepairSchedule(rows)
		if err != nil {
			return nil, sqlError(javaMsg, err)
		}
		schedules = append(schedules, s)
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError(javaMsg, err)
	}
	return schedules, nil
}

// scanRepairSchedule reads a SELECT * (or s.*) row, in the column order of 001_init_schema.sql.
//
// Java: MemoryRepairScheduleDao.mapRowToRepairSchedule
func scanRepairSchedule(rows *sql.Rows) (core.RepairSchedule, error) {
	var (
		id, unitID, lastRun                []byte
		owner, state, parallelism, history sql.NullString
		daysBetween, segmentCountPerNode   sql.NullInt64
		next, creation, pause, adaptive    sql.NullInt64
		segmentCount                       sql.NullInt64 // never read by Java
		intensity                          sql.NullFloat64
		threshold                          any
	)
	if err := rows.Scan(&id, &unitID, &owner, &state, &daysBetween, &next, &creation, &pause, &intensity,
		&segmentCount, &segmentCountPerNode, &parallelism, &adaptive, &threshold, &history, &lastRun); err != nil {
		return core.RepairSchedule{}, err
	}
	st, err := core.ParseScheduleState(state.String)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	par, err := core.ParseRepairParallelism(parallelism.String)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	b := core.NewRepairScheduleBuilder(blobToUUID(unitID)).
		WithOwner(owner.String).
		WithState(st).
		WithDaysBetween(int(daysBetween.Int64)).
		WithNextActivation(millisToTime(next)).
		WithCreationTime(millisToTime(creation)).
		WithPauseTime(millisToTime(pause)).
		WithIntensity(intensity.Float64).
		WithSegmentCountPerNode(int(segmentCountPerNode.Int64)).
		WithRepairParallelism(par).
		WithAdaptive(intToBool(adaptive.Int64)).
		WithRunHistory(parseJSONUUIDs(history)).
		WithLastRun(blobToUUID(lastRun))
	// Handle percent_unrepaired_threshold - could be null
	t, err := toLong(threshold)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	if t.Valid {
		b = b.WithPercentUnrepairedThreshold(int(t.Int64))
	}
	return b.Build(blobToUUID(id))
}

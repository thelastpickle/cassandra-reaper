package storage

// Java member                                   | Go member                                   | Notes
// IRepairUnitDao                                | RepairUnitDAO                               | Same four methods; ctx first.
// MemoryRepairUnitDao(storage)                  | NewRepairUnitDAO(db)                        | No prepared statements kept: database/sql caches per connection.
// MemoryRepairUnitDao.addRepairUnit             | SQLRepairUnitDAO.AddRepairUnit              | Not synchronized in Java; the insert is. A nil *bool in the builder compares as false.
// MemoryRepairUnitDao.updateRepairUnit          | SQLRepairUnitDAO.UpdateRepairUnit           | INSERT OR REPLACE, as in Java; referencing rows survive (see TestRepairUnitDAO_updateWithReferencingRows).
// MemoryRepairUnitDao.getRepairUnit(UUID)       | SQLRepairUnitDAO.GetRepairUnit              | Missing id: NotFoundError with Java's IllegalArgumentException text.
// MemoryRepairUnitDao.getRepairUnit(Builder)    | SQLRepairUnitDAO.FindRepairUnit             | Matches column_families, nodes and datacenters as sets, first by rowid; Java compares JSON text. SQL errors are returned; Java logged them and returned Optional.empty().
// MemoryRepairUnitDao.getRepairUnitsForCluster  | SQLRepairUnitDAO.GetRepairUnitsForCluster   |
// MemoryRepairUnitDao.deleteRepairUnit          | SQLRepairUnitDAO.DeleteRepairUnit           |
// MemoryRepairUnitDao.insertRepairUnit          | insertRepairUnit                            | Unlocked helper; callers hold db.mu.
// (reentrant getRepairUnit under a lock)        | getRepairUnit                               | Unlocked body of GetRepairUnit, for the run DAO's GetClusterRunStatuses, which holds db.mu.
// MemoryRepairUnitDao.mapRowToRepairUnit        | scanRepairUnitRow, repairUnitRow.build      | NULL repair_thread_count/timeout read as 0 (JDBC getInt).

import (
	"context"
	"database/sql"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairUnitDAO is IRepairUnitDao.
type RepairUnitDAO interface {
	AddRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, error)
	// GetRepairUnit returns a NotFoundError ("No repair unit found with id: <id>") when absent.
	GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error)
	// FindRepairUnit is Java's getRepairUnit(Builder), which returns an Optional.
	FindRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, bool, error)
	UpdateRepairUnit(ctx context.Context, u core.RepairUnit) error
}

// SQLRepairUnitDAO is MemoryRepairUnitDao.
type SQLRepairUnitDAO struct {
	db *DB
}

var _ RepairUnitDAO = (*SQLRepairUnitDAO)(nil)

// NewRepairUnitDAO returns the repair unit DAO on db.
func NewRepairUnitDAO(db *DB) *SQLRepairUnitDAO {
	return &SQLRepairUnitDAO{db: db}
}

const (
	insertRepairUnitSQL = "INSERT OR REPLACE INTO repair_unit (id, cluster_name, keyspace_name, " +
		"column_families, incremental_repair, subrange_incremental, nodes, datacenters, " +
		"blacklisted_tables, repair_thread_count, timeout) " +
		"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	getRepairUnitByIDSQL = "SELECT * FROM repair_unit WHERE id = ?"
	// Java's statement also had "AND column_families = ? AND nodes = ? AND datacenters = ?";
	// those are compared as sets in Go (plan decision 4).
	getRepairUnitByKeySQL       = "SELECT * FROM repair_unit WHERE cluster_name = ? AND keyspace_name = ? ORDER BY rowid"
	getRepairUnitsForClusterSQL = "SELECT * FROM repair_unit WHERE cluster_name = ?"
	deleteRepairUnitSQL         = "DELETE FROM repair_unit WHERE id = ?"
)

// AddRepairUnit returns the unit matching b when its incremental flags equal b's, and otherwise
// builds b with a new time UUID and inserts it.
//
// Java: MemoryRepairUnitDao.addRepairUnit
func (d *SQLRepairUnitDAO) AddRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, error) {
	existing, ok, err := d.FindRepairUnit(ctx, b)
	if err != nil {
		return core.RepairUnit{}, err
	}
	if ok && deref(b.IncrementalRepair) == existing.IncrementalRepair &&
		deref(b.SubrangeIncrementalRepair) == existing.SubrangeIncrementalRepair {
		return existing, nil
	}
	u, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairUnit{}, err
	}
	d.db.mu.Lock() // Java: insertRepairUnit is synchronized
	defer d.db.mu.Unlock()
	if err := d.insertRepairUnit(ctx, u); err != nil {
		return core.RepairUnit{}, err
	}
	return u, nil
}

// UpdateRepairUnit writes u with INSERT OR REPLACE.
//
// Java: MemoryRepairUnitDao.updateRepairUnit
func (d *SQLRepairUnitDAO) UpdateRepairUnit(ctx context.Context, u core.RepairUnit) error {
	d.db.mu.Lock() // Java: insertRepairUnit is synchronized
	defer d.db.mu.Unlock()
	return d.insertRepairUnit(ctx, u)
}

// GetRepairUnit returns the unit with id, or a NotFoundError.
//
// Java: MemoryRepairUnitDao.getRepairUnit(UUID)
func (d *SQLRepairUnitDAO) GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.getRepairUnit(ctx, id)
}

// getRepairUnit reads the unit with id, or returns a NotFoundError. The caller holds db.mu.
//
// Java: MemoryRepairUnitDao.getRepairUnit(UUID)
func (d *SQLRepairUnitDAO) getRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error) {
	rows, err := d.db.SQL.QueryContext(ctx, getRepairUnitByIDSQL, uuidToBlob(id))
	if err != nil {
		return core.RepairUnit{}, sqlError("Failed to get repair unit", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return core.RepairUnit{}, sqlError("Failed to get repair unit", err)
		}
		return core.RepairUnit{}, NotFoundError{Msg: "No repair unit found with id: " + id.String()}
	}
	r, err := scanRepairUnitRow(rows)
	if err != nil {
		return core.RepairUnit{}, sqlError("Failed to get repair unit", err)
	}
	return r.build()
}

// FindRepairUnit returns the first unit, by rowid, with b's cluster and keyspace whose
// column families, nodes and datacenters equal b's as sets.
//
// Java: MemoryRepairUnitDao.getRepairUnit(RepairUnit.Builder)
func (d *SQLRepairUnitDAO) FindRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	rows, err := d.db.SQL.QueryContext(ctx, getRepairUnitByKeySQL, b.ClusterName, b.KeyspaceName)
	if err != nil {
		return core.RepairUnit{}, false, sqlError("Failed to get repair unit by key", err)
	}
	defer rows.Close()
	cfs, nodes, dcs := sortedUnique(b.ColumnFamilies), sortedUnique(b.Nodes), sortedUnique(b.Datacenters)
	for rows.Next() {
		r, err := scanRepairUnitRow(rows)
		if err != nil {
			return core.RepairUnit{}, false, sqlError("Failed to get repair unit by key", err)
		}
		if slices.Equal(sortedUnique(r.columnFamilies), cfs) &&
			slices.Equal(sortedUnique(r.nodes), nodes) &&
			slices.Equal(sortedUnique(r.datacenters), dcs) {
			u, err := r.build()
			return u, err == nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return core.RepairUnit{}, false, sqlError("Failed to get repair unit by key", err)
	}
	return core.RepairUnit{}, false, nil
}

// GetRepairUnitsForCluster returns every unit of the cluster.
//
// Java: MemoryRepairUnitDao.getRepairUnitsForCluster
func (d *SQLRepairUnitDAO) GetRepairUnitsForCluster(ctx context.Context, clusterName string) ([]core.RepairUnit, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	rows, err := d.db.SQL.QueryContext(ctx, getRepairUnitsForClusterSQL, clusterName)
	if err != nil {
		return nil, sqlError("Failed to get repair units", err)
	}
	defer rows.Close()
	var units []core.RepairUnit
	for rows.Next() {
		r, err := scanRepairUnitRow(rows)
		if err != nil {
			return nil, sqlError("Failed to get repair units", err)
		}
		u, err := r.build()
		if err != nil {
			return nil, err
		}
		units = append(units, u)
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError("Failed to get repair units", err)
	}
	return units, nil
}

// DeleteRepairUnit deletes the unit with id. A missing id is not an error.
//
// Java: MemoryRepairUnitDao.deleteRepairUnit
func (d *SQLRepairUnitDAO) DeleteRepairUnit(ctx context.Context, id core.UUID) error {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	if _, err := d.db.SQL.ExecContext(ctx, deleteRepairUnitSQL, uuidToBlob(id)); err != nil {
		return sqlError("Failed to delete repair unit", err)
	}
	return nil
}

// insertRepairUnit runs Java's INSERT OR REPLACE. The caller holds db.mu.
//
// Java: MemoryRepairUnitDao.insertRepairUnit
func (d *SQLRepairUnitDAO) insertRepairUnit(ctx context.Context, u core.RepairUnit) error {
	_, err := d.db.SQL.ExecContext(ctx, insertRepairUnitSQL,
		uuidToBlob(u.ID),
		u.ClusterName,
		u.KeyspaceName,
		jsonStrings(u.ColumnFamilies),
		boolToInt(u.IncrementalRepair),
		boolToInt(u.SubrangeIncrementalRepair),
		jsonStrings(u.Nodes),
		jsonStrings(u.Datacenters),
		jsonStrings(u.BlacklistedTables),
		int64(u.RepairThreadCount),
		int64(u.Timeout),
	)
	if err != nil {
		return sqlError("Failed to insert repair unit", err)
	}
	return nil
}

// repairUnitRow is one repair_unit row, decoded but not yet built.
type repairUnitRow struct {
	id                                     core.UUID
	clusterName, keyspaceName              string
	columnFamilies, nodes, datacenters     []string
	blacklistedTables                      []string
	incrementalRepair, subrangeIncremental bool
	repairThreadCount, timeout             int
}

// scanRepairUnitRow reads a SELECT * row, in the column order of 001_init_schema.sql.
//
// Java: MemoryRepairUnitDao.mapRowToRepairUnit (reading part)
func scanRepairUnitRow(rows *sql.Rows) (repairUnitRow, error) {
	var (
		id                                      []byte
		clusterName, keyspaceName               sql.NullString
		cfs, nodes, dcs, blacklisted            sql.NullString
		incremental, subrange, threads, timeout sql.NullInt64
	)
	if err := rows.Scan(&id, &clusterName, &keyspaceName, &cfs, &incremental, &subrange,
		&nodes, &dcs, &blacklisted, &threads, &timeout); err != nil {
		return repairUnitRow{}, err
	}
	return repairUnitRow{
		id:                  blobToUUID(id),
		clusterName:         clusterName.String,
		keyspaceName:        keyspaceName.String,
		columnFamilies:      parseJSONStrings(cfs),
		nodes:               parseJSONStrings(nodes),
		datacenters:         parseJSONStrings(dcs),
		blacklistedTables:   parseJSONStrings(blacklisted),
		incrementalRepair:   intToBool(incremental.Int64),
		subrangeIncremental: intToBool(subrange.Int64),
		repairThreadCount:   int(threads.Int64), // NULL reads as 0, as JDBC getInt does
		timeout:             int(timeout.Int64),
	}, nil
}

// build turns the row into a RepairUnit through the core builder.
//
// Java: MemoryRepairUnitDao.mapRowToRepairUnit (builder part)
func (r repairUnitRow) build() (core.RepairUnit, error) {
	return core.NewRepairUnitBuilder().
		WithClusterName(r.clusterName).
		WithKeyspaceName(r.keyspaceName).
		WithColumnFamilies(r.columnFamilies).
		WithIncrementalRepair(r.incrementalRepair).
		WithSubrangeIncrementalRepair(r.subrangeIncremental).
		WithNodes(r.nodes).
		WithDatacenters(r.datacenters).
		WithBlacklistedTables(r.blacklistedTables).
		WithRepairThreadCount(r.repairThreadCount).
		WithTimeout(r.timeout).
		Build(r.id)
}

// sortedUnique returns a sorted, deduplicated copy of in; nil when in is empty.
func sortedUnique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}

// deref reads a builder's *bool the way Java unboxes it here: nil is false.
func deref(b *bool) bool {
	return b != nil && *b
}

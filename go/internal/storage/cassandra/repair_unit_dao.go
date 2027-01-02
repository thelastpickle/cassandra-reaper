package cassandra

// Java member (CassandraRepairUnitDao)     | Go member                         | Notes
// CassandraRepairUnitDao(timeout, session) | NewRepairUnitDAO                  | defaultTimeout is hangingRepairTimeoutMins.
// prepareStatements                        | the statement constants           | gocql prepares a statement on first use and caches it.
// repairUnits (LoadingCache)               | RepairUnitDAO.cache               | Never evicts, as Java. Deviation: UpdateRepairUnit and DeleteCluster keep it right; Java serves the old unit until it restarts.
// addRepairUnit                            | RepairUnitDAO.AddRepairUnit       | Always inserts: no search for a matching unit, unlike SQLite.
// updateRepairUnit                         | RepairUnitDAO.UpdateRepairUnit    |
// getRepairUnit(UUID), getRepairUnitImpl   | RepairUnitDAO.GetRepairUnit       | Missing: NotFoundError with Java's text.
// getRepairUnit(Builder)                   | RepairUnitDAO.FindRepairUnit      | Scans the table; every builder field counts.
// deleteRepairUnitPrepStmt                 | RepairUnitDAO.deleteRepairUnit    | Used by ClusterDAO.DeleteCluster.
// (row reading, twice in Java)             | unitRow                           | NULL booleans are false, a NULL thread count 0, a NULL timeout defaultTimeout.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const repairUnitDaoLogger = "io.cassandrareaper.storage.repairunit.CassandraRepairUnitDao"

// The columns are named where Java reads *, so that rows scan in a known order.
const (
	selectRepairUnit = "SELECT id, cluster_name, keyspace_name, column_families, incremental_repair, " +
		"subrange_incremental, nodes, datacenters, blacklisted_tables, repair_thread_count, timeout FROM repair_unit_v1"
	getRepairUnit    = selectRepairUnit + " WHERE id = ?"
	insertRepairUnit = "INSERT INTO repair_unit_v1(id, cluster_name, keyspace_name, column_families, " +
		"incremental_repair, subrange_incremental, nodes, datacenters, blacklisted_tables, " +
		"repair_thread_count, timeout) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	deleteRepairUnit = "DELETE FROM repair_unit_v1 WHERE id = ?"
)

// RepairUnitDAO is CassandraRepairUnitDao.
type RepairUnitDAO struct {
	session        *gocql.Session
	defaultTimeout int

	mu    sync.Mutex
	cache map[core.UUID]core.RepairUnit
}

var _ storage.RepairUnitDAO = (*RepairUnitDAO)(nil)

// NewRepairUnitDAO returns the DAO on session, which is open on Reaper's keyspace. defaultTimeout
// (hangingRepairTimeoutMins) is the timeout of a unit stored without one.
func NewRepairUnitDAO(defaultTimeout int, session *gocql.Session) *RepairUnitDAO {
	return &RepairUnitDAO{session: session, defaultTimeout: defaultTimeout, cache: map[core.UUID]core.RepairUnit{}}
}

// AddRepairUnit inserts b with a new time UUID.
//
// Java: CassandraRepairUnitDao.addRepairUnit
func (d *RepairUnitDAO) AddRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, error) {
	u, err := b.Build(core.NewTimeUUID())
	if err != nil {
		return core.RepairUnit{}, err
	}
	if err := d.UpdateRepairUnit(ctx, u); err != nil {
		return core.RepairUnit{}, err
	}
	return u, nil
}

// UpdateRepairUnit writes every column of u.
//
// Java: CassandraRepairUnitDao.updateRepairUnit
func (d *RepairUnitDAO) UpdateRepairUnit(ctx context.Context, u core.RepairUnit) error {
	if err := d.session.Query(insertRepairUnit, gocql.UUID(u.ID), u.ClusterName, u.KeyspaceName, u.ColumnFamilies,
		u.IncrementalRepair, u.SubrangeIncrementalRepair, u.Nodes, u.Datacenters, u.BlacklistedTables,
		u.RepairThreadCount, u.Timeout).Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		d.forget(u.ID) // a write that timed out may have been applied
		return fmt.Errorf("write repair unit %s: %w", u.ID, err)
	}
	d.remember(u)
	return nil
}

// GetRepairUnit returns the unit with id, from the cache once it was read, or a NotFoundError.
//
// Java: CassandraRepairUnitDao.getRepairUnit(UUID)
func (d *RepairUnitDAO) GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error) {
	d.mu.Lock()
	u, ok := d.cache[id]
	d.mu.Unlock()
	if ok {
		return cloneUnit(u), nil
	}
	var r unitRow
	err := d.session.Query(getRepairUnit, gocql.UUID(id)).Consistency(gocql.Quorum).ScanContext(ctx, r.dest()...)
	if errors.Is(err, gocql.ErrNotFound) {
		return core.RepairUnit{}, storage.NotFoundError{Msg: "No repair unit exists for " + id.String()}
	}
	if err != nil {
		return core.RepairUnit{}, fmt.Errorf("read repair unit %s: %w", id, err)
	}
	if u, err = r.build(d.defaultTimeout); err != nil {
		return core.RepairUnit{}, fmt.Errorf("repair unit %s: %w", id, err)
	}
	// A unit written since this read is newer: it stays in the cache.
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.cache[id]; !ok {
		d.cache[id] = cloneUnit(u)
	}
	return u, nil
}

// FindRepairUnit returns the first unit of the table whose fields all equal b's.
//
// Java: CassandraRepairUnitDao.getRepairUnit(RepairUnit.Builder)
func (d *RepairUnitDAO) FindRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, bool, error) {
	var found core.RepairUnit
	ok := false
	err := d.scan(ctx, func(r unitRow) (bool, error) {
		u, err := r.build(d.defaultTimeout)
		if err != nil {
			return false, fmt.Errorf("repair unit %s: %w", core.UUID(r.id), err)
		}
		if ok = u.With().Equal(b); ok {
			found = u
			logging.For(repairUnitDaoLogger).Info("Found matching repair unit: " + u.ID.String())
		}
		return !ok, nil
	})
	return found, ok, err
}

// scan calls f on the table's rows until it returns false or an error.
func (d *RepairUnitDAO) scan(ctx context.Context, f func(unitRow) (bool, error)) error {
	iter := d.session.Query(selectRepairUnit).Idempotent(true).IterContext(ctx)
	for more := true; more; {
		var r unitRow // new sets for each row
		if !iter.Scan(r.dest()...) {
			break
		}
		var err error
		if more, err = f(r); err != nil {
			_ = iter.Close()
			return err
		}
	}
	if err := iter.Close(); err != nil {
		return fmt.Errorf("read the repair units: %w", err)
	}
	return nil
}

// deleteRepairUnitsOf deletes every unit of the cluster.
//
// Java: CassandraClusterDao.deleteCluster (its loop on SELECT_REPAIR_UNIT)
func (d *RepairUnitDAO) deleteRepairUnitsOf(ctx context.Context, clusterName string) error {
	return d.scan(ctx, func(r unitRow) (bool, error) {
		if r.clusterName != clusterName {
			return true, nil
		}
		if err := d.session.Query(deleteRepairUnit, r.id).ExecContext(ctx); err != nil {
			return false, fmt.Errorf("delete repair unit %s: %w", core.UUID(r.id), err)
		}
		d.forget(core.UUID(r.id))
		return true, nil
	})
}

func (d *RepairUnitDAO) remember(u core.RepairUnit) {
	u = cloneUnit(u)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cache[u.ID] = u
}

func (d *RepairUnitDAO) forget(id core.UUID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.cache, id)
}

// forgetAll empties the cache.
func (d *RepairUnitDAO) forgetAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	clear(d.cache)
}

// cloneUnit copies u's sets, so that no caller shares them with the cache.
func cloneUnit(u core.RepairUnit) core.RepairUnit {
	u.ColumnFamilies, u.Nodes = slices.Clone(u.ColumnFamilies), slices.Clone(u.Nodes)
	u.Datacenters, u.BlacklistedTables = slices.Clone(u.Datacenters), slices.Clone(u.BlacklistedTables)
	return u
}

// unitRow is one row of selectRepairUnit.
type unitRow struct {
	id                                 gocql.UUID
	clusterName, keyspaceName          string
	columnFamilies, nodes, datacenters []string
	blacklistedTables                  []string
	incremental, subrange              bool
	repairThreadCount                  int
	timeout                            *int
}

func (r *unitRow) dest() []any {
	return []any{&r.id, &r.clusterName, &r.keyspaceName, &r.columnFamilies, &r.incremental, &r.subrange,
		&r.nodes, &r.datacenters, &r.blacklistedTables, &r.repairThreadCount, &r.timeout}
}

func (r *unitRow) build(defaultTimeout int) (core.RepairUnit, error) {
	timeout := defaultTimeout
	if r.timeout != nil {
		timeout = *r.timeout
	}
	return core.NewRepairUnitBuilder().
		WithClusterName(r.clusterName).
		WithKeyspaceName(r.keyspaceName).
		WithColumnFamilies(r.columnFamilies).
		WithIncrementalRepair(r.incremental).
		WithSubrangeIncrementalRepair(r.subrange).
		WithNodes(r.nodes).
		WithDatacenters(r.datacenters).
		WithBlacklistedTables(r.blacklistedTables).
		WithRepairThreadCount(r.repairThreadCount).
		WithTimeout(timeout).
		Build(core.UUID(r.id))
}

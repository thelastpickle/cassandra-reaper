package storage

// Java member                                | Go member                              | Notes
// IClusterDao                                | ClusterDAO                             | Same methods; ctx first.
// MemoryClusterDao(storage, unitDao, runDao, scheduleDao, eventsDao) | NewClusterDAO(db, units, schedules, runs) | Schedule and run DAOs through clusterScheduleStore/clusterRunStore (RGO-09 implements them). No events DAO: subscriptions are a dropped feature, deleted here with plain SQL.
// MemoryClusterDao.getClusters               | SQLClusterDAO.GetClusters              | SELECT * FROM cluster: rowid order, so a replaced row moves to the end.
// MemoryClusterDao.addCluster                | SQLClusterDAO.AddCluster               | INSERT OR REPLACE as in Java. JMX is not modeled: properties, jmx_username and jmx_password are kept from the stored row, or defaultClusterPropertiesJSON/NULL/NULL for a new name. The assert addClusterAssertions(..) is not run (assertions are off in Java production).
// MemoryClusterDao.updateCluster             | SQLClusterDAO.UpdateCluster            | Calls AddCluster, as in Java.
// MemoryClusterDao.addClusterAssertions      | SQLClusterDAO.AddClusterAssertions     | Returns an error instead of throwing; ported but not called, as in Java production.
// MemoryClusterDao.getCluster                | SQLClusterDAO.GetCluster               | Missing: NotFoundError "No cluster found with name: <symbolic name>" (Java returned null).
// MemoryClusterDao.deleteCluster             | SQLClusterDAO.DeleteCluster            | Same order: schedules, runs, subscriptions, units, cluster. The assert on leftover runs is dropped. Missing cluster: every delete still runs, then NotFoundError (Java returned null).
// MemoryClusterDao.mapRowToCluster           | scanCluster                            | Built through core.NewClusterBuilder; jmx_* and properties are not read. NULL last_contact reads as 0, so LocalDate.MIN (zero time).
// MemoryEventsDao.getEventSubscriptions(String) / deleteEventSubscription | (inline in DeleteCluster) | SELECT id ... WHERE cluster = ?, then DELETE ... WHERE id = ? per id; rows with a NULL id are skipped (Java filters getId().isPresent()).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// defaultClusterPropertiesJSON is the Jackson text Java writes in cluster.properties for a cluster
// with the default JMX port and no JMX credentials. Pinned against Java by
// TestDaoFixture_defaultPropertiesConstant.
const defaultClusterPropertiesJSON = `{"jmxPort":7199,"jmxCredentials":null}`

// ClusterDAO is IClusterDao.
type ClusterDAO interface {
	GetClusters(ctx context.Context) ([]core.Cluster, error)
	AddCluster(ctx context.Context, c core.Cluster) (bool, error)
	UpdateCluster(ctx context.Context, c core.Cluster) (bool, error)
	// GetCluster returns a NotFoundError when absent.
	GetCluster(ctx context.Context, name string) (core.Cluster, error)
	// DeleteCluster returns a NotFoundError when absent, after deleting dependents.
	DeleteCluster(ctx context.Context, name string) (core.Cluster, error)
}

// clusterScheduleStore is the part of the repair schedule DAO (RGO-09) that deleteCluster uses.
type clusterScheduleStore interface {
	GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error)
	DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
}

// clusterRunStore is the part of the repair run DAO (RGO-09) that deleteCluster uses.
type clusterRunStore interface {
	// GetRepairRunIDsForCluster: limit <= 0 means Java's Optional.empty() (1000).
	GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error)
	DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
}

// SQLClusterDAO is MemoryClusterDao.
type SQLClusterDAO struct {
	db        *DB
	units     *SQLRepairUnitDAO
	schedules clusterScheduleStore
	runs      clusterRunStore
}

var _ ClusterDAO = (*SQLClusterDAO)(nil)

// NewClusterDAO returns the cluster DAO on db.
func NewClusterDAO(db *DB, units *SQLRepairUnitDAO, schedules clusterScheduleStore, runs clusterRunStore) *SQLClusterDAO {
	return &SQLClusterDAO{db: db, units: units, schedules: schedules, runs: runs}
}

const (
	insertClusterSQL = "INSERT OR REPLACE INTO cluster (name, partitioner, seed_hosts, properties, state, " +
		"last_contact, namespace, jmx_username, jmx_password) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
	getClusterSQL     = "SELECT * FROM cluster WHERE name = ?"
	getAllClustersSQL = "SELECT * FROM cluster"
	deleteClusterSQL  = "DELETE FROM cluster WHERE name = ?"
	// Preserved columns, read before the INSERT OR REPLACE (plan decision 1).
	getClusterJmxSQL = "SELECT properties, jmx_username, jmx_password FROM cluster WHERE name = ?"
	// MemoryEventsDao statements.
	getSubscriptionIDsByClusterSQL = "SELECT id FROM diag_event_subscription WHERE cluster = ?"
	deleteSubscriptionSQL          = "DELETE FROM diag_event_subscription WHERE id = ?"
)

// GetClusters returns every cluster, in rowid order.
//
// Java: MemoryClusterDao.getClusters
func (d *SQLClusterDAO) GetClusters(ctx context.Context) ([]core.Cluster, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	rows, err := d.db.SQL.QueryContext(ctx, getAllClustersSQL)
	if err != nil {
		return nil, sqlError("Failed to get clusters", err)
	}
	defer rows.Close()
	var clusters []core.Cluster
	for rows.Next() {
		c, err := scanCluster(rows)
		if err != nil {
			return nil, err
		}
		clusters = append(clusters, c)
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError("Failed to get clusters", err)
	}
	return clusters, nil
}

// AddCluster inserts or replaces the cluster row. It reports whether a row was written.
//
// Java: MemoryClusterDao.addCluster
func (d *SQLClusterDAO) AddCluster(ctx context.Context, c core.Cluster) (bool, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	// Java: assert addClusterAssertions(cluster); not run, assertions are off in production.

	properties := sql.NullString{String: defaultClusterPropertiesJSON, Valid: true}
	var jmxUsername, jmxPassword sql.NullString
	err := d.db.SQL.QueryRowContext(ctx, getClusterJmxSQL, c.Name).Scan(&properties, &jmxUsername, &jmxPassword)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, sqlError("Failed to add cluster", err)
	}

	var partitioner any
	if c.Partitioner != "" {
		partitioner = c.Partitioner
	}
	res, err := d.db.SQL.ExecContext(ctx, insertClusterSQL,
		c.Name,
		partitioner,
		jsonStrings(c.SeedHosts),
		properties,
		c.State.String(),
		dateToMillis(c.LastContact),
		nil, // namespace not currently used
		jmxUsername,
		jmxPassword,
	)
	if err != nil {
		return false, sqlError("Failed to add cluster", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, sqlError("Failed to add cluster", err)
	}
	return n > 0, nil
}

// UpdateCluster is AddCluster: INSERT OR REPLACE handles updates.
//
// Java: MemoryClusterDao.updateCluster
func (d *SQLClusterDAO) UpdateCluster(ctx context.Context, c core.Cluster) (bool, error) {
	return d.AddCluster(ctx, c)
}

// AddClusterAssertions checks that c is not UNKNOWN and, when a cluster with the same name
// exists, that their seed hosts overlap. Java runs it only under -ea; Go never calls it.
//
// Java: MemoryClusterDao.addClusterAssertions
func (d *SQLClusterDAO) AddClusterAssertions(ctx context.Context, c core.Cluster) error {
	if c.State == core.ClusterStateUnknown {
		//lint:ignore ST1005 the text is Java's exception message
		return errors.New("Cluster should not be persisted with UNKNOWN state")
	}
	previousNodes := c.SeedHosts // there is no previous cluster with same name
	existing, err := d.GetCluster(ctx, c.Name)
	switch {
	case err == nil:
		previousNodes = existing.SeedHosts
	case !errors.Is(err, ErrNotFound):
		return err
	}
	addedNodes := c.SeedHosts
	for _, p := range previousNodes {
		for _, a := range addedNodes {
			if p == a {
				return nil
			}
		}
	}
	//lint:ignore ST1005 the text is Java's exception message
	return fmt.Errorf("Trying to add/update cluster using an existing name: %s. No nodes overlap between %s and %s",
		c.Name, strings.Join(previousNodes, ","), strings.Join(addedNodes, ","))
}

// GetCluster returns the cluster whose symbolic name equals ToSymbolicName(name), or a
// NotFoundError.
//
// Java: MemoryClusterDao.getCluster
func (d *SQLClusterDAO) GetCluster(ctx context.Context, name string) (core.Cluster, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	return d.getCluster(ctx, core.ToSymbolicName(name))
}

// getCluster reads one cluster by symbolic name. The caller holds db.mu.
func (d *SQLClusterDAO) getCluster(ctx context.Context, symbolicName string) (core.Cluster, error) {
	rows, err := d.db.SQL.QueryContext(ctx, getClusterSQL, symbolicName)
	if err != nil {
		return core.Cluster{}, sqlError("Failed to get cluster", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return core.Cluster{}, sqlError("Failed to get cluster", err)
		}
		return core.Cluster{}, NotFoundError{Msg: "No cluster found with name: " + symbolicName}
	}
	return scanCluster(rows)
}

// DeleteCluster deletes the cluster's schedules, runs, event subscriptions and repair units,
// then the cluster, and returns the cluster as it was. When the cluster does not exist every
// delete still runs and a NotFoundError is returned.
//
// Java: MemoryClusterDao.deleteCluster
func (d *SQLClusterDAO) DeleteCluster(ctx context.Context, name string) (core.Cluster, error) {
	normalizedName := core.ToSymbolicName(name)

	// Get the cluster before deleting
	cluster, getErr := d.GetCluster(ctx, normalizedName)
	if getErr != nil && !errors.Is(getErr, ErrNotFound) {
		return core.Cluster{}, getErr
	}

	// Delete related schedules
	schedules, err := d.schedules.GetRepairSchedulesForCluster(ctx, normalizedName)
	if err != nil {
		return core.Cluster{}, err
	}
	for _, s := range schedules {
		if _, _, err := d.schedules.DeleteRepairSchedule(ctx, s.ID); err != nil {
			return core.Cluster{}, err
		}
	}

	// Delete related repair runs
	runIDs, err := d.runs.GetRepairRunIDsForCluster(ctx, normalizedName, 0)
	if err != nil {
		return core.Cluster{}, err
	}
	for _, id := range runIDs {
		if _, _, err := d.runs.DeleteRepairRun(ctx, id); err != nil {
			return core.Cluster{}, err
		}
	}

	// Delete related event subscriptions
	if err := d.deleteEventSubscriptions(ctx, normalizedName); err != nil {
		return core.Cluster{}, err
	}

	// Delete related repair units. Java's assert that no run is left is dropped; a leftover run
	// makes the delete fail on the foreign key, as in Java.
	units, err := d.units.GetRepairUnitsForCluster(ctx, normalizedName)
	if err != nil {
		return core.Cluster{}, err
	}
	for _, u := range units {
		if err := d.units.DeleteRepairUnit(ctx, u.ID); err != nil {
			return core.Cluster{}, err
		}
	}

	// Delete the cluster itself (not synchronized in Java)
	if _, err := d.db.SQL.ExecContext(ctx, deleteClusterSQL, normalizedName); err != nil {
		return core.Cluster{}, sqlError("Failed to delete cluster", err)
	}
	if getErr != nil {
		return core.Cluster{}, getErr
	}
	return cluster, nil
}

// deleteEventSubscriptions deletes the cluster's diag_event_subscription rows the way
// MemoryEventsDao's getEventSubscriptions(cluster) and deleteEventSubscription(id) did, each a
// synchronized call in Java, so each statement holds db.mu.
//
// Java: MemoryEventsDao.getEventSubscriptions(String), MemoryEventsDao.deleteEventSubscription
func (d *SQLClusterDAO) deleteEventSubscriptions(ctx context.Context, clusterName string) error {
	ids, err := d.eventSubscriptionIDs(ctx, clusterName)
	if err != nil {
		return err
	}
	for _, id := range ids {
		d.db.mu.Lock()
		_, err := d.db.SQL.ExecContext(ctx, deleteSubscriptionSQL, uuidToBlob(id))
		d.db.mu.Unlock()
		if err != nil {
			return sqlError("Failed to delete event subscription", err)
		}
	}
	return nil
}

func (d *SQLClusterDAO) eventSubscriptionIDs(ctx context.Context, clusterName string) ([]core.UUID, error) {
	d.db.mu.Lock()
	defer d.db.mu.Unlock()
	rows, err := d.db.SQL.QueryContext(ctx, getSubscriptionIDsByClusterSQL, clusterName)
	if err != nil {
		return nil, sqlError("Failed to get event subscriptions", err)
	}
	defer rows.Close()
	var ids []core.UUID
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, sqlError("Failed to get event subscriptions", err)
		}
		if id := blobToUUID(b); !id.IsZero() { // Java: filter getId().isPresent()
			ids = append(ids, id)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError("Failed to get event subscriptions", err)
	}
	return ids, nil
}

// scanCluster reads a SELECT * row, in the column order of 001_init_schema.sql.
//
// Java: MemoryClusterDao.mapRowToCluster
func scanCluster(rows *sql.Rows) (core.Cluster, error) {
	var (
		name, partitioner, seedHosts, properties, state sql.NullString
		lastContact                                     sql.NullInt64
		namespace, jmxUsername, jmxPassword             sql.NullString
	)
	if err := rows.Scan(&name, &partitioner, &seedHosts, &properties, &state, &lastContact,
		&namespace, &jmxUsername, &jmxPassword); err != nil {
		return core.Cluster{}, sqlError("Failed to get cluster", err)
	}
	st, err := core.ParseClusterState(state.String)
	if err != nil {
		return core.Cluster{}, err
	}
	b := core.NewClusterBuilder().
		WithName(name.String).
		WithSeedHosts(parseJSONStrings(seedHosts)).
		WithState(st).
		WithLastContact(millisToDate(lastContact.Int64)) // NULL reads as 0: LocalDate.MIN
	if partitioner.Valid {
		b = b.WithPartitioner(partitioner.String)
	}
	return b.Build()
}

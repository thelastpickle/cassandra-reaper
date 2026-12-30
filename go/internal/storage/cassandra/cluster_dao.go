package cassandra

// Java member (CassandraClusterDao)      | Go member                        | Notes
// CassandraClusterDao(schedules, units, events, session, mapper) | NewClusterDAO | No events DAO: subscriptions are a dropped feature, deleted here with plain CQL.
// getClusters, clustersCache             | ClusterDAO.GetClusters           | Cached for 10 s, and no write refreshes it. Deviation: a failed read is returned and not cached (Java serves the old list, at first an empty one, for 10 s).
// addCluster                             | ClusterDAO.AddCluster            | No partitioner: an error, as in Java. No last contact: now. addClusterAssertions is not run (assertions are off in Java production), so it is not ported.
// addCluster (properties)                | AddCluster, defaultProperties    | JMX is not modelled: a new row gets Java's text for the defaults, an existing row keeps its own.
// updateCluster                          | ClusterDAO.UpdateCluster         |
// getCluster                             | ClusterDAO.GetCluster            | The name is not normalised, unlike SQLite. Missing: NotFoundError with Java's text.
// parseCluster                           | clusterRow.build                 | Properties are not read. Deviation: a NULL last_contact is no contact (Java throws DateTimeException).
// ZoneId.systemDefault()                 | UTC                              | Go's dates are UTC days. A row Java wrote in a zone east of UTC reads as the day before.
// deleteCluster                          | ClusterDAO.DeleteCluster         | Same order; a missing cluster fails last. Deviation: every delete is awaited and its error returned (Java does not wait for those of runs and units).

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const (
	selectCluster      = "SELECT name, partitioner, seed_hosts, state, last_contact FROM cluster"
	getCluster         = selectCluster + " WHERE name = ?"
	getProperties      = "SELECT properties FROM cluster WHERE name = ?"
	insertCluster      = "INSERT INTO cluster(name, partitioner, seed_hosts, state, last_contact) values(?, ?, ?, ?, ?)"
	insertNewCluster   = "INSERT INTO cluster(name, partitioner, seed_hosts, state, last_contact, properties) values(?, ?, ?, ?, ?, ?)"
	deleteCluster      = "DELETE FROM cluster WHERE name = ?"
	deleteRunsOf       = "DELETE FROM repair_run_by_cluster_v2 WHERE cluster_name = ?"
	selectSubscription = "SELECT id, cluster FROM diagnostic_event_subscription"
	deleteSubscription = "DELETE FROM diagnostic_event_subscription WHERE id = ?"

	// defaultProperties is what Java writes for the default JMX port and no credentials.
	defaultProperties = `{"jmxPort":7199,"jmxCredentials":null}`

	clustersMaxAge = 10 * time.Second
)

// clusterSchedules is the part of the repair schedule DAO that DeleteCluster uses.
type clusterSchedules interface {
	GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error)
	DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
}

// ClusterDAO is CassandraClusterDao.
type ClusterDAO struct {
	session   *gocql.Session
	units     *RepairUnitDAO
	schedules clusterSchedules
	clock     storage.Clock

	mu       sync.Mutex // held while the list is read, so that one caller reads it for all
	clusters []core.Cluster
	readAt   time.Time
}

var _ storage.ClusterDAO = (*ClusterDAO)(nil)

// NewClusterDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewClusterDAO(schedules clusterSchedules, units *RepairUnitDAO, session *gocql.Session, clock storage.Clock) *ClusterDAO {
	return &ClusterDAO{session: session, units: units, schedules: schedules, clock: clock}
}

// GetClusters returns every cluster, as read at most 10 seconds ago.
//
// Java: CassandraClusterDao.getClusters
func (d *ClusterDAO) GetClusters(ctx context.Context) ([]core.Cluster, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if now := d.clock.Now(); d.readAt.IsZero() || now.Sub(d.readAt) > clustersMaxAge {
		clusters, err := d.readClusters(ctx)
		if err != nil {
			return nil, err
		}
		d.clusters, d.readAt = clusters, now
	}
	out := slices.Clone(d.clusters)
	for i := range out {
		out[i].SeedHosts = slices.Clone(out[i].SeedHosts)
	}
	return out, nil
}

// forgetAll makes the next GetClusters read the list.
func (d *ClusterDAO) forgetAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clusters, d.readAt = nil, time.Time{}
}

func (d *ClusterDAO) readClusters(ctx context.Context) ([]core.Cluster, error) {
	iter := d.session.Query(selectCluster).Idempotent(true).IterContext(ctx)
	var clusters []core.Cluster
	for {
		var r clusterRow // a new set for each row
		if !iter.Scan(r.dest()...) {
			break
		}
		c, err := r.build()
		if err != nil {
			_ = iter.Close()
			return nil, err
		}
		clusters = append(clusters, c)
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the clusters: %w", err)
	}
	return clusters, nil
}

// AddCluster writes c's row, over an existing one if any.
//
// Java: CassandraClusterDao.addCluster
func (d *ClusterDAO) AddCluster(ctx context.Context, c core.Cluster) (bool, error) {
	if c.Partitioner == "" {
		return false, fmt.Errorf("cluster %s has no partitioner", c.Name)
	}
	lastContact := c.LastContact
	if lastContact.IsZero() {
		lastContact = d.clock.Now()
	}
	var properties *string
	err := d.session.Query(getProperties, c.Name).Consistency(gocql.Quorum).ScanContext(ctx, &properties)
	if err != nil && !errors.Is(err, gocql.ErrNotFound) {
		return false, fmt.Errorf("read cluster %s: %w", c.Name, err)
	}
	insert, values := insertCluster, []any{c.Name, c.Partitioner, c.SeedHosts, c.State.String(), lastContact}
	if properties == nil {
		insert, values = insertNewCluster, append(values, defaultProperties)
	}
	if err := d.session.Query(insert, values...).Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		return false, fmt.Errorf("write cluster %s: %w", c.Name, err)
	}
	return true, nil
}

// UpdateCluster is AddCluster.
//
// Java: CassandraClusterDao.updateCluster
func (d *ClusterDAO) UpdateCluster(ctx context.Context, c core.Cluster) (bool, error) {
	return d.AddCluster(ctx, c)
}

// GetCluster returns the cluster whose symbolic name is name, or a NotFoundError.
//
// Java: CassandraClusterDao.getCluster
func (d *ClusterDAO) GetCluster(ctx context.Context, name string) (core.Cluster, error) {
	var r clusterRow
	err := d.session.Query(getCluster, name).Consistency(gocql.Quorum).ScanContext(ctx, r.dest()...)
	if errors.Is(err, gocql.ErrNotFound) {
		return core.Cluster{}, storage.NotFoundError{Msg: "no such cluster: " + name}
	}
	if err != nil {
		return core.Cluster{}, fmt.Errorf("read cluster %s: %w", name, err)
	}
	return r.build()
}

// DeleteCluster deletes the cluster's schedules, its runs' index rows, its event subscriptions and
// its repair units, then the cluster, which it returns. Without such a cluster the rest is still
// deleted and the error is a NotFoundError.
//
// Java: CassandraClusterDao.deleteCluster
func (d *ClusterDAO) DeleteCluster(ctx context.Context, name string) (core.Cluster, error) {
	schedules, err := d.schedules.GetRepairSchedulesForCluster(ctx, name)
	if err != nil {
		return core.Cluster{}, err
	}
	for _, s := range schedules {
		if _, _, err := d.schedules.DeleteRepairSchedule(ctx, s.ID); err != nil {
			return core.Cluster{}, err
		}
	}
	if err := d.session.Query(deleteRunsOf, name).ExecContext(ctx); err != nil {
		return core.Cluster{}, fmt.Errorf("delete the runs of cluster %s: %w", name, err)
	}
	if err := d.deleteEventSubscriptions(ctx, name); err != nil {
		return core.Cluster{}, fmt.Errorf("delete the event subscriptions of cluster %s: %w", name, err)
	}
	if err := d.units.deleteRepairUnitsOf(ctx, name); err != nil {
		return core.Cluster{}, err
	}
	cluster, err := d.GetCluster(ctx, name)
	if err != nil {
		return core.Cluster{}, err
	}
	if err := d.session.Query(deleteCluster, name).ExecContext(ctx); err != nil {
		return core.Cluster{}, fmt.Errorf("delete cluster %s: %w", name, err)
	}
	return cluster, nil
}

// deleteEventSubscriptions deletes the cluster's diagnostic_event_subscription rows.
//
// Java: CassandraEventsDao.getEventSubscriptions(String), deleteEventSubscription
func (d *ClusterDAO) deleteEventSubscriptions(ctx context.Context, clusterName string) error {
	iter := d.session.Query(selectSubscription).IterContext(ctx)
	var (
		id      gocql.UUID
		cluster string
		ids     []gocql.UUID
	)
	for iter.Scan(&id, &cluster) {
		if cluster == clusterName {
			ids = append(ids, id)
		}
	}
	if err := iter.Close(); err != nil {
		return err
	}
	for _, id := range ids {
		if err := d.session.Query(deleteSubscription, id).ExecContext(ctx); err != nil {
			return err
		}
	}
	return nil
}

// clusterRow is one row of selectCluster.
type clusterRow struct {
	name        string
	partitioner string
	seedHosts   []string
	state       *string
	lastContact time.Time // zero when NULL
}

func (r *clusterRow) dest() []any {
	return []any{&r.name, &r.partitioner, &r.seedHosts, &r.state, &r.lastContact}
}

// build is the row as a cluster; a NULL state is UNREACHABLE.
//
// Java: CassandraClusterDao.parseCluster
func (r *clusterRow) build() (core.Cluster, error) {
	state := core.ClusterStateUnreachable
	if r.state != nil {
		var err error
		if state, err = core.ParseClusterState(*r.state); err != nil {
			return core.Cluster{}, fmt.Errorf("cluster %s: %w", r.name, err)
		}
	}
	b := core.NewClusterBuilder().WithName(r.name).WithSeedHosts(r.seedHosts).WithState(state).WithLastContact(r.lastContact)
	if r.partitioner != "" {
		b = b.WithPartitioner(r.partitioner)
	}
	c, err := b.Build()
	if err != nil {
		return core.Cluster{}, fmt.Errorf("cluster %s: %w", r.name, err)
	}
	return c, nil
}

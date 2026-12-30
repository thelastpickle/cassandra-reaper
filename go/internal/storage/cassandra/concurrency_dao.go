package cassandra

// Java member (CassandraConcurrencyDao)    | Go member                                  | Notes
// CassandraConcurrencyDao(version, instanceId, session) | NewConcurrencyDAO             |
// LEAD_DURATION                            | leadDuration                               |
// takeLead, renewLead, releaseLead         | TakeLead(TTL), RenewLead(TTL), ReleaseLead | Without the assertions: the image runs without -ea. A TTL below a second is refused or rounded up: 0 would never end.
// getLeaders                               | ConcurrencyDAO.GetLeaders                  |
// hasLeadOnSegment                         | (dropped)                                  | Only the assertion of CassandraRepairSegmentDao.updateRepairSegment calls it.
// lockRunningRepairsForNodes, renewRunningRepairsForNodes, releaseRunningRepairsForNodes | the same, setLocks | Deviation: false when not granted (Java: IllegalStateException, as it logs the result before it asks whether it was applied).
// logFailedLead                            | logRefusedLock                             |
// getLockedSegmentsForRun, getLockedNodesForRun | the same, readLocks                   |
// countRunningReapers, getRunningReapers   | the same                                   |
// CassandraStorageFacade.saveHeartbeat     | ConcurrencyDAO.SaveHeartbeat               | Waits for the write and returns its error (Java does neither).
// CassandraStorageFacade.stop              | ConcurrencyDAO.DeleteHeartbeat             |
// AppContext.REAPER_INSTANCE_ADDRESS       | reaperAddress                              |
//
// Consistency, as traced from Java: QUORUM, with SERIAL for the conditions, for the leads and to
// read the locks, LOCAL_ONE to list leaders and reapers. Deviation (decision 2026-12-30): the
// batches that lock nodes run at the QUORUM that Java prepares them at, and not at LOCAL_ONE, see
// repair_run_dao.go.

import (
	"context"
	"fmt"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

const (
	concurrencyDaoLogger = "io.cassandrareaper.storage.cassandra.CassandraConcurrencyDao"
	appContextLogger     = "io.cassandrareaper.AppContext"

	// leadDuration is how long a lead or a lock holds unless it is renewed.
	leadDuration = 90 * time.Second

	defaultInstanceAddress = "127.0.0.1"
)

const (
	takeLeadership = "INSERT INTO leader(leader_id, reaper_instance_id, reaper_instance_host, last_heartbeat) " +
		"VALUES(?, ?, ?, toTimestamp(now())) IF NOT EXISTS USING TTL ?"
	renewLeadership = "UPDATE leader USING TTL ? SET reaper_instance_id = ?, reaper_instance_host = ?, " +
		"last_heartbeat = toTimestamp(now()) WHERE leader_id = ? IF reaper_instance_id = ?"
	releaseLeadership = "DELETE FROM leader WHERE leader_id = ? IF reaper_instance_id = ?"
	selectLeaders     = "SELECT leader_id FROM leader"

	setRunningRepair = "UPDATE running_repairs USING TTL ? SET reaper_instance_host = ?, reaper_instance_id = ?, " +
		"segment_id = ? WHERE repair_id = ? AND node = ? IF reaper_instance_id = ?"
	getRunningRepairs = "SELECT node, reaper_instance_id, segment_id FROM running_repairs WHERE repair_id = ?"

	insertHeartbeat = "INSERT INTO running_reapers(reaper_instance_id, reaper_instance_host, last_heartbeat) " +
		"VALUES(?, ?, toTimestamp(now()))"
	deleteHeartbeat = "DELETE FROM running_reapers WHERE reaper_instance_id = ?"
	selectReapers   = "SELECT reaper_instance_id FROM running_reapers"
)

// ConcurrencyDAO is CassandraConcurrencyDao: how the instances of Reaper keep off each other's
// repairs. What an instance holds passes to the others when it does not renew it in time.
type ConcurrencyDAO struct {
	session    *gocql.Session
	instanceID gocql.UUID
	address    string
	leadTTL    time.Duration
}

// NewConcurrencyDAO returns the DAO of the instance on session, which is open on Reaper's keyspace.
func NewConcurrencyDAO(ctx context.Context, instanceID core.UUID, session *gocql.Session) *ConcurrencyDAO {
	return &ConcurrencyDAO{session: session, instanceID: gocql.UUID(instanceID), address: reaperAddress(ctx, localHostAddress), leadTTL: leadDuration}
}

// reaperAddress is the address of this instance that the others see, from local.
//
// Java: AppContext.Private.initialiseInstanceAddress
func reaperAddress(ctx context.Context, local func(context.Context) (string, error)) string {
	address, err := local(ctx)
	if err != nil {
		logging.For(appContextLogger).Warn("Cannot get instance address", "error", err)
		return defaultInstanceAddress
	}
	return address
}

// ttlSeconds is ttl in seconds, rounded up.
func ttlSeconds(ttl time.Duration) (int, error) {
	if ttl <= 0 {
		return 0, fmt.Errorf("a lead needs a positive duration, not %s", ttl)
	}
	return int((ttl + time.Second - 1) / time.Second), nil
}

// conditional runs a lightweight transaction, and reports whether it was applied.
func (d *ConcurrencyDAO) conditional(ctx context.Context, statement string, values ...any) (bool, error) {
	return d.session.Query(statement, values...).Consistency(gocql.Quorum).MapScanCASContext(ctx, map[string]any{})
}

// TakeLead is TakeLeadTTL for leadDuration.
//
// Java: CassandraConcurrencyDao.takeLead(UUID)
func (d *ConcurrencyDAO) TakeLead(ctx context.Context, leaderID core.UUID) (bool, error) {
	return d.TakeLeadTTL(ctx, leaderID, d.leadTTL)
}

// TakeLeadTTL takes the lead for ttl unless an instance, this one included, has it.
//
// Java: CassandraConcurrencyDao.takeLead(UUID, int)
func (d *ConcurrencyDAO) TakeLeadTTL(ctx context.Context, leaderID core.UUID, ttl time.Duration) (bool, error) {
	log := logging.For(concurrencyDaoLogger)
	log.Debug(fmt.Sprintf("Trying to take lead on segment %s", leaderID))
	seconds, err := ttlSeconds(ttl)
	if err != nil {
		return false, err
	}
	taken, err := d.conditional(ctx, takeLeadership, gocql.UUID(leaderID), d.instanceID, d.address, seconds)
	if err != nil {
		return false, fmt.Errorf("take the lead %s: %w", leaderID, err)
	}
	if taken {
		log.Debug(fmt.Sprintf("Took lead on segment %s", leaderID))
	} else {
		log.Debug(fmt.Sprintf("Could not take lead on segment %s", leaderID))
	}
	return taken, nil
}

// RenewLead is RenewLeadTTL for leadDuration.
//
// Java: CassandraConcurrencyDao.renewLead(UUID)
func (d *ConcurrencyDAO) RenewLead(ctx context.Context, leaderID core.UUID) (bool, error) {
	return d.RenewLeadTTL(ctx, leaderID, d.leadTTL)
}

// RenewLeadTTL keeps the lead for ttl from now if this instance has it.
//
// Java: CassandraConcurrencyDao.renewLead(UUID, int)
func (d *ConcurrencyDAO) RenewLeadTTL(ctx context.Context, leaderID core.UUID, ttl time.Duration) (bool, error) {
	seconds, err := ttlSeconds(ttl)
	if err != nil {
		return false, err
	}
	renewed, err := d.conditional(ctx, renewLeadership, seconds, d.instanceID, d.address, gocql.UUID(leaderID), d.instanceID)
	if err != nil {
		return false, fmt.Errorf("renew the lead %s: %w", leaderID, err)
	}
	if renewed {
		logging.For(concurrencyDaoLogger).Debug(fmt.Sprintf("Renewed lead on segment %s", leaderID))
	} else {
		logging.For(concurrencyDaoLogger).Error(fmt.Sprintf("Failed to renew lead on segment %s", leaderID))
	}
	return renewed, nil
}

// ReleaseLead gives the lead up. It is only logged when this instance does not have it.
//
// Java: CassandraConcurrencyDao.releaseLead
func (d *ConcurrencyDAO) ReleaseLead(ctx context.Context, leaderID core.UUID) error {
	log := logging.For(concurrencyDaoLogger)
	released, err := d.conditional(ctx, releaseLeadership, gocql.UUID(leaderID), d.instanceID)
	if err != nil {
		return fmt.Errorf("release the lead %s: %w", leaderID, err)
	}
	log.Info(fmt.Sprintf("Trying to release lead on segment %s for instance %s", leaderID, d.instanceID))
	if released {
		log.Info(fmt.Sprintf("Released lead on segment %s", leaderID))
	} else {
		log.Error(fmt.Sprintf("Could not release lead on segment %s", leaderID))
	}
	return nil
}

// readIDs reads the one column of query.
func (d *ConcurrencyDAO) readIDs(ctx context.Context, query string) ([]core.UUID, error) {
	iter := d.session.Query(query).IterContext(ctx)
	ids := []core.UUID{}
	for id := (gocql.UUID{}); iter.Scan(&id); {
		ids = append(ids, core.UUID(id))
	}
	return ids, iter.Close()
}

// GetLeaders returns the ids that an instance has the lead of.
//
// Java: CassandraConcurrencyDao.getLeaders
func (d *ConcurrencyDAO) GetLeaders(ctx context.Context) ([]core.UUID, error) {
	ids, err := d.readIDs(ctx, selectLeaders)
	if err != nil {
		return nil, fmt.Errorf("read the leaders: %w", err)
	}
	return ids, nil
}

// LockRunningRepairsForNodes locks all of nodes for the segment, or none if one of them is locked
// for the run, by this instance too.
//
// Java: CassandraConcurrencyDao.lockRunningRepairsForNodes
func (d *ConcurrencyDAO) LockRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, nodes []string) (bool, error) {
	segment := gocql.UUID(segmentID)
	return d.setLocks(ctx, runID, segmentID, nodes, &d.address, &d.instanceID, &segment, nil)
}

// RenewRunningRepairsForNodes keeps the locks of nodes for leadDuration from now if this instance
// has all of them.
//
// Java: CassandraConcurrencyDao.renewRunningRepairsForNodes
func (d *ConcurrencyDAO) RenewRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, nodes []string) (bool, error) {
	segment := gocql.UUID(segmentID)
	return d.setLocks(ctx, runID, segmentID, nodes, &d.address, &d.instanceID, &segment, &d.instanceID)
}

// ReleaseRunningRepairsForNodes gives the locks of nodes up if this instance has all of them.
//
// Java: CassandraConcurrencyDao.releaseRunningRepairsForNodes
func (d *ConcurrencyDAO) ReleaseRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, nodes []string) (bool, error) {
	return d.setLocks(ctx, runID, segmentID, nodes, nil, nil, nil, &d.instanceID)
}

// setLocks writes address, instance and segment to the locks of all of nodes if holder, or no one
// when nil, has every one of them. It reports whether it did.
func (d *ConcurrencyDAO) setLocks(ctx context.Context, runID, segmentID core.UUID, nodes []string,
	address *string, instance, segment, holder *gocql.UUID) (bool, error) {
	if len(nodes) == 0 {
		return true, nil
	}
	seconds, err := ttlSeconds(d.leadTTL)
	if err != nil {
		return false, err
	}
	batch := d.session.Batch(gocql.LoggedBatch).Consistency(gocql.Quorum)
	for _, node := range nodes {
		batch.Query(setRunningRepair, seconds, address, instance, segment, gocql.UUID(runID), node, holder)
	}
	row := map[string]any{}
	applied, iter, err := batch.MapExecCASContext(ctx, row)
	if err == nil {
		if !applied {
			logRefusedLock(iter, row, runID, segmentID)
		}
		err = iter.Close()
	}
	if err != nil {
		return false, fmt.Errorf("lock, renew or release the nodes of segment %s of repair run %s: %w", segmentID, runID, err)
	}
	return applied, nil
}

// logRefusedLock logs who has the nodes: row, then the rest of iter.
//
// Java: CassandraConcurrencyDao.logFailedLead
func logRefusedLock(iter *gocql.Iter, row map[string]any, runID, segmentID core.UUID) {
	log := logging.For(concurrencyDaoLogger)
	log.Debug(fmt.Sprintf("Failed taking/renewing lock for repair %s and segment %s because segments are already running for some nodes.",
		runID, segmentID))
	column := func(name string) any {
		if v, ok := row[name]; ok {
			return v
		}
		return "unknown"
	}
	for more := true; more; more = iter.MapScan(row) {
		log.Debug(fmt.Sprintf("node %v is locked by %v/%v for segment %v",
			column("node"), column("reaper_instance_host"), column("reaper_instance_id"), column("segment_id")))
		clear(row)
	}
}

// readLocks calls f with the node and the segment of each lock of the run.
func (d *ConcurrencyDAO) readLocks(ctx context.Context, runID core.UUID, f func(node string, segmentID core.UUID)) error {
	iter := d.session.Query(getRunningRepairs, gocql.UUID(runID)).Consistency(gocql.Quorum).IterContext(ctx)
	var (
		node     string
		instance *gocql.UUID // nil for a lock that was given up
		segment  gocql.UUID
	)
	for iter.Scan(&node, &instance, &segment) {
		if instance != nil {
			f(node, core.UUID(segment))
		}
	}
	if err := iter.Close(); err != nil {
		return fmt.Errorf("read the locks of repair run %s: %w", runID, err)
	}
	return nil
}

// GetLockedSegmentsForRun returns the run's segments that an instance has locks for.
//
// Java: CassandraConcurrencyDao.getLockedSegmentsForRun
func (d *ConcurrencyDAO) GetLockedSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.UUID, error) {
	segments := []core.UUID{}
	err := d.readLocks(ctx, runID, func(_ string, segmentID core.UUID) {
		if !slices.Contains(segments, segmentID) {
			segments = append(segments, segmentID)
		}
	})
	return segments, err
}

// GetLockedNodesForRun returns the nodes that an instance has locked for the run.
//
// Java: CassandraConcurrencyDao.getLockedNodesForRun
func (d *ConcurrencyDAO) GetLockedNodesForRun(ctx context.Context, runID core.UUID) ([]string, error) {
	nodes := []string{}
	err := d.readLocks(ctx, runID, func(node string, _ core.UUID) { nodes = append(nodes, node) })
	return nodes, err
}

// SaveHeartbeat makes this instance count as running for the lifetime of the table's rows, three minutes.
//
// Java: CassandraStorageFacade.saveHeartbeat
func (d *ConcurrencyDAO) SaveHeartbeat(ctx context.Context) error {
	if err := d.session.Query(insertHeartbeat, d.instanceID, d.address).ExecContext(ctx); err != nil {
		return fmt.Errorf("save the heartbeat: %w", err)
	}
	return nil
}

// DeleteHeartbeat makes this instance, which is stopping, no longer count as running.
//
// Java: CassandraStorageFacade.stop
func (d *ConcurrencyDAO) DeleteHeartbeat(ctx context.Context) error {
	if err := d.session.Query(deleteHeartbeat, d.instanceID).Idempotent(true).ExecContext(ctx); err != nil {
		return fmt.Errorf("delete the heartbeat: %w", err)
	}
	return nil
}

// GetRunningReapers returns the ids of the instances with a heartbeat.
//
// Java: CassandraConcurrencyDao.getRunningReapers
func (d *ConcurrencyDAO) GetRunningReapers(ctx context.Context) ([]core.UUID, error) {
	ids, err := d.readIDs(ctx, selectReapers)
	if err != nil {
		return nil, fmt.Errorf("read the running reapers: %w", err)
	}
	return ids, nil
}

// CountRunningReapers returns how many instances have a heartbeat, and at least 1.
//
// Java: CassandraConcurrencyDao.countRunningReapers
func (d *ConcurrencyDAO) CountRunningReapers(ctx context.Context) (int, error) {
	ids, err := d.GetRunningReapers(ctx)
	if err != nil {
		return 0, err
	}
	logging.For(concurrencyDaoLogger).Debug(fmt.Sprintf("Running reapers = %d", len(ids)))
	return max(len(ids), 1), nil
}

package cassandra

// Java member (CassandraStorageFacade)     | Go member                     | Notes
// CassandraStorageFacade(...)              | Open                          | The keyspace is checked and migrated before the main session opens on it, which makes a missing one Java's "Invalid keyspace" error.
// overrideQueryOptions, overrideRetryPolicy, overrideSchemaOptions | clusterConfig (session.go) |
// isStorageConnected                       | Storage.IsStorageConnected    | As Java: true until Close, whether or not Cassandra answers.
// (MemoryStorageFacade.isPersistent)       | Storage.IsPersistent          | Always true.
// (MemoryStorageFacade.clearDatabase)      | Storage.ClearDatabase         | Java has none on Cassandra: it empties the counterparts of the tables that SQLite's empties.
// getClusterDao, getRepairUnitDao, getRepairRunDao, getRepairScheduleDao, getRepairSegmentDao | storage.DAOs |
// getOperationsDao                         | Storage.OperationsDao         |
// lockRunningRepairsForNodes, renewRunningRepairsForNodes, releaseRunningRepairsForNodes | the same | An error is logged and gives false (storage.Store; Java throws).
// takeLead … getLockedSegmentsForRun, saveHeartbeat, countRunningReapers, getRunningReapers | ConcurrencyDAO, embedded |
// getNextFreeSegmentsForRanges             | the same                      |
// getPercentRepairedMetrics, storePercentRepairedMetric | MetricsDAO, embedded |
// purgeMetrics                             | Storage.PurgeMetrics          | Does nothing, as Java: the rows expire.
// getMetrics, storeMetrics                 | (dropped)                     | node_metrics_v3 has no caller in Go.
// getEventsDao, getSnapshotDao             | (dropped)                     | Go has neither feature.
// start                                    | (dropped)                     | Does nothing in Java.
// stop                                     | Storage.Close                 | Also closes the session, which Dropwizard does in Java.

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// lockTimeout bounds the calls whose callers have no context to give. It is well below
// leadDuration, so that a lock is renewed or given up while it holds.
const lockTimeout = 30 * time.Second

// clearedTables are the tables that ClearDatabase empties.
var clearedTables = []string{"repair_run", "repair_run_by_cluster_v2", "repair_run_by_unit", "repair_schedule_v1",
	"repair_schedule_by_cluster_and_keyspace", "repair_unit_v1", "diagnostic_event_subscription", "cluster"}

// Options are what Open needs beyond the cassandra block.
type Options struct {
	InstanceID core.UUID // this Reaper's id among the instances
	// HangingRepairTimeoutMins is the timeout of a repair unit stored without one.
	HangingRepairTimeoutMins int
	Clock                    storage.Clock // nil → the wall clock
	TLS                      *tls.Config   // required when cfg.SSL
	SkipMigration            bool          // REAPER_SKIP_SCHEMA_MIGRATION, read by the caller
	LeadWait                 time.Duration // MigrateOptions.LeadWait
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// Storage is CassandraStorageFacade: the storage that several instances of Reaper share.
type Storage struct {
	*storage.DAOs
	*concurrency
	*MetricsDAO
	session    *gocql.Session
	clusters   *ClusterDAO
	units      *RepairUnitDAO
	segments   *RepairSegmentDAO
	operations *OperationsDAO

	closeMu sync.Mutex
	closed  bool
}

// concurrency is ConcurrencyDAO under a name that Storage can embed next to its own lock calls.
type concurrency = ConcurrencyDAO

// Open connects to Cassandra, brings the keyspace to the schema that Go uses, and returns the
// storage on it. Close releases it.
//
// Java: CassandraStorageFacade.<ctor>
func Open(ctx context.Context, cfg config.Cassandra, opts Options) (*Storage, error) {
	if opts.Clock == nil {
		opts.Clock = wallClock{}
	}
	if err := MigrateKeyspace(ctx, cfg, MigrateOptions{LeadWait: opts.LeadWait, SkipMigration: opts.SkipMigration, TLS: opts.TLS}); err != nil {
		return nil, err
	}
	session, err := NewSession(cfg, SessionOptions{SessionName: "main-" + randomUUID(), TLS: opts.TLS})
	if err != nil {
		return nil, err
	}
	locks := NewConcurrencyDAO(ctx, opts.InstanceID, session)
	units := NewRepairUnitDAO(opts.HangingRepairTimeoutMins, session)
	schedules := NewRepairScheduleDAO(units, session)
	clusters := NewClusterDAO(schedules, units, session, opts.Clock)
	segments := NewRepairSegmentDAO(locks, units, session, opts.Clock)
	runs := NewRepairRunDAO(units, clusters, segments, session)
	return &Storage{
		DAOs:        storage.NewDAOs(clusters, units, runs, schedules, segments),
		concurrency: locks,
		MetricsDAO:  NewMetricsDAO(session, opts.Clock),
		session:     session,
		clusters:    clusters,
		units:       units,
		segments:    segments,
		operations:  NewOperationsDAO(session, opts.Clock),
	}, nil
}

// OperationsDao returns the DAO of the nodes' operations.
//
// Java: CassandraStorageFacade.getOperationsDao
func (s *Storage) OperationsDao() storage.OperationsDAO { return s.operations }

// setLocks runs a lock call that has no context; it is false when the call fails.
func (s *Storage) setLocks(action string, call func(context.Context, core.UUID, core.UUID, []string) (bool, error),
	runID, segmentID core.UUID, nodes []string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), lockTimeout)
	defer cancel()
	ok, err := call(ctx, runID, segmentID, nodes)
	if err != nil {
		logging.For(storageFacadeLogger).Error(fmt.Sprintf("Failed to %s the nodes of segment %s of repair run %s", action, segmentID, runID), "error", err)
		return false
	}
	return ok
}

// LockRunningRepairsForNodes locks all of nodes for the segment, or none of them and returns false.
//
// Java: CassandraStorageFacade.lockRunningRepairsForNodes
func (s *Storage) LockRunningRepairsForNodes(runID, segmentID core.UUID, nodes []string) bool {
	return s.setLocks("lock", s.concurrency.LockRunningRepairsForNodes, runID, segmentID, nodes)
}

// RenewRunningRepairsForNodes keeps the locks of nodes; false unless this instance has them all.
//
// Java: CassandraStorageFacade.renewRunningRepairsForNodes
func (s *Storage) RenewRunningRepairsForNodes(runID, segmentID core.UUID, nodes []string) bool {
	return s.setLocks("renew the locks of", s.concurrency.RenewRunningRepairsForNodes, runID, segmentID, nodes)
}

// ReleaseRunningRepairsForNodes releases the locks of nodes; false unless this instance has them all.
//
// Java: CassandraStorageFacade.releaseRunningRepairsForNodes
func (s *Storage) ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, nodes []string) bool {
	return s.setLocks("release the locks of", s.concurrency.ReleaseRunningRepairsForNodes, runID, segmentID, nodes)
}

// GetNextFreeSegmentsForRanges returns the segments of the run that may start, within ranges.
//
// Java: CassandraStorageFacade.getNextFreeSegmentsForRanges
func (s *Storage) GetNextFreeSegmentsForRanges(ctx context.Context, runID core.UUID, ranges []core.RingRange) ([]core.RepairSegment, error) {
	return s.segments.GetNextFreeSegmentsForRanges(ctx, runID, ranges)
}

// PurgeMetrics does nothing: the metrics expire.
//
// Java: CassandraStorageFacade.purgeMetrics
func (s *Storage) PurgeMetrics(context.Context) error { return nil }

// IsStorageConnected reports whether the session is open: true from Open until Close.
//
// Java: CassandraStorageFacade.isStorageConnected
func (s *Storage) IsStorageConnected() bool { return !s.session.Closed() }

// IsPersistent is true: Cassandra keeps what is stored.
func (s *Storage) IsPersistent() bool { return true }

// ClearDatabase empties the tables of clusters, units, runs, schedules and event subscriptions,
// and forgets what this instance has cached of them. As on SQLite, locks and percent-repaired
// metrics stay. It is for the test harness.
func (s *Storage) ClearDatabase(ctx context.Context) error {
	for _, table := range clearedTables {
		if err := s.session.Query("TRUNCATE " + table).ExecContext(ctx); err != nil {
			return fmt.Errorf("clear the table %s: %w", table, err)
		}
	}
	s.clusters.forgetAll()
	s.units.forgetAll()
	return nil
}

// Close takes this instance off the running reapers and closes the session. Later calls do nothing
// and return nil.
//
// Java: CassandraStorageFacade.stop
func (s *Storage) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	logging.For(storageFacadeLogger).Info("Reaper is stopping, removing this instance from running reapers...")
	ctx, cancel := context.WithTimeout(context.Background(), lockTimeout)
	defer cancel()
	err := s.DeleteHeartbeat(ctx)
	s.session.Close()
	return err
}

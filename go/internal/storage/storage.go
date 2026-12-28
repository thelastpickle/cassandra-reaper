package storage

// Java member                                       | Go member                                  | Notes
// IStorageDao                                       | Store (store.go)                           | The interface the engine, API and app hold; methods as callers use them.
// IStorageDao / MemoryStorageFacade                 | Storage                                    | The SQLite Store.
// MemoryStorageFacade.DEFAULT_LEAD_TTL              | DefaultLeadTTL                             | 90 000 ms.
// MemoryStorageFacade(path, leadTime) and overloads | NewStorage(dir, Options)                   | Options.LeadTTL 0 is DEFAULT_LEAD_TTL; Options.Clock nil is the wall clock. Opens through Open; the EclipseStore migration is dropped (RGO-07).
// ReplicaLockManagerWithTtl's scheduler thread      | Storage.cleanupLoop                        | A 1s ticker goroutine, stopped by Close (Java's pool never stops).
// MemoryStorageFacade.isStorageConnected            | Storage.IsStorageConnected                 | True from NewStorage until Close (Java: !isClosed()); no ping.
// MemoryStorageFacade.addClusterAssertions          | (dropped: unused private helper)           |
// MemoryStorageFacade.getPercentRepairedMetrics     | Storage.GetPercentRepairedMetrics          | In memory (PercentRepairedStore), as in Java.
// MemoryStorageFacade.storePercentRepairedMetric    | Storage.StorePercentRepairedMetric         |
// MemoryStorageFacade.start                         | (dropped: no-op Dropwizard Managed hook)    |
// MemoryStorageFacade.stop                          | Storage.Close                              | Also stops lock cleanup. Idempotent: later calls return nil.
// MemoryStorageFacade.getSqliteConnection           | (dropped: callers never touch *sql.DB)     |
// MemoryStorageFacade.isPersistent                  | Storage.IsPersistent                       |
// MemoryStorageFacade.clearDatabase                 | Storage.ClearDatabase                      | Holds db.mu (Java synchronized (connection)). Returns the error Java throws.
// IStorageDao.getEventsDao                          | (dropped: diagnostic events)               | The diag_event_subscription table stays; ClearDatabase still empties it.
// IStorageDao.getSnapshotDao                        | (dropped: snapshots)                       |
// IDistributedStorage (all members)                 | Distributed (store.go)                     | Declared in store.go; implemented by the Cassandra storage, not by SQLite.
// storage instanceof IDistributedStorage            | AsDistributed (store.go)                   |
// IDistributedMetrics.getMetrics / storeMetrics     | (dropped: no caller in Go; spec Goal 3)    |
// IOperationsDao (all members)                      | OperationsDAO (store.go)                   | Declared in store.go; implemented by the Cassandra storage, not by SQLite.
// OpType                                            | OpType (store.go)                          | Values are Java's getName(): "streaming", "compaction".
// MemoryStorageFacade.getRepairRunDao               | Storage.RepairRunDao                       |
// MemoryStorageFacade.getRepairSegmentDao           | Storage.RepairSegmentDao                   |
// MemoryStorageFacade.getRepairUnitDao              | Storage.RepairUnitDao                      |
// MemoryStorageFacade.getRepairScheduleDao          | Storage.RepairScheduleDao                  |
// MemoryStorageFacade.getClusterDao                 | Storage.ClusterDao                         | All five DAO accessors return the WithFaults wrapper when one is set (tests only).
// MemoryStorageFacade.lockRunningRepairsForNodes    | Storage.LockRunningRepairsForNodes         |
// MemoryStorageFacade.renewRunningRepairsForNodes   | Storage.RenewRunningRepairsForNodes        |
// MemoryStorageFacade.releaseRunningRepairsForNodes | Storage.ReleaseRunningRepairsForNodes      | Logs Java's Info line first.
// MemoryStorageFacade.getLockedSegmentsForRun       | Storage.GetLockedSegmentsForRun            | Sorted copy.
// MemoryStorageFacade.getLockedNodesForRun          | Storage.GetLockedNodesForRun               | Lock keys (replica + runID), sorted copy.
//
// Locking: the replica lock manager has its own mutex and never takes db.mu, so DAO methods
// holding db.mu may read locks (GetNextFreeSegments) without deadlock.

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// memoryStorageFacadeLogger is the Java logger name of the code ported from MemoryStorageFacade.
const memoryStorageFacadeLogger = "io.cassandrareaper.storage.MemoryStorageFacade"

// DefaultLeadTTL is MemoryStorageFacade.DEFAULT_LEAD_TTL, the default time to live of the
// replica locks taken for a segment.
const DefaultLeadTTL = 90_000 * time.Millisecond

// lockCleanupInterval is the period of Java's scheduleAtFixedRate(cleanupExpiredLocks, 1, 1, SECONDS).
const lockCleanupInterval = time.Second

// Options configures NewStorage.
type Options struct {
	LeadTTL time.Duration // 0 → DefaultLeadTTL
	Clock   Clock         // nil → the wall clock
}

// Storage is MemoryStorageFacade: the SQLite database, its DAOs, the per-run replica locks and
// the in-memory percent-repaired metrics.
type Storage struct {
	db        *DB
	locks     *ReplicaLockManager
	metrics   PercentRepairedStore
	units     *SQLRepairUnitDAO
	segments  *SQLRepairSegmentDAO
	runs      *SQLRepairRunDAO
	schedules *SQLRepairScheduleDAO
	clusters  *SQLClusterDAO
	faults    atomic.Pointer[Faults] // WithFaults; nil when none

	connected   atomic.Bool
	closeMu     sync.Mutex
	closed      bool
	stopCleanup context.CancelFunc
	cleanupDone chan struct{} // closed when the cleanup goroutine has exited
}

// NewStorage opens dir/reaper.db (in-memory when dir is ""), wires the DAOs and starts the lock
// cleanup goroutine. Close releases both.
//
// Java: MemoryStorageFacade.<ctor>
func NewStorage(dir string, opts Options) (*Storage, error) {
	logging.For(memoryStorageFacadeLogger).Info(fmt.Sprintf("Using memory storage backend with SQLite. Persistence storage path: %s", dir))
	if opts.LeadTTL == 0 {
		opts.LeadTTL = DefaultLeadTTL
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	db, err := Open(dir)
	if err != nil {
		return nil, err
	}
	s := &Storage{db: db, locks: NewReplicaLockManager(opts.LeadTTL, opts.Clock)}
	s.units = NewRepairUnitDAO(db)
	s.segments = NewRepairSegmentDAO(db, s.locks)
	s.runs = NewRepairRunDAO(db, s.units, s.segments)
	s.schedules = NewRepairScheduleDAO(db, s.units)
	s.clusters = NewClusterDAO(db, s.units, s.schedules, s.runs)

	ctx, cancel := context.WithCancel(context.Background())
	s.stopCleanup = cancel
	s.cleanupDone = make(chan struct{})
	go s.cleanupLoop(ctx)
	s.connected.Store(true)
	return s, nil
}

// cleanupLoop runs CleanupExpiredLocks every second until ctx is done.
//
// Java: ReplicaLockManagerWithTtl.<ctor> (lockCleanupScheduler)
func (s *Storage) cleanupLoop(ctx context.Context) {
	defer close(s.cleanupDone)
	t := time.NewTicker(lockCleanupInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.locks.CleanupExpiredLocks()
		}
	}
}

// ClusterDao returns the cluster DAO.
//
// Java: MemoryStorageFacade.getClusterDao
func (s *Storage) ClusterDao() ClusterDAO {
	if f := s.faults.Load(); f != nil && f.ClusterDao != nil {
		return f.ClusterDao(s.clusters)
	}
	return s.clusters
}

// RepairUnitDao returns the repair unit DAO.
//
// Java: MemoryStorageFacade.getRepairUnitDao
func (s *Storage) RepairUnitDao() RepairUnitDAO {
	if f := s.faults.Load(); f != nil && f.RepairUnitDao != nil {
		return f.RepairUnitDao(s.units)
	}
	return s.units
}

// RepairRunDao returns the repair run DAO.
//
// Java: MemoryStorageFacade.getRepairRunDao
func (s *Storage) RepairRunDao() RepairRunDAO {
	if f := s.faults.Load(); f != nil && f.RepairRunDao != nil {
		return f.RepairRunDao(s.runs)
	}
	return s.runs
}

// RepairScheduleDao returns the repair schedule DAO.
//
// Java: MemoryStorageFacade.getRepairScheduleDao
func (s *Storage) RepairScheduleDao() RepairScheduleDAO {
	if f := s.faults.Load(); f != nil && f.RepairScheduleDao != nil {
		return f.RepairScheduleDao(s.schedules)
	}
	return s.schedules
}

// RepairSegmentDao returns the repair segment DAO.
//
// Java: MemoryStorageFacade.getRepairSegmentDao
func (s *Storage) RepairSegmentDao() RepairSegmentDAO {
	if f := s.faults.Load(); f != nil && f.RepairSegmentDao != nil {
		return f.RepairSegmentDao(s.segments)
	}
	return s.segments
}

// LockRunningRepairsForNodes locks replicas for segmentID of runID; false if any of them is
// already locked, unexpired, for runID.
//
// Java: MemoryStorageFacade.lockRunningRepairsForNodes
func (s *Storage) LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	return s.locks.LockRunningRepairsForNodes(runID, segmentID, replicas)
}

// RenewRunningRepairsForNodes extends the locks of replicas; false unless all of them hold an
// unexpired lock of runID.
//
// Java: MemoryStorageFacade.renewRunningRepairsForNodes
func (s *Storage) RenewRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	return s.locks.RenewRunningRepairsForNodes(runID, segmentID, replicas)
}

// ReleaseRunningRepairsForNodes releases the locks of replicas. It always returns true.
//
// Java: MemoryStorageFacade.releaseRunningRepairsForNodes
func (s *Storage) ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	logging.For(memoryStorageFacadeLogger).Info(fmt.Sprintf("Releasing locks for runId: %s, segmentId: %s, replicas: %s",
		runID, segmentID, javaSet(replicas)))
	return s.locks.ReleaseRunningRepairsForNodes(runID, segmentID, replicas)
}

// GetLockedSegmentsForRun returns the segments of runID holding locks, sorted by UUID.Compare.
//
// Java: MemoryStorageFacade.getLockedSegmentsForRun
func (s *Storage) GetLockedSegmentsForRun(runID core.UUID) []core.UUID {
	return s.locks.GetLockedSegmentsForRun(runID)
}

// GetLockedNodesForRun returns the lock keys (replica + runID) of runID, sorted.
//
// Java: MemoryStorageFacade.getLockedNodesForRun
func (s *Storage) GetLockedNodesForRun(runID core.UUID) []string {
	return s.locks.GetLockedNodesForRun(runID)
}

// GetPercentRepairedMetrics returns the stored metrics of clusterName and scheduleID, sorted by
// node. since is ignored, as in Java.
//
// Java: MemoryStorageFacade.getPercentRepairedMetrics
func (s *Storage) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric {
	return s.metrics.GetPercentRepairedMetrics(clusterName, scheduleID, since)
}

// StorePercentRepairedMetric stores m, replacing the metric of the same node.
//
// Java: MemoryStorageFacade.storePercentRepairedMetric
func (s *Storage) StorePercentRepairedMetric(m core.PercentRepairedMetric) {
	s.metrics.StorePercentRepairedMetric(m)
}

// IsStorageConnected reports whether the Storage is open: true from NewStorage until Close.
//
// Java: MemoryStorageFacade.isStorageConnected
func (s *Storage) IsStorageConnected() bool { return s.connected.Load() }

// IsPersistent reports whether the database is a file.
//
// Java: MemoryStorageFacade.isPersistent
func (s *Storage) IsPersistent() bool { return s.db.Path != "" }

// ClearDatabase deletes every row of every table, keeping the schema. It touches neither the
// replica locks nor the percent-repaired metrics, as in Java. It is for the test harness.
//
// Java: MemoryStorageFacade.clearDatabase
func (s *Storage) ClearDatabase(ctx context.Context) error {
	const msg = "Failed to clear database"
	log := logging.For(memoryStorageFacadeLogger)
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	fail := func(err error) error {
		log.Error(msg, "error", err)
		return sqlError(msg, err)
	}
	// Temporarily disable foreign keys for cleanup. The single connection makes the PRAGMA apply
	// to the statements below.
	stmts := []string{
		"PRAGMA foreign_keys = OFF",
		"DELETE FROM repair_segment",
		"DELETE FROM repair_run",
		"DELETE FROM repair_schedule",
		"DELETE FROM repair_unit",
		"DELETE FROM diag_event_subscription",
		"DELETE FROM cluster",
		"PRAGMA foreign_keys = ON",
	}
	for _, q := range stmts {
		if _, err := s.db.SQL.ExecContext(ctx, q); err != nil {
			return fail(err)
		}
	}
	var total int
	if err := s.db.SQL.QueryRowContext(ctx, "SELECT "+
		"(SELECT COUNT(*) FROM cluster) + "+
		"(SELECT COUNT(*) FROM repair_unit) + "+
		"(SELECT COUNT(*) FROM repair_run) + "+
		"(SELECT COUNT(*) FROM repair_schedule) + "+
		"(SELECT COUNT(*) FROM repair_segment) + "+
		"(SELECT COUNT(*) FROM diag_event_subscription) as total").Scan(&total); err != nil {
		return fail(err)
	}
	if total > 0 {
		log.Error(fmt.Sprintf("Database clear FAILED - %d rows still remain after DELETE!", total))
	} else {
		log.Info("Database cleared and verified - 0 rows remaining")
	}
	return nil
}

// Close stops the lock cleanup and closes the database. Later calls do nothing and return nil.
//
// Java: MemoryStorageFacade.stop
func (s *Storage) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.connected.Store(false)
	s.stopCleanup()
	<-s.cleanupDone
	if err := s.db.Close(); err != nil {
		logging.For(memoryStorageFacadeLogger).Error("Error closing SQLite connection", "error", err)
		return err
	}
	logging.For(memoryStorageFacadeLogger).Info("SQLite connection closed")
	return nil
}

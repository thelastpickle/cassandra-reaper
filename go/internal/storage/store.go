package storage

import (
	"context"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// Store is IStorageDao as Go uses it: what the engine, the API and the app call on their
// storage. *Storage (SQLite) and the Cassandra storage implement it.
//
// The calls that take locks and the percent-repaired calls keep the SQLite signatures (no context, no error), as
// Java's do: an implementation that does I/O bounds them itself and returns the fail-safe value
// (false, or an empty slice) on failure.
//
// Java: IStorageDao
type Store interface {
	// Java: IStorageDao.getClusterDao
	ClusterDao() ClusterDAO
	// Java: IStorageDao.getRepairUnitDao
	RepairUnitDao() RepairUnitDAO
	// Java: IStorageDao.getRepairRunDao
	RepairRunDao() RepairRunDAO
	// Java: IStorageDao.getRepairScheduleDao
	RepairScheduleDao() RepairScheduleDAO
	// Java: IStorageDao.getRepairSegmentDao
	RepairSegmentDao() RepairSegmentDAO
	// Java: IStorageDao.lockRunningRepairsForNodes
	LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
	// Java: IStorageDao.renewRunningRepairsForNodes
	// An error is not "lost": the locks may still be held, and renewed by the next call.
	RenewRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, replicas []string) (bool, error)
	// Java: IStorageDao.releaseRunningRepairsForNodes
	ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
	// Java: IStorageDao.getLockedSegmentsForRun
	// An error is not "no locks": the segments of another instance would look abandoned.
	GetLockedSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.UUID, error)
	// Java: IMetricsDao.getPercentRepairedMetrics
	GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric
	// Java: IMetricsDao.storePercentRepairedMetric
	StorePercentRepairedMetric(m core.PercentRepairedMetric)
	// Java: IStorageDao.isStorageConnected
	IsStorageConnected() bool
	// Java: MemoryStorageFacade.isPersistent
	IsPersistent() bool
	// Java: MemoryStorageFacade.clearDatabase
	ClearDatabase(ctx context.Context) error
	// Java: Managed.stop
	Close() error
}

// Distributed is IDistributedStorage minus what Go dropped (IDistributedMetrics: no caller).
// A storage shared by several Reaper instances implements it; SQLite does not. Its methods
// take a context and return the error Java throws unchecked.
//
// Java: IDistributedStorage
type Distributed interface {
	// Java: IDistributedStorage.takeLead(UUID)
	TakeLead(ctx context.Context, leaderID core.UUID) (bool, error)
	// Java: IDistributedStorage.takeLead(UUID, int); Java's ttl is in seconds.
	TakeLeadTTL(ctx context.Context, leaderID core.UUID, ttl time.Duration) (bool, error)
	// Java: IDistributedStorage.renewLead(UUID)
	RenewLead(ctx context.Context, leaderID core.UUID) (bool, error)
	// Java: IDistributedStorage.renewLead(UUID, int); Java's ttl is in seconds.
	RenewLeadTTL(ctx context.Context, leaderID core.UUID, ttl time.Duration) (bool, error)
	// Java: IDistributedStorage.getLeaders
	GetLeaders(ctx context.Context) ([]core.UUID, error)
	// Java: IDistributedStorage.releaseLead
	ReleaseLead(ctx context.Context, leaderID core.UUID) error
	// Java: IDistributedStorage.countRunningReapers
	CountRunningReapers(ctx context.Context) (int, error)
	// Java: IDistributedStorage.getRunningReapers
	GetRunningReapers(ctx context.Context) ([]core.UUID, error)
	// Java: IDistributedStorage.saveHeartbeat
	SaveHeartbeat(ctx context.Context) error
	// Java: IDistributedStorage.getNextFreeSegmentsForRanges
	GetNextFreeSegmentsForRanges(ctx context.Context, runID core.UUID, ranges []core.RingRange) ([]core.RepairSegment, error)
	// Java: IDistributedStorage.purgeMetrics
	PurgeMetrics(ctx context.Context) error
	// Java: IDistributedStorage.getOperationsDao
	OperationsDao() OperationsDAO
}

// OperationsDAO stores the JSON of a node's streaming or compaction operations.
//
// Java: IOperationsDao
type OperationsDAO interface {
	// Java: IOperationsDao.storeOperations
	StoreOperations(ctx context.Context, clusterName string, opType OpType, host, operationsJSON string) error
	// Java: IOperationsDao.listOperations
	ListOperations(ctx context.Context, clusterName string, opType OpType, host string) (string, error)
	// Java: IOperationsDao.purgeNodeOperations
	PurgeNodeOperations(ctx context.Context) error
}

// OpType is the kind of node operation. Its value is Java's getName(), which is what the
// storage writes.
//
// Java: OpType
type OpType string

const (
	// Java: OpType.OP_STREAMING
	OpStreaming OpType = "streaming"
	// Java: OpType.OP_COMPACTION
	OpCompaction OpType = "compaction"
)

// AsDistributed returns s as a Distributed and true when it is one, else nil and false
// (also for a nil s).
//
// Java: storage instanceof IDistributedStorage, then the cast
func AsDistributed(s Store) (Distributed, bool) {
	d, ok := s.(Distributed) // nil s: (nil, false)
	return d, ok
}

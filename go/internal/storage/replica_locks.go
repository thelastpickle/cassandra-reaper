package storage

// Java member                                        | Go member                                         | Notes
// ReplicaLockManagerWithTtl(ttlMilliSeconds)         | NewReplicaLockManager(ttl, clock)                 | Starts no cleanup; Storage drives CleanupExpiredLocks every second. Time comes from clock.
// ReplicaLockManagerWithTtl.lock (ReentrantLock)     | ReplicaLockManager.mu                             | Own mutex, never db.mu.
// ReplicaLockManagerWithTtl.replicaLocks             | ReplicaLockManager.replicaLocks                   | Key replica + runID.String().
// ReplicaLockManagerWithTtl.repairRunToSegmentLocks  | ReplicaLockManager.runSegments                    |
// ReplicaLockManagerWithTtl.getReplicaLockKey        | replicaLockKey                                    |
// ReplicaLockManagerWithTtl.lockRunningRepairsForNodes | ReplicaLockManager.LockRunningRepairsForNodes   | Replicas are a set: duplicates are ignored.
// ReplicaLockManagerWithTtl.renewRunningRepairsForNodes | ReplicaLockManager.RenewRunningRepairsForNodes |
// ReplicaLockManagerWithTtl.releaseRunningRepairsForNodes | ReplicaLockManager.ReleaseRunningRepairsForNodes | Always true, as in Java.
// ReplicaLockManagerWithTtl.getLockedSegmentsForRun  | ReplicaLockManager.GetLockedSegmentsForRun        | Takes mu (Java reads unlocked); a copy sorted by UUID.Compare.
// ReplicaLockManagerWithTtl.cleanupExpiredLocks      | ReplicaLockManager.CleanupExpiredLocks            | A run's segments are all dropped once no replica lock of the run remains, as in Java.
// ReplicaLockManagerWithTtl.LockInfo                 | lockInfo                                          | Expiration in epoch millis.
// ReplicaLockManagerWithTtl.getLockedNodesForRun     | ReplicaLockManager.GetLockedNodesForRun           | Takes mu (Java reads unlocked); lock keys, sorted copy. Expired keys not yet cleaned up are included, as in Java.

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// replicaLockManagerWithTtlLogger is the Java logger name of the code ported from ReplicaLockManagerWithTtl.
const replicaLockManagerWithTtlLogger = "io.cassandrareaper.storage.memory.ReplicaLockManagerWithTtl"

// lockInfo is ReplicaLockManagerWithTtl.LockInfo.
type lockInfo struct {
	runID      core.UUID
	expiration int64 // epoch millis
}

// ReplicaLockManager is ReplicaLockManagerWithTtl: per-run replica locks with a TTL. They keep
// two segments of one run off the same replica; they are not multi-instance coordination.
type ReplicaLockManager struct {
	ttl   int64 // millis
	clock Clock

	mu           sync.Mutex
	replicaLocks map[string]lockInfo
	runSegments  map[core.UUID]map[core.UUID]struct{}
}

var _ lockedNodesSource = (*ReplicaLockManager)(nil)

// NewReplicaLockManager returns a lock manager whose locks expire ttl after they are taken or
// renewed, by clock. It starts no goroutine: the owner calls CleanupExpiredLocks.
//
// Java: ReplicaLockManagerWithTtl.<ctor>
func NewReplicaLockManager(ttl time.Duration, clock Clock) *ReplicaLockManager {
	return &ReplicaLockManager{
		ttl:          ttl.Milliseconds(),
		clock:        clock,
		replicaLocks: map[string]lockInfo{},
		runSegments:  map[core.UUID]map[core.UUID]struct{}{},
	}
}

// Java: ReplicaLockManagerWithTtl.getReplicaLockKey
func replicaLockKey(replica string, runID core.UUID) string {
	return replica + runID.String()
}

// replicaSet de-duplicates replicas, as Java receives a Set.
func replicaSet(replicas []string) []string {
	out := slices.Clone(replicas)
	slices.Sort(out)
	return slices.Compact(out)
}

// javaSet renders strings as Java's Set.toString does, in sorted order.
func javaSet(s []string) string {
	s = replicaSet(s)
	return "[" + strings.Join(s, ", ") + "]"
}

// addSegment is repairRunToSegmentLocks.computeIfAbsent(runId, ...).add(segmentId). Holds mu.
func (m *ReplicaLockManager) addSegment(runID, segmentID core.UUID) {
	segs, ok := m.runSegments[runID]
	if !ok {
		segs = map[core.UUID]struct{}{}
		m.runSegments[runID] = segs
	}
	segs[segmentID] = struct{}{}
}

// LockRunningRepairsForNodes locks replicas for segmentID of runID. It fails if any of them
// holds an unexpired lock of the same run.
//
// Java: ReplicaLockManagerWithTtl.lockRunningRepairsForNodes
func (m *ReplicaLockManager) LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now().UnixMilli()
	replicas = replicaSet(replicas)
	for _, r := range replicas {
		if info, ok := m.replicaLocks[replicaLockKey(r, runID)]; ok && info.expiration > now && info.runID == runID {
			logging.For(replicaLockManagerWithTtlLogger).Debug(fmt.Sprintf("One of the replicas is already locked by another segment for runId: %s", runID))
			return false
		}
	}
	exp := now + m.ttl
	for _, r := range replicas {
		m.replicaLocks[replicaLockKey(r, runID)] = lockInfo{runID: runID, expiration: exp}
	}
	m.addSegment(runID, segmentID)
	return true
}

// RenewRunningRepairsForNodes extends the locks of replicas. It fails unless every one of them
// holds an unexpired lock of runID.
//
// Java: ReplicaLockManagerWithTtl.renewRunningRepairsForNodes
func (m *ReplicaLockManager) RenewRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now().UnixMilli()
	replicas = replicaSet(replicas)
	for _, r := range replicas {
		info, ok := m.replicaLocks[replicaLockKey(r, runID)]
		if !ok || info.runID != runID || info.expiration <= now {
			return false
		}
	}
	exp := now + m.ttl
	for _, r := range replicas {
		m.replicaLocks[replicaLockKey(r, runID)] = lockInfo{runID: runID, expiration: exp}
	}
	m.addSegment(runID, segmentID)
	return true
}

// ReleaseRunningRepairsForNodes removes the locks of replicas and segmentID from runID's
// segments. It always returns true.
//
// Java: ReplicaLockManagerWithTtl.releaseRunningRepairsForNodes
func (m *ReplicaLockManager) ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	log := logging.For(replicaLockManagerWithTtlLogger)
	replicas = replicaSet(replicas)
	for _, r := range replicas {
		log.Debug(fmt.Sprintf("releasing lock for replica: %s", replicaLockKey(r, runID)))
	}
	for _, r := range replicas {
		delete(m.replicaLocks, replicaLockKey(r, runID))
	}
	log.Debug(fmt.Sprintf("Locked replicas after release: %s", javaSet(m.lockKeys(func(lockInfo) bool { return true }))))
	if segs, ok := m.runSegments[runID]; ok {
		delete(segs, segmentID)
		if len(segs) == 0 {
			delete(m.runSegments, runID)
		}
	}
	return true
}

// GetLockedSegmentsForRun returns the segments holding locks of runID, sorted by UUID.Compare.
//
// Java: ReplicaLockManagerWithTtl.getLockedSegmentsForRun
func (m *ReplicaLockManager) GetLockedSegmentsForRun(runID core.UUID) []core.UUID {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.UUID, 0, len(m.runSegments[runID]))
	for id := range m.runSegments[runID] {
		out = append(out, id)
	}
	slices.SortFunc(out, core.UUID.Compare)
	return out
}

// CleanupExpiredLocks removes expired locks, then the segments of every run with no lock left.
//
// Java: ReplicaLockManagerWithTtl.cleanupExpiredLocks
func (m *ReplicaLockManager) CleanupExpiredLocks() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now().UnixMilli()
	active := map[core.UUID]bool{}
	for k, info := range m.replicaLocks {
		if info.expiration <= now {
			delete(m.replicaLocks, k)
		} else {
			active[info.runID] = true
		}
	}
	for runID := range m.runSegments {
		if !active[runID] {
			delete(m.runSegments, runID)
		}
	}
}

// GetLockedNodesForRun returns the lock keys (replica + runID) held for runID, sorted. It
// implements lockedNodesSource and never takes db.mu.
//
// Java: ReplicaLockManagerWithTtl.getLockedNodesForRun
func (m *ReplicaLockManager) GetLockedNodesForRun(runID core.UUID) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lockKeys(func(info lockInfo) bool { return info.runID == runID })
}

// lockKeys returns the sorted keys whose lock matches keep. Holds mu.
func (m *ReplicaLockManager) lockKeys(keep func(lockInfo) bool) []string {
	out := []string{}
	for k, info := range m.replicaLocks {
		if keep(info) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

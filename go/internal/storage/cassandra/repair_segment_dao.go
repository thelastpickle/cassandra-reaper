package cassandra

// Java member (CassandraRepairSegmentDao)  | Go member                                            | Notes
// insertRepairSegmentPrepStmt, insertRepairSegmentIncrementalPrepStmt | segmentInsert             | A segment with a coordinator host is an incremental one: no token ranges are written.
// getSegmentAmountForRepairRunWithState    | RepairSegmentDAO.GetSegmentAmountForRepairRunWithState |
// (every other member)                     | (CAS-10)                                             |

import (
	"context"
	"fmt"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

const (
	insertSegment = "INSERT INTO repair_run(id, segment_id, repair_unit_id, start_token, end_token, " +
		"segment_state, fail_count, token_ranges, replicas, host_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	insertIncrementalSegment = "INSERT INTO repair_run(id, segment_id, repair_unit_id, start_token, end_token, " +
		"segment_state, coordinator_host, fail_count, replicas, host_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	countSegmentsWithState = "SELECT count(segment_id) FROM repair_run WHERE id = ? AND segment_state = ? ALLOW FILTERING"
)

// RepairSegmentDAO is CassandraRepairSegmentDao.
type RepairSegmentDAO struct {
	session *gocql.Session
}

// NewRepairSegmentDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewRepairSegmentDAO(session *gocql.Session) *RepairSegmentDAO {
	return &RepairSegmentDAO{session: session}
}

// segmentInsert is the statement that adds s, and its values.
func segmentInsert(s core.RepairSegment) (string, []any) {
	replicas := s.Replicas
	if replicas == nil {
		replicas = map[string]string{} // Java writes an empty map, not NULL
	}
	var hostID *gocql.UUID
	if !s.HostID.IsZero() {
		id := gocql.UUID(s.HostID)
		hostID = &id
	}
	values := []any{gocql.UUID(s.RunID), gocql.UUID(s.ID), gocql.UUID(s.RepairUnitID), s.StartToken(), s.EndToken(), int(s.State)}
	if s.CoordinatorHost != "" {
		return insertIncrementalSegment, append(values, s.CoordinatorHost, s.FailCount, replicas, hostID)
	}
	return insertSegment, append(values, s.FailCount, core.WriteTokenRangesTxt(s.TokenRange.TokenRanges), replicas, hostID)
}

// GetSegmentAmountForRepairRunWithState returns how many segments of the run are in state.
//
// Java: CassandraRepairSegmentDao.getSegmentAmountForRepairRunWithState
func (d *RepairSegmentDAO) GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error) {
	var n int
	if err := d.session.Query(countSegmentsWithState, gocql.UUID(runID), int(state)).ScanContext(ctx, &n); err != nil {
		return 0, fmt.Errorf("count the %s segments of repair run %s: %w", state, runID, err)
	}
	return n, nil
}

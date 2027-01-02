package cassandra

// Java member (CassandraRepairSegmentDao)  | Go member                                              | Notes
// CassandraRepairSegmentDao(concurrencyDao, unitDao, session) | NewRepairSegmentDAO                 |
// insertRepairSegmentPrepStmt, insertRepairSegmentIncrementalPrepStmt | segmentInsert               | A segment with a coordinator host is an incremental one: no token ranges are written.
// addRepairSegments                        | RepairSegmentDAO.AddRepairSegments                     | Always the first statement: a coordinator host is not stored.
// updateRepairSegment                      | RepairSegmentDAO.UpdateRepairSegment                   | Without the assertion that this instance has the lead: the image runs without -ea.
// updateRepairSegmentUnsafe                | RepairSegmentDAO.UpdateRepairSegmentUnsafe             | Writes a missing segment too. Java never reaches its check of DONE.
// updateRepairSegmentStateConditional, updateToDoneState, updateToRunningState, updateToOtherState | UpdateRepairSegmentStateConditional, changeState |
// getRepairSegment                         | RepairSegmentDAO.GetRepairSegment                      |
// getRepairSegmentsForRun                  | RepairSegmentDAO.GetRepairSegmentsForRun               | Deviation: none for a run without segments (Java: NullPointerException on the run's own row).
// getSegmentsWithState                     | RepairSegmentDAO.GetSegmentsWithState                  |
// getRepairSegmentByTokenRange             | RepairSegmentDAO.GetRepairSegmentByTokenRange          |
// getNextFreeSegments, getNextFreeSegmentsForRanges, segmentIsCandidate, segmentIsWithinRange(s) | GetNextFreeSegments, GetNextFreeSegmentsForRanges | Shuffled.
// getSegmentAmountForRepairRun             | RepairSegmentDAO.GetSegmentAmountForRepairRun          | Deviation: 0 for a run without segments (Java: 1).
// getSegmentAmountForRepairRunWithState    | RepairSegmentDAO.GetSegmentAmountForRepairRunWithState |
// createRepairSegmentFromRow               | segmentRow                                             |
//
// Consistency, as traced from Java: LOCAL_QUORUM to write a segment, to read one and to read the
// STARTED ones, EACH_QUORUM to update one to STARTED, LOCAL_ONE for the other reads. Deviation
// (decision 2026-12-30): the other updates, which are batches, run at the LOCAL_QUORUM that Java
// prepares them at, and not at LOCAL_ONE, see repair_run_dao.go.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"math/rand/v2"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const repairSegmentDaoLogger = "io.cassandrareaper.storage.repairsegment.CassandraRepairSegmentDao"

const (
	insertSegment = "INSERT INTO repair_run(id, segment_id, repair_unit_id, start_token, end_token, " +
		"segment_state, fail_count, token_ranges, replicas, host_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	insertIncrementalSegment = "INSERT INTO repair_run(id, segment_id, repair_unit_id, start_token, end_token, " +
		"segment_state, coordinator_host, fail_count, replicas, host_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	updateSegment = "INSERT INTO repair_run(id, segment_id, segment_state, coordinator_host, segment_start_time, " +
		"fail_count, host_id) VALUES(?, ?, ?, ?, ?, ?, ?)"
	updateSegmentEndTime = "INSERT INTO repair_run(id, segment_id, segment_end_time) VALUES(?, ?, ?)"

	getSegments = "SELECT segment_id, repair_unit_id, start_token, end_token, segment_state, coordinator_host, " +
		"segment_start_time, segment_end_time, fail_count, token_ranges, replicas, host_id FROM repair_run WHERE id = ?"
	getSegment             = getSegments + " AND segment_id = ?"
	getSegmentsWithState   = getSegments + " AND segment_state = ? ALLOW FILTERING"
	countSegments          = "SELECT count(segment_id) FROM repair_run WHERE id = ?"
	countSegmentsWithState = countSegments + " AND segment_state = ? ALLOW FILTERING"

	ifState        = " WHERE id = ? AND segment_id = ? IF segment_state = ?"
	stateToDone    = "UPDATE repair_run SET segment_state = ?, segment_start_time = ?, segment_end_time = ?" + ifState
	stateToRunning = "UPDATE repair_run SET segment_state = ?, segment_start_time = ?" + ifState
	stateToOther   = "UPDATE repair_run SET segment_state = ?" + ifState
)

// segmentLocks are the locks of the nodes that repair a segment, and the leads.
type segmentLocks interface {
	GetLockedNodesForRun(ctx context.Context, runID core.UUID) ([]string, error)
	RenewRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, nodes []string) (bool, error)
	RenewLead(ctx context.Context, leaderID core.UUID) (bool, error)
}

// storedUnits reads the units of the segments.
type storedUnits interface {
	GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error)
}

// RepairSegmentDAO is CassandraRepairSegmentDao.
type RepairSegmentDAO struct {
	locks   segmentLocks
	units   storedUnits
	session *gocql.Session
	clock   storage.Clock
}

// NewRepairSegmentDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewRepairSegmentDAO(locks segmentLocks, units storedUnits, session *gocql.Session, clock storage.Clock) *RepairSegmentDAO {
	return &RepairSegmentDAO{locks: locks, units: units, session: session, clock: clock}
}

// nullable is a pointer to v, or nil, which is written as NULL, for the zero value.
func nullable[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

// segmentInsert is the statement that adds s, and its values.
func segmentInsert(s core.RepairSegment) (string, []any) {
	replicas := s.Replicas
	if replicas == nil {
		replicas = map[string]string{} // Java writes an empty map, not NULL
	}
	hostID := nullable(gocql.UUID(s.HostID))
	values := []any{gocql.UUID(s.RunID), gocql.UUID(s.ID), gocql.UUID(s.RepairUnitID), s.StartToken(), s.EndToken(), int(s.State)}
	if s.CoordinatorHost != "" {
		return insertIncrementalSegment, append(values, s.CoordinatorHost, s.FailCount, replicas, hostID)
	}
	return insertSegment, append(values, s.FailCount, core.WriteTokenRangesTxt(s.TokenRange.TokenRanges), replicas, hostID)
}

// AddRepairSegments adds segments to the run, each with a new time UUID, in order.
//
// Java: CassandraRepairSegmentDao.addRepairSegments
func (d *RepairSegmentDAO) AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error {
	for _, b := range segments {
		s, err := b.WithRunID(runID).WithID(core.NewTimeUUID()).Build()
		if err != nil {
			return err
		}
		s.CoordinatorHost = ""
		statement, values := segmentInsert(s)
		if err := d.session.Query(statement, values...).Consistency(gocql.LocalQuorum).ExecContext(ctx); err != nil {
			return fmt.Errorf("write segment %s of repair run %s: %w", s.ID, runID, err)
		}
	}
	return nil
}

// UpdateRepairSegment writes the state, coordinator host, times, fail count and host id of s,
// whether or not it is stored. It fails with storage.ErrNotLeader unless this instance has the locks
// of all of its nodes, or the lead of its run when the repair is incremental; it renews them.
//
// Java: CassandraRepairSegmentDao.updateRepairSegment, whose check is an assertion: only with -ea.
func (d *RepairSegmentDAO) UpdateRepairSegment(ctx context.Context, s core.RepairSegment) (bool, error) {
	leads, err := d.leads(ctx, s)
	if err != nil {
		return false, fmt.Errorf("update segment %s of repair run %s: %w", s.ID, s.RunID, err)
	}
	if !leads {
		return false, fmt.Errorf("%w trying to update repair segment %s of run %s", storage.ErrNotLeader, s.ID, s.RunID)
	}
	return d.UpdateRepairSegmentUnsafe(ctx, s)
}

// leads reports whether this instance may update s.
//
// Java: CassandraConcurrencyDao.hasLeadOnSegment
func (d *RepairSegmentDAO) leads(ctx context.Context, s core.RepairSegment) (bool, error) {
	locked, err := d.locks.RenewRunningRepairsForNodes(ctx, s.RunID, s.ID, slices.Sorted(maps.Keys(s.Replicas)))
	if err != nil || locked {
		return locked, err
	}
	lead, err := d.locks.RenewLead(ctx, s.RunID)
	if err != nil || !lead {
		return false, err
	}
	unit, err := d.units.GetRepairUnit(ctx, s.RepairUnitID)
	return unit.IncrementalRepair, err
}

// UpdateRepairSegmentUnsafe is UpdateRepairSegment for a caller without the locks.
//
// Java: CassandraRepairSegmentDao.updateRepairSegmentUnsafe
func (d *RepairSegmentDAO) UpdateRepairSegmentUnsafe(ctx context.Context, s core.RepairSegment) (bool, error) {
	runID, id := gocql.UUID(s.RunID), gocql.UUID(s.ID)
	level := gocql.LocalQuorum
	batch := d.session.Batch(gocql.UnloggedBatch).
		Query(updateSegment, runID, id, int(s.State), nullable(s.CoordinatorHost), nullable(s.StartTime), s.FailCount, nullable(gocql.UUID(s.HostID)))
	switch {
	case s.HasEndTime() && s.State == core.SegmentStateRunning:
		return false, fmt.Errorf("segment %s: un/setting endTime not permitted when state is RUNNING", s.ID)
	case s.HasEndTime() && s.State == core.SegmentStateNotStarted:
		return false, fmt.Errorf("segment %s: endTime can only be nulled when state is NOT_STARTED", s.ID)
	case s.HasEndTime() || s.State == core.SegmentStateNotStarted:
		batch.Query(updateSegmentEndTime, runID, id, nullable(s.EndTime))
	case s.State == core.SegmentStateStarted:
		level = gocql.EachQuorum
	}
	if err := batch.Consistency(level).ExecContext(ctx); err != nil {
		return false, fmt.Errorf("update segment %s of repair run %s: %w", s.ID, s.RunID, err)
	}
	return true, nil
}

// UpdateRepairSegmentStateConditional sets the segment's state to newState if it is expected, and
// reports whether it did: one of several callers at once succeeds. DONE also sets each missing
// start and end time to now; RUNNING sets a missing start time to now.
//
// Java: CassandraRepairSegmentDao.updateRepairSegmentStateConditional
func (d *RepairSegmentDAO) UpdateRepairSegmentStateConditional(ctx context.Context, runID, segmentID core.UUID, newState, expected core.SegmentState) (bool, error) {
	log := logging.For(repairSegmentDaoLogger)
	current, ok, err := d.GetRepairSegment(ctx, runID, segmentID)
	if err != nil {
		return false, err
	}
	if !ok {
		log.Debug(fmt.Sprintf("Segment %s not found for conditional update", segmentID))
		return false, nil
	}
	if current.State != expected {
		log.Debug(fmt.Sprintf("Segment %s state mismatch: expected %s, found %s", segmentID, expected, current.State))
		return false, nil
	}
	return d.changeState(ctx, current, newState, expected)
}

// changeState changes the state of the segment, read as current, with a lightweight transaction.
//
// Java: CassandraRepairSegmentDao.updateToDoneState, updateToRunningState, updateToOtherState, executeLwtUpdate
func (d *RepairSegmentDAO) changeState(ctx context.Context, current core.RepairSegment, newState, expected core.SegmentState) (bool, error) {
	now := d.clock.Now()
	orNow := func(t time.Time) time.Time {
		if t.IsZero() {
			return now
		}
		return t
	}
	statement, values := stateToOther, []any{int(newState)}
	switch newState {
	case core.SegmentStateDone:
		statement, values = stateToDone, append(values, orNow(current.StartTime), orNow(current.EndTime))
	case core.SegmentStateRunning:
		statement, values = stateToRunning, append(values, orNow(current.StartTime))
	}
	values = append(values, gocql.UUID(current.RunID), gocql.UUID(current.ID), int(expected))
	applied, err := d.session.Query(statement, values...).Consistency(gocql.LocalQuorum).MapScanCASContext(ctx, map[string]any{})
	if err != nil {
		return false, fmt.Errorf("update segment %s of repair run %s from %s to %s: %w", current.ID, current.RunID, expected, newState, err)
	}
	if applied && newState == core.SegmentStateDone {
		logging.For(repairSegmentDaoLogger).Debug(fmt.Sprintf("Successfully updated segment %s from %s to %s with timestamps", current.ID, expected, newState))
	}
	return applied, nil
}

// segmentRow is a row of repair_run. The row of a run without segments has no id.
type segmentRow struct {
	id, unitID      *gocql.UUID
	start, end      *big.Int
	state           int // NOT_STARTED when NULL, as Java
	coordinatorHost string
	startTime       time.Time // zero when NULL
	endTime         time.Time
	failCount       int
	tokenRanges     string
	replicas        map[string]string
	hostID          gocql.UUID // zero when NULL
}

func (r *segmentRow) dest() []any {
	return []any{&r.id, &r.unitID, &r.start, &r.end, &r.state, &r.coordinatorHost, &r.startTime, &r.endTime, &r.failCount,
		&r.tokenRanges, &r.replicas, &r.hostID}
}

// build is the row as a segment of the run.
//
// Java: CassandraRepairSegmentDao.createRepairSegmentFromRow
func (r *segmentRow) build(runID core.UUID) (core.RepairSegment, error) {
	s, err := r.parse(runID)
	if err != nil {
		return core.RepairSegment{}, fmt.Errorf("segment %s of repair run %s: %w", core.UUID(*r.id), runID, err)
	}
	return s, nil
}

func (r *segmentRow) parse(runID core.UUID) (core.RepairSegment, error) {
	if r.state < int(core.SegmentStateNotStarted) || r.state > int(core.SegmentStateStarted) {
		return core.RepairSegment{}, fmt.Errorf("unknown state %d", r.state)
	}
	if r.unitID == nil {
		return core.RepairSegment{}, errors.New("no repair unit")
	}
	var ranges []core.RingRange
	if r.tokenRanges != "" {
		var err error
		if ranges, err = core.ParseRingRangeList(r.tokenRanges); err != nil {
			return core.RepairSegment{}, err
		}
	}
	b := core.NewSegmentBuilder()
	if len(ranges) > 0 {
		b = b.WithTokenRanges(ranges).WithReplicas(r.replicas)
	} else { // an incremental segment, or an old one
		if r.start == nil || r.end == nil {
			return core.RepairSegment{}, errors.New("no start or end token")
		}
		b = b.WithTokenRange(core.NewRingRange(r.start, r.end))
	}
	tokenRange, err := b.Build()
	if err != nil {
		return core.RepairSegment{}, err
	}
	return core.NewRepairSegmentBuilder(tokenRange, core.UUID(*r.unitID)).
		WithRunID(runID).
		WithID(core.UUID(*r.id)).
		WithState(core.SegmentState(r.state)).
		WithFailCount(r.failCount).
		WithCoordinatorHost(r.coordinatorHost).
		WithStartTime(r.startTime).
		WithEndTime(r.endTime).
		WithReplicas(r.replicas).
		WithHostID(core.UUID(r.hostID)).
		Build()
}

// GetRepairSegment returns the segment of the run, and whether it exists.
//
// Java: CassandraRepairSegmentDao.getRepairSegment
func (d *RepairSegmentDAO) GetRepairSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, bool, error) {
	var r segmentRow
	err := d.session.Query(getSegment, gocql.UUID(runID), gocql.UUID(segmentID)).Consistency(gocql.LocalQuorum).ScanContext(ctx, r.dest()...)
	if errors.Is(err, gocql.ErrNotFound) {
		return core.RepairSegment{}, false, nil
	}
	if err != nil {
		return core.RepairSegment{}, false, fmt.Errorf("read segment %s of repair run %s: %w", segmentID, runID, err)
	}
	s, err := r.build(runID)
	return s, err == nil, err
}

// readSegments reads the segments of the run that query selects.
func (d *RepairSegmentDAO) readSegments(ctx context.Context, runID core.UUID, query *gocql.Query) ([]core.RepairSegment, error) {
	iter := query.IterContext(ctx)
	segments := []core.RepairSegment{}
	var bad error
	for bad == nil {
		var r segmentRow
		if !iter.Scan(r.dest()...) {
			break
		}
		if r.id == nil {
			continue
		}
		var s core.RepairSegment
		s, bad = r.build(runID)
		segments = append(segments, s)
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("read the segments of repair run %s: %w", runID, err)
	}
	if bad != nil {
		return nil, bad
	}
	return segments, nil
}

// GetRepairSegmentsForRun returns the run's segments, in the order of their ids.
//
// Java: CassandraRepairSegmentDao.getRepairSegmentsForRun
func (d *RepairSegmentDAO) GetRepairSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error) {
	return d.readSegments(ctx, runID, d.session.Query(getSegments, gocql.UUID(runID)))
}

// GetSegmentsWithState returns the run's segments in state, in the order of their ids.
//
// Java: CassandraRepairSegmentDao.getSegmentsWithState
func (d *RepairSegmentDAO) GetSegmentsWithState(ctx context.Context, runID core.UUID, state core.SegmentState) ([]core.RepairSegment, error) {
	query := d.session.Query(getSegmentsWithState, gocql.UUID(runID), int(state))
	if state == core.SegmentStateStarted {
		query = query.Consistency(gocql.LocalQuorum)
	}
	return d.readSegments(ctx, runID, query)
}

// GetNextFreeSegments returns the run's NOT_STARTED segments without a locked replica, shuffled,
// so that instances do not all try the same one.
//
// Java: CassandraRepairSegmentDao.getNextFreeSegments
func (d *RepairSegmentDAO) GetNextFreeSegments(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error) {
	segments, err := d.GetRepairSegmentsForRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	locked, err := d.locks.GetLockedNodesForRun(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("read the locked nodes of repair run %s: %w", runID, err)
	}
	segments = slices.DeleteFunc(segments, func(s core.RepairSegment) bool {
		return s.State != core.SegmentStateNotStarted ||
			slices.ContainsFunc(locked, func(node string) bool { _, ok := s.Replicas[node]; return ok })
	})
	rand.Shuffle(len(segments), func(i, j int) { segments[i], segments[j] = segments[j], segments[i] })
	return segments, nil
}

// GetNextFreeSegmentsForRanges returns the segments of GetNextFreeSegments whose base range is
// within one of ranges.
//
// Java: CassandraRepairSegmentDao.getNextFreeSegmentsForRanges
func (d *RepairSegmentDAO) GetNextFreeSegmentsForRanges(ctx context.Context, runID core.UUID, ranges []core.RingRange) ([]core.RepairSegment, error) {
	segments, err := d.GetNextFreeSegments(ctx, runID)
	return slices.DeleteFunc(segments, func(s core.RepairSegment) bool {
		return !slices.ContainsFunc(ranges, func(r core.RingRange) bool { return r.Encloses(s.TokenRange.BaseRange) })
	}), err
}

// GetRepairSegmentByTokenRange returns the first of the run's segments with unitID and the base
// range (start, end], and whether there is one.
//
// Java: CassandraRepairSegmentDao.getRepairSegmentByTokenRange
func (d *RepairSegmentDAO) GetRepairSegmentByTokenRange(ctx context.Context, runID, unitID core.UUID, start, end *big.Int) (core.RepairSegment, bool, error) {
	segments, err := d.GetRepairSegmentsForRun(ctx, runID)
	if err != nil {
		return core.RepairSegment{}, false, err
	}
	for _, s := range segments {
		if s.RepairUnitID == unitID && s.StartToken().Cmp(start) == 0 && s.EndToken().Cmp(end) == 0 {
			return s, true, nil
		}
	}
	return core.RepairSegment{}, false, nil
}

// GetSegmentAmountForRepairRun returns how many segments the run has.
//
// Java: CassandraRepairSegmentDao.getSegmentAmountForRepairRun
func (d *RepairSegmentDAO) GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error) {
	var n int
	if err := d.session.Query(countSegments, gocql.UUID(runID)).ScanContext(ctx, &n); err != nil {
		return 0, fmt.Errorf("count the segments of repair run %s: %w", runID, err)
	}
	return n, nil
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

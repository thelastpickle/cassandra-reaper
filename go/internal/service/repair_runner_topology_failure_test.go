package service

// Java: RepairRunnerTopologyChangeFailureTest. Java calls RepairRunner's private methods by
// reflection (invoke*); these tests call the unexported Go methods directly. Java's mocked
// RepairRunService is a topologyReplicaService (unstubbed: an empty map, as a Mockito mock
// answers), its mocked ClusterFacade a bare enginetest.FakeClusterFacade (zero values), and its
// DAO spies storage.WithFaults wrappers. Helpers new to this file carry the topologyFailure
// prefix; the topology* ones come from repair_runner_topology_test.go.

import (
	"context"
	"errors"
	"maps"
	"math/big"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// topologyFailureFixture is Java's setUp: a stored cluster "test_" + 12 random letters (seed
// 127.0.0.1), a full-repair unit on test_keyspace/table1 over nodes .1–.3 (timeout 30), the
// mocked facade and RepairRunService, and a RepairManager on the context (Java's AppContext has
// none; it only matters when a run is aborted or ended).
type topologyFailureFixture struct {
	ctx     *AppContext
	cluster core.Cluster
	unitID  core.UUID
	facade  *enginetest.FakeClusterFacade
	svc     *topologyReplicaService
}

func newTopologyFailureFixture(t *testing.T) *topologyFailureFixture {
	t.Helper()
	ctx := newTestContext(t)
	newRepairManagerForTest(t, ctx, time.Hour)
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	name := make([]byte, 12)
	for i := range name {
		name[i] = letters[rand.IntN(len(letters))]
	}
	cluster := enginetest.AddCluster(t, ctx.Storage, "test_"+string(name), "127.0.0.1")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "test_keyspace", enginetest.UnitTables("table1"),
		enginetest.UnitNodes("127.0.0.1", "127.0.0.2", "127.0.0.3"), enginetest.UnitIncremental(false),
		enginetest.UnitSubrangeIncremental(false), enginetest.UnitRepairThreadCount(1), enginetest.UnitTimeout(30))
	return &topologyFailureFixture{
		ctx:     ctx,
		cluster: cluster,
		unitID:  unit.ID,
		facade:  &enginetest.FakeClusterFacade{},
		svc: &topologyReplicaService{fn: func(core.Segment) (map[string]string, error) {
			return map[string]string{}, nil
		}},
	}
}

// topologyFailureCreateRun is Java's createRepairRun: a NOT_STARTED run (intensity 0.5, segment
// count 10, PARALLEL, table1) of unitID with no segments.
func (f *topologyFailureFixture) topologyFailureCreateRun(t *testing.T, unitID core.UUID) core.UUID {
	t.Helper()
	run, err := f.ctx.Storage.RepairRunDao().AddRepairRun(context.Background(),
		core.NewRepairRunBuilder(f.cluster.Name, unitID).WithIntensity(0.5).WithSegmentCount(10).
			WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"table1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	return run.ID
}

// topologyFailureRunner is Java's createRepairRunner: the runner of runID with the mocked facade
// and RepairRunService.
func (f *topologyFailureFixture) topologyFailureRunner(t *testing.T, runID core.UUID) *RepairRunner {
	t.Helper()
	return f.topologyFailureRunnerWithDao(t, runID, f.ctx.Storage.RepairRunDao())
}

func (f *topologyFailureFixture) topologyFailureRunnerWithDao(t *testing.T, runID core.UUID,
	runDao storage.RepairRunDAO) *RepairRunner {
	t.Helper()
	r, err := newRepairRunnerWithService(context.Background(), f.ctx, runID, f.facade, runDao, f.svc)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// topologyFailureTokens stubs the facade's getTokens.
func (f *topologyFailureFixture) topologyFailureTokens(tokens ...int64) {
	ring := topologyTokens(tokens...)
	f.facade.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return ring, nil }
}

// topologyFailureTopology stubs getDCsByNodeForRepairSegment with one answer for every segment.
func (f *topologyFailureFixture) topologyFailureTopology(topology map[string]string) {
	f.svc.fn = func(core.Segment) (map[string]string, error) { return maps.Clone(topology), nil }
}

// topologyFailureAddSegment stores a segment of runID over ranges built by edit (Java's
// addRepairSegments of one RepairSegment.builder) and returns it, found by its base range as
// Java's getRepairSegmentByTokenRange.
func (f *topologyFailureFixture) topologyFailureAddSegment(t *testing.T, runID, unitID core.UUID,
	edit func(core.RepairSegmentBuilder) core.RepairSegmentBuilder, ranges ...core.RingRange) core.RepairSegment {
	t.Helper()
	bg := context.Background()
	s, err := core.NewSegmentBuilder().WithTokenRanges(ranges).Build()
	if err != nil {
		t.Fatal(err)
	}
	b := core.NewRepairSegmentBuilder(s, unitID).WithRunID(runID).WithState(core.SegmentStateNotStarted)
	if edit != nil {
		b = edit(b)
	}
	dao := f.ctx.Storage.RepairSegmentDao()
	if err := dao.AddRepairSegments(bg, []core.RepairSegmentBuilder{b}, runID); err != nil {
		t.Fatal(err)
	}
	seg, ok, err := dao.GetRepairSegmentByTokenRange(bg, runID, unitID, ranges[0].Start, ranges[0].End)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("Segment should exist")
	}
	return seg
}

// topologyFailureSegmentRange is Java's Segment.builder().withTokenRanges(ranges).build().
func topologyFailureSegmentRange(t *testing.T, ranges ...core.RingRange) core.Segment {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRanges(ranges).Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// buildReplacementSegment is Java's helper of the same name: a NOT_STARTED segment of runID
// over (start, end] with a random id. Named with this file's prefix.
func (f *topologyFailureFixture) topologyFailureBuildReplacementSegment(t *testing.T, runID core.UUID,
	start, end int64) core.RepairSegment {
	t.Helper()
	seg := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(start, end))
	if seg.State != core.SegmentStateNotStarted {
		t.Fatalf("replacement state = %s", seg.State)
	}
	return seg
}

// topologyFailureRunSegmentCount is the stored run's segment count.
func (f *topologyFailureFixture) topologyFailureRunSegmentCount(t *testing.T, runID core.UUID) int {
	t.Helper()
	run, ok, err := f.ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), runID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun = %v, %v", ok, err)
	}
	return run.SegmentCount
}

// topologyFailureSegmentState is the stored state of segment id of runID.
func (f *topologyFailureFixture) topologyFailureSegmentState(t *testing.T, runID, id core.UUID) core.SegmentState {
	t.Helper()
	s, ok, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegment(context.Background(), runID, id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSegment(%s) = %v, %v", id, ok, err)
	}
	return s.State
}

// topologyFailureCount is GetSegmentAmountForRepairRun of runID.
func (f *topologyFailureFixture) topologyFailureCount(t *testing.T, runID core.UUID) int {
	t.Helper()
	n, err := f.ctx.Storage.RepairSegmentDao().GetSegmentAmountForRepairRun(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// topologyFailureWithState is GetSegmentsWithState of runID.
func (f *topologyFailureFixture) topologyFailureWithState(t *testing.T, runID core.UUID, state core.SegmentState) []core.RepairSegment {
	t.Helper()
	segs, err := f.ctx.Storage.RepairSegmentDao().GetSegmentsWithState(context.Background(), runID, state)
	if err != nil {
		t.Fatal(err)
	}
	return segs
}

func topologyFailureNetworkError(msg string) func(context.Context, core.Cluster) ([]*big.Int, error) {
	return func(context.Context, core.Cluster) ([]*big.Int, error) { return nil, errors.New(msg) }
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_SegmentNotFound
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_SegmentNotFound(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	nonExistentSegmentID := core.NewTimeUUID()
	runner := f.topologyFailureRunner(t, runID)

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), nonExistentSegmentID, segmentRange) {
		t.Error("Should return false when segment not found")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_NoReplacementSegments
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_NoReplacementSegments(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	// Mock ClusterFacade to return empty token list (no replacement segments)
	f.topologyFailureTokens()

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segmentRange) {
		t.Error("Should return false when no replacement segments computed")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_SingleReplacementUnchanged
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_SingleReplacementUnchanged(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	// Only boundary tokens, no internal tokens
	f.topologyFailureTokens(1, 10)

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segmentRange) {
		t.Error("Should return false when topology unchanged")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_ReplacementHasNoCoordinators
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_ReplacementHasNoCoordinators(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	f.topologyFailureTokens(5) // Split at 5
	// Mock RepairRunService to return empty topology (no coordinators)
	f.topologyFailureTopology(map[string]string{})

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segmentRange) {
		t.Error("Should return false when replacement has no coordinators")
	}
}

// Review Focus 5: getDCsByNodeForRepairSegment fails for one replacement: false, nothing stored,
// the original untouched.
func TestRepairRunnerTopologyChangeFailure_replacementTopologyErrorGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	f.topologyFailureTokens(5)
	f.svc.fn = func(seg core.Segment) (map[string]string, error) {
		if seg.BaseRange.Start.Int64() == 5 {
			return nil, core.NewReaperError("Failed getting replicas")
		}
		return map[string]string{"127.0.0.1": "dc1"}, nil
	}

	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segment.TokenRange) {
		t.Error("Should return false when a replacement's topology cannot be read")
	}
	if n := f.topologyFailureCount(t, runID); n != 1 {
		t.Errorf("segments = %d, want 1 (nothing stored)", n)
	}
	if s := f.topologyFailureSegmentState(t, runID, segment.ID); s != core.SegmentStateNotStarted {
		t.Errorf("original = %s, want NOT_STARTED", s)
	}
	if want := "Reaper error detecting/handling topology change for segment #" + segment.ID.String(); logs.Count(want) != 1 {
		t.Errorf("no %q in logs:\n%s", want, logs)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_CoverageVerificationFails
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_CoverageVerificationFails(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	// Build a coalesced segment with two ranges: [1, 10) and [20, 30)
	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10), topologyRange(20, 30))

	// Replacements cover range1 fully but provide NO coverage for range2 — this must be detected.
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 5),
		f.topologyFailureBuildReplacementSegment(t, runID, 5, 10),
		// range2 [20, 30) intentionally absent
	}

	if verifyCompleteCoverage(originalSegment, replacements) {
		t.Error("Production verifyCompleteCoverage must return false when a coalesced range has no coverage")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_RetirementFails
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_RetirementFails(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)

	// Create original segment in RUNNING state (not NOT_STARTED)
	// This will cause retirement to fail because conditional update expects NOT_STARTED
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		// RUNNING state requires startTime; already running
		return b.WithStartTime(f.ctx.Clock.Now()).WithState(core.SegmentStateRunning)
	}, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	f.topologyFailureTokens(5)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segmentRange) {
		t.Error("Should return false when retirement fails")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testTopologyChangeDetection_ExceptionDuringDetection
//
// Java's getTokens throws a RuntimeException; Go's GetTokens returns the error, which
// computeReplacementSegments logs as "Reaper error computing replacement segments".
func TestRepairRunnerTopologyChangeFailure_testTopologyChangeDetection_ExceptionDuringDetection(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 10))
	runner := f.topologyFailureRunner(t, runID)

	f.facade.GetTokensFn = topologyFailureNetworkError("Cluster unavailable")

	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segmentRange) {
		t.Error("Should return false when exception occurs")
	}
	if logs.Count("Reaper error computing replacement segments") != 1 {
		t.Errorf("logs:\n%s", logs)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testComputeReplacementSegments_ExceptionHandling
func TestRepairRunnerTopologyChangeFailure_testComputeReplacementSegments_ExceptionHandling(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	f.facade.GetTokensFn = topologyFailureNetworkError("Network error")

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	segmentRange := topologyFailureSegmentRange(t, topologyRange(1, 10))

	result := runner.computeReplacementSegments(context.Background(), originalSegment, segmentRange)
	if result == nil {
		t.Error("Should return non-null list")
	}
	if len(result) != 0 {
		t.Errorf("Should return empty list on exception: %v", topologyKeys(result))
	}
}

// topologyFailureSecondAddFails is the segment DAO whose second AddRepairSegments fails (Review
// Focus 1: the real DAO failing midway through replacement creation). The Faults func runs on
// every RepairSegmentDao() call, so the count lives in a shared topologyFailureCalls.
type topologyFailureSecondAddFails struct {
	storage.RepairSegmentDAO
	calls *topologyFailureCalls
}

// topologyFailureCalls counts calls across the wrappers WithFaults hands out.
type topologyFailureCalls struct {
	mu sync.Mutex
	n  int
}

func (c *topologyFailureCalls) inc() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	return c.n
}

func (d topologyFailureSecondAddFails) AddRepairSegments(ctx context.Context, segs []core.RepairSegmentBuilder,
	runID core.UUID) error {
	if d.calls.inc() == 2 {
		return errors.New("storage down")
	}
	return d.RepairSegmentDAO.AddRepairSegments(ctx, segs, runID)
}

// Java: RepairRunnerTopologyChangeFailureTest.testCreateMissingReplacementSegments_ExceptionHandling
//
// Java's case only checks that the call answers a list. The Go extra subtest is Review Focus 1:
// the second AddRepairSegments fails, so recovery answers false, the original stays
// NOT_STARTED and the run's segment count is unchanged.
func TestRepairRunnerTopologyChangeFailure_testCreateMissingReplacementSegments_ExceptionHandling(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	replacement := topologySegment(t, core.UUID{}, runID, f.unitID, topologyRange(1, 5))
	replacements := []core.RepairSegment{replacement}

	// Java's invokeCreateMissingReplacementSegments: the original is not stored and has an
	// unrelated range, so it never matches a lookup.
	original := f.topologyFailureBuildReplacementSegment(t, replacements[0].RunID, -1000, -900)
	result, err := runner.createMissingReplacementSegments(context.Background(), replacements, original)
	if err != nil {
		t.Fatalf("createMissingReplacementSegments: %v", err)
	}
	if result == nil {
		t.Error("Should return non-null list")
	}
	// Result may be empty or contain created segments depending on exception timing

	t.Run("GoExtra: second AddRepairSegments fails", func(t *testing.T) {
		logs := repairRunnerLogs(t)
		f := newTopologyFailureFixture(t)
		runID := f.topologyFailureCreateRun(t, f.unitID)
		segment := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100))
		runner := f.topologyFailureRunner(t, runID)
		f.topologyFailureTokens(30, 60)
		f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})
		countBefore := f.topologyFailureRunSegmentCount(t, runID)
		calls := &topologyFailureCalls{}
		storage.WithFaults(f.ctx.Storage, storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
			return topologyFailureSecondAddFails{RepairSegmentDAO: real, calls: calls}
		}})

		if runner.detectAndHandleTopologyChange(context.Background(), segment.ID, segment.TokenRange) {
			t.Error("Recovery must fail when a replacement cannot be stored")
		}
		if s := f.topologyFailureSegmentState(t, runID, segment.ID); s != core.SegmentStateNotStarted {
			t.Errorf("original = %s, want NOT_STARTED", s)
		}
		if n := f.topologyFailureRunSegmentCount(t, runID); n != countBefore {
			t.Errorf("segmentCount must be unchanged when recovery fails: %d, want %d", n, countBefore)
		}
		if want := "Unexpected runtime error detecting/handling topology change for segment #" + segment.ID.String(); logs.Count(want) != 1 {
			t.Errorf("no %q in logs:\n%s", want, logs)
		}
	})
}

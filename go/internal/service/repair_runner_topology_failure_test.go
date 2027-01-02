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
	"slices"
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

func (c *topologyFailureCalls) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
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
		storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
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

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_EmptyReplacements
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_EmptyReplacements(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	if verifyCompleteCoverage(originalSegment, []core.RepairSegment{}) {
		t.Error("Should return false for empty replacement list")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_FirstSegmentMismatch
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_FirstSegmentMismatch(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	// Replacement starts at 2, not 1
	replacement := f.topologyFailureBuildReplacementSegment(t, runID, 2, 10)
	if verifyCompleteCoverage(originalSegment, []core.RepairSegment{replacement}) {
		t.Error("Should return false when first segment doesn't match start")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_LastSegmentMismatch
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_LastSegmentMismatch(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	// Replacement ends at 9, not 10
	replacement := f.topologyFailureBuildReplacementSegment(t, runID, 1, 9)
	if verifyCompleteCoverage(originalSegment, []core.RepairSegment{replacement}) {
		t.Error("Should return false when last segment doesn't match end")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_GapBetweenSegments
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_GapBetweenSegments(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	// Gap: [1,5) and [6,10) - missing 5-6
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 5),
		f.topologyFailureBuildReplacementSegment(t, runID, 6, 10),
	}
	if verifyCompleteCoverage(originalSegment, replacements) {
		t.Error("Should return false when gap exists")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testRetireOriginalSegment_ExceptionHandling
//
// The segment is of another run and not stored: Go's conditional update finds nothing and
// answers false, nil, so retireOriginalSegment answers false as Java's.
func TestRepairRunnerTopologyChangeFailure_testRetireOriginalSegment_ExceptionHandling(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	// Different run ID will cause issues
	originalSegment := topologySegment(t, core.NewTimeUUID(), core.NewTimeUUID(), f.unitID, topologyRange(1, 10))
	if runner.retireOriginalSegment(context.Background(), originalSegment) {
		t.Error("Should return false when exception occurs")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testIsTokenInRange_WrapAround
func TestRepairRunnerTopologyChangeFailure_testIsTokenInRange_WrapAround(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	// Wrap-around range: start > end
	start, end := big.NewInt(90), big.NewInt(10)
	if !isTokenInRange(big.NewInt(95), start, end) {
		t.Error("Token 95 should be in wrap-around range [90, 10)")
	}
	if !isTokenInRange(big.NewInt(5), start, end) {
		t.Error("Token 5 should be in wrap-around range [90, 10)")
	}
	if isTokenInRange(big.NewInt(50), start, end) {
		t.Error("Token 50 should NOT be in wrap-around range [90, 10)")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testIsTokenInRange_NormalRange
func TestRepairRunnerTopologyChangeFailure_testIsTokenInRange_NormalRange(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	// Normal range: start < end
	start, end := big.NewInt(10), big.NewInt(90)
	if !isTokenInRange(big.NewInt(50), start, end) {
		t.Error("Token 50 should be in range [10, 90)")
	}
	if isTokenInRange(big.NewInt(5), start, end) {
		t.Error("Token 5 should NOT be in range [10, 90)")
	}
	if isTokenInRange(big.NewInt(95), start, end) {
		t.Error("Token 95 should NOT be in range [10, 90)")
	}
}

// topologyFailureSplitByRange sorts result into the replacements enclosed by each of ranges,
// as Java's loops with RingRange.encloses do (first enclosing range wins).
func topologyFailureSplitByRange(result []core.RepairSegment, ranges ...core.RingRange) [][]core.RepairSegment {
	out := make([][]core.RepairSegment, len(ranges))
	for _, seg := range result {
		segRange := core.NewRingRange(seg.StartToken(), seg.EndToken())
		for i, r := range ranges {
			if r.Encloses(segRange) {
				out[i] = append(out[i], seg)
				break
			}
		}
	}
	return out
}

// Java: RepairRunnerTopologyChangeFailureTest.testComputeReplacementSegments_MultipleNonWrapRanges
func TestRepairRunnerTopologyChangeFailure_testComputeReplacementSegments_MultipleNonWrapRanges(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	range1, range2 := topologyRange(1, 10), topologyRange(20, 30)
	segmentTokenRange := topologyFailureSegmentRange(t, range1, range2)
	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, range1, range2)

	// Ring tokens split each original range once.
	f.topologyFailureTokens(5, 25)

	result := runner.computeReplacementSegments(context.Background(), originalSegment, segmentTokenRange)
	if len(result) != 4 {
		t.Fatalf("Should produce 4 replacement segments across both ranges: %v", topologyKeys(result))
	}
	for _, seg := range result {
		if n := len(seg.TokenRange.TokenRanges); n != 1 {
			t.Errorf("Replacement segments must not be coalesced: %d ranges", n)
		}
	}
	byRange := topologyFailureSplitByRange(result, range1, range2)
	if len(byRange[0]) != 2 {
		t.Errorf("First range should be split into 2 replacements: %v", topologyKeys(byRange[0]))
	}
	if len(byRange[1]) != 2 {
		t.Errorf("Second range should be split into 2 replacements: %v", topologyKeys(byRange[1]))
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testComputeReplacementSegments_MultiRangeWithOneWrapping
//
// Review Focus 2: the exact replacement ranges are asserted too, the wrapping one across MIN
// included.
func TestRepairRunnerTopologyChangeFailure_testComputeReplacementSegments_MultiRangeWithOneWrapping(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	normalRange := topologyRange(100, 500)
	wrapRange := topologyRange(9_000_000_000_000_000_000, -5_000_000_000_000_000_000)
	segmentTokenRange := topologyFailureSegmentRange(t, normalRange, wrapRange)
	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, normalRange, wrapRange)

	f.topologyFailureTokens(300, -8_000_000_000_000_000_000)

	result := runner.computeReplacementSegments(context.Background(), originalSegment, segmentTokenRange)
	if len(result) != 4 {
		t.Fatalf("Should produce 4 replacement segments across both ranges: %v", topologyKeys(result))
	}
	byRange := topologyFailureSplitByRange(result, normalRange, wrapRange)
	if len(byRange[0]) != 2 {
		t.Errorf("Normal range should be split into 2 replacements: %v", topologyKeys(byRange[0]))
	}
	if len(byRange[1]) != 2 {
		t.Errorf("Wrapping range should be split into 2 replacements: %v", topologyKeys(byRange[1]))
	}
	want := []string{"100:300", "300:500", "9000000000000000000:-8000000000000000000",
		"-8000000000000000000:-5000000000000000000"}
	if got := topologyKeys(result); !slices.Equal(got, want) {
		t.Errorf("replacements = %v, want %v", got, want)
	}
	if !verifyCompleteCoverage(originalSegment, result) {
		t.Error("replacements must cover both original ranges")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testComputeReplacementSegments_SingleRangeNoRegression
func TestRepairRunnerTopologyChangeFailure_testComputeReplacementSegments_SingleRangeNoRegression(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner := f.topologyFailureRunner(t, runID)

	segmentTokenRange := topologyFailureSegmentRange(t, topologyRange(1, 10))
	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10))
	f.topologyFailureTokens(5)

	result := runner.computeReplacementSegments(context.Background(), originalSegment, segmentTokenRange)
	if len(result) != 2 {
		t.Fatalf("Single range should still split into 2 replacements: %v", topologyKeys(result))
	}
	for i, want := range [][2]int64{{1, 5}, {5, 10}} {
		if result[i].StartToken().Int64() != want[0] || result[i].EndToken().Int64() != want[1] {
			t.Errorf("replacement %d = (%s, %s], want (%d, %d]", i, result[i].StartToken(), result[i].EndToken(),
				want[0], want[1])
		}
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_MultipleRanges_CompleteCoverage
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_MultipleRanges_CompleteCoverage(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10), topologyRange(20, 30))
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 5),
		f.topologyFailureBuildReplacementSegment(t, runID, 5, 10),
		f.topologyFailureBuildReplacementSegment(t, runID, 20, 25),
		f.topologyFailureBuildReplacementSegment(t, runID, 25, 30),
	}
	if !verifyCompleteCoverage(originalSegment, replacements) {
		t.Error("Coverage should be complete across both coalesced ranges")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_MultipleRanges_OneRangeNotCovered
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_MultipleRanges_OneRangeNotCovered(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	originalSegment := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10), topologyRange(20, 30))
	// range1 is fully covered, range2 (the second coalesced range) has no replacements at all.
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 5),
		f.topologyFailureBuildReplacementSegment(t, runID, 5, 10),
	}
	if verifyCompleteCoverage(originalSegment, replacements) {
		t.Error("Coverage must be incomplete when one coalesced range has no replacement coverage")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testRangesUnchanged_MultiRangeIdentical
func TestRepairRunnerTopologyChangeFailure_testRangesUnchanged_MultiRangeIdentical(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	range1, range2 := topologyRange(1, 10), topologyRange(20, 30)
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 10),
		f.topologyFailureBuildReplacementSegment(t, runID, 20, 30),
	}
	if !rangesUnchanged([]core.RingRange{range1, range2}, replacements) {
		t.Error("Ranges should be considered unchanged when they match exactly")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testRangesUnchanged_MultiRangeChanged
func TestRepairRunnerTopologyChangeFailure_testRangesUnchanged_MultiRangeChanged(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	range1, range2 := topologyRange(1, 10), topologyRange(20, 30)
	// range2 is split into two replacements instead of staying whole.
	replacements := []core.RepairSegment{
		f.topologyFailureBuildReplacementSegment(t, runID, 1, 10),
		f.topologyFailureBuildReplacementSegment(t, runID, 20, 25),
		f.topologyFailureBuildReplacementSegment(t, runID, 25, 30),
	}
	if rangesUnchanged([]core.RingRange{range1, range2}, replacements) {
		t.Error("Ranges should be considered changed when a range was split")
	}
}

// topologyFailureAssertCoalescedRecovery is the shared tail of Java's two coalesced recovery
// cases: the original is DONE and exactly the three single-range replacements are NOT_STARTED.
func (f *topologyFailureFixture) topologyFailureAssertCoalescedRecovery(t *testing.T, runID, originalID core.UUID) {
	t.Helper()
	if s := f.topologyFailureSegmentState(t, runID, originalID); s != core.SegmentStateDone {
		t.Errorf("Original must be retired: %s", s)
	}
	notStarted := f.topologyFailureWithState(t, runID, core.SegmentStateNotStarted)
	for _, seg := range notStarted {
		if seg.ID == originalID {
			t.Error("Original must not be reused as a replacement")
		}
		if n := len(seg.TokenRange.TokenRanges); n != 1 {
			t.Errorf("Replacements must be single-range: %d", n)
		}
	}
	if len(notStarted) != 3 {
		t.Errorf("Exactly three NOT_STARTED replacements expected: %v", topologyKeys(notStarted))
	}
	got := topologyKeys(notStarted)
	slices.Sort(got)
	if want := []string{"0:100", "200:250", "250:300"}; !slices.Equal(got, want) {
		t.Errorf("replacements = %v, want %v", got, want)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testCoalescedOriginalWithUnchangedBaseRange_OriginalNotReusedAsReplacement
func TestRepairRunnerTopologyChangeFailure_testCoalescedOriginalWithUnchangedBaseRange_OriginalNotReusedAsReplacement(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	range1, range2 := topologyRange(0, 100), topologyRange(200, 300)
	original := f.topologyFailureAddSegment(t, runID, f.unitID, nil, range1, range2)
	runner := f.topologyFailureRunner(t, runID)

	// A single new ring token inside the second range; the base range (0,100) is untouched.
	f.topologyFailureTokens(250)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	coalesced := topologyFailureSegmentRange(t, range1, range2)
	if !runner.detectAndHandleTopologyChange(context.Background(), original.ID, coalesced) {
		t.Fatal("Topology change should be handled")
	}
	f.topologyFailureAssertCoalescedRecovery(t, runID, original.ID)
}

// Java: RepairRunnerTopologyChangeFailureTest.testRecoverySucceedsWithReadOnlyRingTokens_jmxProxy
//
// Java's bug (sorting JmxCassandraManagementProxy's read-only token list in place) cannot exist
// in Go; its hazard is sorting the facade's slice in place. The facade answers an unsorted
// slice ({250, -500}: -500 lies in neither range, so Java's expected replacements hold) and the
// slice must be unchanged afterwards. The behavior is not JMX-specific, so the case is kept.
func TestRepairRunnerTopologyChangeFailure_testRecoverySucceedsWithReadOnlyRingTokens_jmxProxy(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	range1, range2 := topologyRange(0, 100), topologyRange(200, 300)
	original := f.topologyFailureAddSegment(t, runID, f.unitID, nil, range1, range2)
	runner := f.topologyFailureRunner(t, runID)

	ringTokens := topologyTokens(250, -500)
	f.facade.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return ringTokens, nil }
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	coalesced := topologyFailureSegmentRange(t, range1, range2)
	if !runner.detectAndHandleTopologyChange(context.Background(), original.ID, coalesced) {
		t.Fatal("Topology change should be handled")
	}
	f.topologyFailureAssertCoalescedRecovery(t, runID, original.ID)
	if ringTokens[0].Int64() != 250 || ringTokens[1].Int64() != -500 {
		t.Errorf("the facade's ring tokens were changed: %v", ringTokens)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_RejectsReplacementWithOriginalId
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_RejectsReplacementWithOriginalId(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	original := f.topologyFailureBuildReplacementSegment(t, runID, 1, 10)
	if verifyCompleteCoverage(original, []core.RepairSegment{original}) {
		t.Error("A replacement with the original's id must not count as coverage")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testVerifyCompleteCoverage_RejectsMultiRangeReplacement
func TestRepairRunnerTopologyChangeFailure_testVerifyCompleteCoverage_RejectsMultiRangeReplacement(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	f.topologyFailureRunner(t, runID)

	original := f.topologyFailureBuildReplacementSegment(t, runID, 1, 10)
	multiReplacement := topologySegment(t, core.NewTimeUUID(), runID, f.unitID, topologyRange(1, 10), topologyRange(20, 30))
	if verifyCompleteCoverage(original, []core.RepairSegment{multiReplacement}) {
		t.Error("A multi-range replacement must not count as coverage")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testReplacementSegmentsPersistReplicasFromTopology
func TestRepairRunnerTopologyChangeFailure_testReplacementSegmentsPersistReplicasFromTopology(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	stored := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100))
	runner := f.topologyFailureRunner(t, runID)

	f.topologyFailureTokens(40)
	// Distinct topology per range, so a copy of "some" topology cannot pass by accident.
	topologyLow := map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc1"}
	topologyHigh := map[string]string{"127.0.0.2": "dc1", "127.0.0.3": "dc1"}
	f.svc.fn = func(seg core.Segment) (map[string]string, error) {
		if seg.BaseRange.Start.Sign() == 0 {
			return maps.Clone(topologyLow), nil
		}
		return maps.Clone(topologyHigh), nil
	}

	original := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if !runner.detectAndHandleTopologyChange(context.Background(), stored.ID, original) {
		t.Fatal("detectAndHandleTopologyChange = false")
	}
	notStarted := f.topologyFailureWithState(t, runID, core.SegmentStateNotStarted)
	if len(notStarted) != 2 {
		t.Fatalf("NOT_STARTED = %v, want 2", topologyKeys(notStarted))
	}
	for _, seg := range notStarted {
		expected := topologyHigh
		if seg.StartToken().Sign() == 0 {
			expected = topologyLow
		}
		if len(seg.Replicas) == 0 {
			t.Error("Replicas must be persisted")
		}
		if !maps.Equal(seg.Replicas, expected) {
			t.Errorf("replicas of %s = %v, want %v", topologyKeys([]core.RepairSegment{seg}), seg.Replicas, expected)
		}
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testIncrementalRunSkipsTopologyRecovery
func TestRepairRunnerTopologyChangeFailure_testIncrementalRunSkipsTopologyRecovery(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	incrementalUnit := enginetest.AddRepairUnit(t, f.ctx.Storage, f.cluster, "test_keyspace",
		enginetest.UnitTables("table1"), enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(false),
		enginetest.UnitNodes("127.0.0.1"), enginetest.UnitRepairThreadCount(1), enginetest.UnitTimeout(30))
	runID := f.topologyFailureCreateRun(t, incrementalUnit.ID)
	stored := f.topologyFailureAddSegment(t, runID, incrementalUnit.ID, nil, topologyRange(0, 100))
	runner := f.topologyFailureRunner(t, runID)

	f.topologyFailureTokens(40)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	original := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if runner.detectAndHandleTopologyChange(context.Background(), stored.ID, original) {
		t.Error("detectAndHandleTopologyChange = true, want false")
	}
	if n := f.topologyFailureCount(t, runID); n != 1 {
		t.Errorf("segments = %d, want 1", n)
	}
	if s := f.topologyFailureSegmentState(t, runID, stored.ID); s != core.SegmentStateNotStarted {
		t.Errorf("original = %s, want NOT_STARTED", s)
	}
}

// topologyFailureLostRetire is the segment DAO of Java's setUpLostRetire: the retire LWT of the
// original (DONE expecting NOT_STARTED) is lost. With apply set it first moves the stored
// original to concurrent through the real DAO, as another Reaper instance would; then it
// answers false. Every other call goes to the real DAO.
type topologyFailureLostRetire struct {
	storage.RepairSegmentDAO
	runID, originalID core.UUID
	concurrent        core.SegmentState
	apply             bool
}

func (d topologyFailureLostRetire) UpdateRepairSegmentStateConditional(ctx context.Context, runID, segmentID core.UUID,
	newState, expected core.SegmentState) (bool, error) {
	if runID != d.runID || segmentID != d.originalID || newState != core.SegmentStateDone ||
		expected != core.SegmentStateNotStarted {
		return d.RepairSegmentDAO.UpdateRepairSegmentStateConditional(ctx, runID, segmentID, newState, expected)
	}
	if d.apply {
		if _, err := d.RepairSegmentDAO.UpdateRepairSegmentStateConditional(ctx, runID, d.originalID, d.concurrent,
			core.SegmentStateNotStarted); err != nil {
			return false, err
		}
	}
	return false, nil
}

// setUpLostRetire is Java's helper of the same name: a stored NOT_STARTED original over (0,100]
// whose retire LWT is lost after concurrentState was applied to it, ring tokens {40} and
// topology {.1: dc1}. It returns the runner and the original's id.
func (f *topologyFailureFixture) topologyFailureSetUpLostRetire(t *testing.T, runID core.UUID,
	concurrentState core.SegmentState) (*RepairRunner, core.UUID) {
	t.Helper()
	originalID := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100)).ID
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return topologyFailureLostRetire{RepairSegmentDAO: real, runID: runID, originalID: originalID,
			concurrent: concurrentState, apply: true}
	}})
	runner := f.topologyFailureRunner(t, runID)
	f.topologyFailureTokens(40)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})
	return runner, originalID
}

// Java: RepairRunnerTopologyChangeFailureTest.testLostRetireLwt_ReReadDone_ReturnsTrue
func TestRepairRunnerTopologyChangeFailure_testLostRetireLwt_ReReadDone_ReturnsTrue(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner, originalID := f.topologyFailureSetUpLostRetire(t, runID, core.SegmentStateDone)

	rng := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if !runner.detectAndHandleTopologyChange(context.Background(), originalID, rng) {
		t.Error("detectAndHandleTopologyChange = false, want true")
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testLostRetireLwt_ReReadDone_RunNotAborted
func TestRepairRunnerTopologyChangeFailure_testLostRetireLwt_ReReadDone_RunNotAborted(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner, originalID := f.topologyFailureSetUpLostRetire(t, runID, core.SegmentStateDone)

	rng := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if err := runner.failRepairDueToOutdatedSegment(context.Background(), originalID, rng); err != nil {
		t.Fatal(err)
	}
	run, ok, err := f.ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), runID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun = %v, %v", ok, err)
	}
	if run.RunState != core.RunStateNotStarted {
		t.Errorf("run state = %s, want NOT_STARTED", run.RunState)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testLostRetireLwt_ReReadRunning_ReturnsFalse
func TestRepairRunnerTopologyChangeFailure_testLostRetireLwt_ReReadRunning_ReturnsFalse(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	runner, originalID := f.topologyFailureSetUpLostRetire(t, runID, core.SegmentStateRunning)

	rng := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if runner.detectAndHandleTopologyChange(context.Background(), originalID, rng) {
		t.Error("detectAndHandleTopologyChange = true, want false")
	}
}

// topologyFailureGoneAfterLostRetire is the segment DAO whose retire LWT is lost and whose
// original is gone from then on (re-read not found). The flag is shared because the Faults func
// runs on every RepairSegmentDao() call.
type topologyFailureGoneAfterLostRetire struct {
	storage.RepairSegmentDAO
	originalID core.UUID
	lost       *topologyFailureCalls
}

func (d topologyFailureGoneAfterLostRetire) UpdateRepairSegmentStateConditional(context.Context, core.UUID, core.UUID,
	core.SegmentState, core.SegmentState) (bool, error) {
	d.lost.inc()
	return false, nil
}

func (d topologyFailureGoneAfterLostRetire) GetRepairSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, bool, error) {
	if d.lost.count() > 0 && segmentID == d.originalID {
		return core.RepairSegment{}, false, nil
	}
	return d.RepairSegmentDAO.GetRepairSegment(ctx, runID, segmentID)
}

// Review Focus 3: the retire LWT is lost and the re-read finds no original: false, Warn "state
// is not found", the segment count untouched.
func TestRepairRunnerTopologyChangeFailure_lostRetireNotFoundGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	originalID := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100)).ID
	lost := &topologyFailureCalls{}
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return topologyFailureGoneAfterLostRetire{RepairSegmentDAO: real, originalID: originalID, lost: lost}
	}})
	runner := f.topologyFailureRunner(t, runID)
	f.topologyFailureTokens(40)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	rng := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if runner.detectAndHandleTopologyChange(context.Background(), originalID, rng) {
		t.Error("detectAndHandleTopologyChange = true, want false")
	}
	if want := "Failed to retire original segment #" + originalID.String() + ": state is not found"; logs.Count(want) != 1 {
		t.Errorf("no %q in logs:\n%s", want, logs)
	}
	if n := f.topologyFailureRunSegmentCount(t, runID); n != 10 {
		t.Errorf("segment count = %d, want 10 (unchanged)", n)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testRunSegmentCountUpdatedAfterSuccessfulRecovery
func TestRepairRunnerTopologyChangeFailure_testRunSegmentCountUpdatedAfterSuccessfulRecovery(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	bg := context.Background()
	runID := f.topologyFailureCreateRun(t, f.unitID) // segmentCount=10 from createRepairRun helper
	stored := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100))
	if n := f.topologyFailureCount(t, runID); n != 1 {
		t.Fatalf("One segment before recovery: %d", n)
	}
	runner := f.topologyFailureRunner(t, runID)

	// Two split tokens inside the range → 3 replacement segments
	f.topologyFailureTokens(40, 70)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	original := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if !runner.detectAndHandleTopologyChange(bg, stored.ID, original) {
		t.Fatal("Recovery must succeed")
	}

	// Verify segment state after recovery: 1 DONE (retired) + 3 NOT_STARTED
	dao := f.ctx.Storage.RepairSegmentDao()
	totalSegments := f.topologyFailureCount(t, runID)
	doneSegments, err := dao.GetSegmentAmountForRepairRunWithState(bg, runID, core.SegmentStateDone)
	if err != nil {
		t.Fatal(err)
	}
	if totalSegments != 4 {
		t.Errorf("Total segments must be 4 after recovery (1 retired + 3 new): %d", totalSegments)
	}
	if doneSegments != 1 {
		t.Errorf("1 segment should be DONE (retired original): %d", doneSegments)
	}

	// The run's persisted segmentCount must now equal the actual total
	if persisted := f.topologyFailureRunSegmentCount(t, runID); persisted != totalSegments {
		t.Errorf("Persisted segmentCount must match actual segment count in DAO: %d, want %d", persisted, totalSegments)
	}

	// Verify repaired never exceeds total: mark all replacements DONE and check
	for _, seg := range f.topologyFailureWithState(t, runID, core.SegmentStateNotStarted) {
		if _, err := dao.UpdateRepairSegmentStateConditional(bg, runID, seg.ID, core.SegmentStateDone,
			core.SegmentStateNotStarted); err != nil {
			t.Fatal(err)
		}
	}
	finalDone, err := dao.GetSegmentAmountForRepairRunWithState(bg, runID, core.SegmentStateDone)
	if err != nil {
		t.Fatal(err)
	}
	if finalTotal := f.topologyFailureRunSegmentCount(t, runID); finalTotal != finalDone {
		t.Errorf("repaired must equal total when all segments are DONE (never repaired > total): done %d, total %d",
			finalDone, finalTotal)
	}
}

// Java: RepairRunnerTopologyChangeFailureTest.testRunSegmentCountUnchangedWhenRecoveryFails
//
// Review Focus 1's original-stays-NOT_STARTED is asserted here too; the storage-error variant is
// the GoExtra subtest of testCreateMissingReplacementSegments_ExceptionHandling.
func TestRepairRunnerTopologyChangeFailure_testRunSegmentCountUnchangedWhenRecoveryFails(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	stored := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100))
	countBefore := f.topologyFailureRunSegmentCount(t, runID)
	runner := f.topologyFailureRunner(t, runID)

	// Split token inside range → two replacement candidates
	f.topologyFailureTokens(50)
	// Empty topology → no valid coordinators → recovery must fail
	f.topologyFailureTopology(map[string]string{})

	original := topologyFailureSegmentRange(t, topologyRange(0, 100))
	if runner.detectAndHandleTopologyChange(context.Background(), stored.ID, original) {
		t.Error("Recovery must fail when no coordinators available")
	}
	if countAfter := f.topologyFailureRunSegmentCount(t, runID); countAfter != countBefore {
		t.Errorf("segmentCount must be unchanged when recovery fails: %d, want %d", countAfter, countBefore)
	}
	if s := f.topologyFailureSegmentState(t, runID, stored.ID); s != core.SegmentStateNotStarted {
		t.Errorf("original = %s, want NOT_STARTED", s)
	}
}

// topologyFailureCountingRunDao counts UpdateRepairRun calls.
type topologyFailureCountingRunDao struct {
	storage.RepairRunDAO
	updates topologyFailureCalls
}

func (d *topologyFailureCountingRunDao) UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error) {
	d.updates.inc()
	return d.RepairRunDAO.UpdateRepairRun(ctx, run)
}

// Java: RepairRunnerTopologyChangeFailureTest.testRunSegmentCountIdempotentOnLostLwtPath
//
// Review Focus 4: the second recovery's updateRunSegmentCount sees the right count and writes
// nothing (the second runner's run DAO counts UpdateRepairRun calls).
func TestRepairRunnerTopologyChangeFailure_testRunSegmentCountIdempotentOnLostLwtPath(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)
	originalID := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(0, 100)).ID
	original := topologyFailureSegmentRange(t, topologyRange(0, 100))

	// First recovery: normal retire succeeds (LWT wins)
	runner1 := f.topologyFailureRunner(t, runID)
	f.topologyFailureTokens(50)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})
	if !runner1.detectAndHandleTopologyChange(context.Background(), originalID, original) {
		t.Fatal("First recovery must succeed")
	}
	countAfterFirst := f.topologyFailureRunSegmentCount(t, runID)
	if actualAfterFirst := f.topologyFailureCount(t, runID); actualAfterFirst != countAfterFirst {
		t.Errorf("Count after first recovery must match actual: %d, want %d", countAfterFirst, actualAfterFirst)
	}

	// Second recovery: LWT fails, re-read shows DONE (already retired). The wrapped DAO simulates
	// the lost-LWT path without touching the already-DONE original.
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return topologyFailureLostRetire{RepairSegmentDAO: real, runID: runID, originalID: originalID}
	}})
	runDao := &topologyFailureCountingRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao()}
	runner2 := f.topologyFailureRunnerWithDao(t, runID, runDao)

	// The original is already DONE, so the lost-LWT re-read path fires → updateRunSegmentCount
	if !runner2.detectAndHandleTopologyChange(context.Background(), originalID, original) {
		t.Fatal("Second recovery (lost-LWT/already-DONE) must succeed")
	}
	countAfterSecond := f.topologyFailureRunSegmentCount(t, runID)
	if actualAfterSecond := f.topologyFailureCount(t, runID); actualAfterSecond != countAfterSecond {
		t.Errorf("Count after second recovery must still match actual: %d, want %d", countAfterSecond, actualAfterSecond)
	}
	if countAfterFirst != countAfterSecond {
		t.Errorf("Count must not change between first and second recovery (idempotent): %d then %d",
			countAfterFirst, countAfterSecond)
	}
	if n := runDao.updates.count(); n != 0 {
		t.Errorf("second recovery wrote the run %d times, want 0", n)
	}
}

// topologyFailureCreateRunWithSegments is Java's createRepairRunWithSegments: a RUNNING run with
// segment count 1 and one segment (0,100].
func (f *topologyFailureFixture) topologyFailureCreateRunWithSegments(t *testing.T) core.UUID {
	t.Helper()
	bg := context.Background()
	s, err := core.NewSegmentBuilder().WithTokenRange(topologyRange(0, 100)).Build()
	if err != nil {
		t.Fatal(err)
	}
	dao := f.ctx.Storage.RepairRunDao()
	run, err := dao.AddRepairRun(bg, core.NewRepairRunBuilder(f.cluster.Name, f.unitID).WithIntensity(0.5).
		WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(s, f.unitID)})
	if err != nil {
		t.Fatal(err)
	}
	// Transition to RUNNING so endRepairRun() can mark DONE (Builder requires startTime for DONE).
	running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(f.ctx.Clock.Now()).Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dao.UpdateRepairRun(bg, running); err != nil {
		t.Fatal(err)
	}
	return run.ID
}

// Java: RepairRunnerTopologyChangeFailureTest.testEndRepairRunWritesCorrectSegmentCountAfterStaleClobber
//
// Java's createRepairRunnerWithEndRepairRunSupport mocks RepairManager and SchedulingManager:
// the fixture's real RepairManager stands in (the runner is not registered, removeRunner is a
// no-op) and the SchedulingManager is nil (the call is skipped).
func TestRepairRunnerTopologyChangeFailure_testEndRepairRunWritesCorrectSegmentCountAfterStaleClobber(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	bg := context.Background()
	runID := f.topologyFailureCreateRunWithSegments(t)
	runDao := f.ctx.Storage.RepairRunDao()
	segDao := f.ctx.Storage.RepairSegmentDao()

	// Capture the run BEFORE recovery — this is the stale copy a racing writer would hold.
	preRecoverySnapshot, ok, err := runDao.GetRepairRun(bg, runID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun = %v, %v", ok, err)
	}
	staleCount := preRecoverySnapshot.SegmentCount // 1

	runner := f.topologyFailureRunner(t, runID)

	// Topology split: [0,100) → [0,50) + [50,100).
	// After recovery: 1 retired DONE + 2 NOT_STARTED replacements = 3 total segment rows.
	originalSeg, ok, err := segDao.GetRepairSegmentByTokenRange(bg, runID, f.unitID, big.NewInt(0), big.NewInt(100))
	if err != nil || !ok {
		t.Fatalf("GetRepairSegmentByTokenRange = %v, %v", ok, err)
	}
	originalRange := topologyFailureSegmentRange(t, topologyRange(0, 100))
	f.topologyFailureTokens(50)
	f.topologyFailureTopology(map[string]string{"127.0.0.1": "dc1"})

	if !runner.detectAndHandleTopologyChange(bg, originalSeg.ID, originalRange) {
		t.Fatal("Recovery must succeed")
	}

	// expectedCount = all segment rows in the DAO after recovery (retired + replacements).
	expectedCount := f.topologyFailureCount(t, runID)
	if n := f.topologyFailureRunSegmentCount(t, runID); n != expectedCount {
		t.Errorf("segmentCount after recovery must equal actual DAO segment count: %d, want %d", n, expectedCount)
	}
	if staleCount == expectedCount {
		t.Errorf("expectedCount must differ from stale pre-recovery count: both %d", staleCount)
	}

	// Simulate a racing stale-copy write (pause/intensity update on another Reaper instance that
	// read the run before recovery ran). This reverts segment_count back to staleCount.
	stale, err := preRecoverySnapshot.With().WithLastEvent("racing stale-copy write").Build(runID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runDao.UpdateRepairRun(bg, stale); err != nil {
		t.Fatal(err)
	}
	if n := f.topologyFailureRunSegmentCount(t, runID); n != staleCount {
		t.Errorf("Stale-copy write must have clobbered the corrected count: %d, want %d", n, staleCount)
	}

	// Mark all segments DONE so endRepairRun() sees segmentsDone == segmentsTotal.
	segs, err := segDao.GetRepairSegmentsForRun(bg, runID)
	if err != nil {
		t.Fatal(err)
	}
	for _, seg := range segs {
		if seg.State != core.SegmentStateDone {
			if _, err := segDao.UpdateRepairSegmentStateConditional(bg, runID, seg.ID, core.SegmentStateDone, seg.State); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := runner.endRepairRun(bg); err != nil {
		t.Fatalf("endRepairRun: %v", err)
	}

	done, ok, err := runDao.GetRepairRun(bg, runID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun = %v, %v", ok, err)
	}
	if done.RunState != core.RunStateDone {
		t.Errorf("Run must be DONE: %s", done.RunState)
	}
	if done.SegmentCount != expectedCount {
		t.Errorf("segmentCount in DONE run must equal actual segments, not the stale pre-recovery value: %d, want %d",
			done.SegmentCount, expectedCount)
	}
}

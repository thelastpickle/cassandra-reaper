package service

// Java: RepairRunnerSegmentSplittingTest. Java calls RepairRunner's private methods by
// reflection (invoke*); these tests call the unexported Go functions directly. The coverage and
// rangesUnchanged checks are plain functions in Go (they read no runner state), so most cases
// need no runner. Java's setUp (stored cluster, unit, bootstrap run, runner on a mocked facade
// and RepairRunService) is newTopologyFailureFixture plus topologyFailureCreateRun and
// topologyFailureRunner (RGO-28). Helpers new to this file carry the splitting prefix.
//
// The eight DAO cases are ported in RGO-10 (internal/storage/repair_segment_split_test.go) and
// skipped here so the full list of Java cases stays visible.

import (
	"context"
	"math"
	"math/big"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const splittingPortedInRGO10 = "ported in RGO-10: internal/storage/repair_segment_split_test.go"

// splittingSegment is Java's createSegment(start, end, NOT_STARTED): a segment over [start, end)
// with a random id and a random run id. Every Java call passes NOT_STARTED, the builder's
// default.
func splittingSegment(t *testing.T, start, end int64) core.RepairSegment {
	t.Helper()
	return topologySegment(t, core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID(), topologyRange(start, end))
}

// splittingCoverage is Java's invokeVerifyCompleteCoverage over splittingSegment values: the
// original [orig[0], orig[1]) against one replacement per pair, in the order given.
func splittingCoverage(t *testing.T, orig [2]int64, reps ...[2]int64) bool {
	t.Helper()
	replacements := []core.RepairSegment{}
	for _, r := range reps {
		replacements = append(replacements, splittingSegment(t, r[0], r[1]))
	}
	return verifyCompleteCoverage(splittingSegment(t, orig[0], orig[1]), replacements)
}

// splittingSplit is splitTokenRange of [start, end) at the sorted ring tokens, as "start:end"
// keys in the order returned.
func splittingSplit(t *testing.T, start, end int64, ring ...int64) []string {
	t.Helper()
	rng := topologyRange(start, end)
	original := topologySegment(t, core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID(), rng)
	tokens := topologyTokens(ring...)
	slices.SortFunc(tokens, func(a, b *big.Int) int { return a.Cmp(b) })
	return topologyKeys((&RepairRunner{}).splitTokenRange(rng, tokens, original))
}

func TestRepairRunnerSegmentSplitting_testSimpleSegmentSplit(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{1, 10}, [2]int64{1, 4}, [2]int64{4, 7}, [2]int64{7, 10}) {
		t.Error("Coverage should be complete for simple split")
	}
}

func TestRepairRunnerSegmentSplitting_testNoSplitRequired(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{1, 10}, [2]int64{1, 10}) {
		t.Error("Coverage should be complete when no split needed")
	}
}

func TestRepairRunnerSegmentSplitting_testSingleBoundarySplit(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{0, 100}, [2]int64{0, 50}, [2]int64{50, 100}) {
		t.Error("Coverage should be complete for single boundary split")
	}
}

func TestRepairRunnerSegmentSplitting_testMultipleBoundariesSplit(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{0, 1000}, [2]int64{0, 100}, [2]int64{100, 300}, [2]int64{300, 600},
		[2]int64{600, 800}, [2]int64{800, 1000}) {
		t.Error("Coverage should be complete for multiple boundaries")
	}
}

func TestRepairRunnerSegmentSplitting_testMissingRangeDetected(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Missing range [4, 7)
	if splittingCoverage(t, [2]int64{1, 10}, [2]int64{1, 4}, [2]int64{7, 10}) {
		t.Error("Coverage should be incomplete with missing range")
	}
}

func TestRepairRunnerSegmentSplitting_testOverlappingRangesDetected(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Overlapping: [1,5) and [4,10) overlap at [4,5)
	if splittingCoverage(t, [2]int64{1, 10}, [2]int64{1, 5}, [2]int64{4, 10}) {
		t.Error("Coverage should be incomplete with overlapping ranges")
	}
}

func TestRepairRunnerSegmentSplitting_testEmptyReplacementSet(t *testing.T) {
	checkNoGoroutineLeak(t)
	if splittingCoverage(t, [2]int64{1, 10}) {
		t.Error("Coverage should be incomplete with empty replacement set")
	}
}

func TestRepairRunnerSegmentSplitting_testWrongStartToken(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Starts at 2 instead of 1
	if splittingCoverage(t, [2]int64{1, 10}, [2]int64{2, 10}) {
		t.Error("Coverage should be incomplete with wrong start token")
	}
}

func TestRepairRunnerSegmentSplitting_testWrongEndToken(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Ends at 9 instead of 10
	if splittingCoverage(t, [2]int64{1, 10}, [2]int64{1, 9}) {
		t.Error("Coverage should be incomplete with wrong end token")
	}
}

// Java checks coverage only. Go also splits [100, 200) at a ring token equal to its start (the
// plan's Review Focus 1): the start token is dropped by distinct(), so no zero-length piece.
func TestRepairRunnerSegmentSplitting_testBoundaryAtStartToken(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Boundary at 100 (start token) should not create zero-length segment
	if !splittingCoverage(t, [2]int64{100, 200}, [2]int64{100, 150}, [2]int64{150, 200}) {
		t.Error("Coverage should be complete with boundary at start")
	}

	want := []string{"100:150", "150:200"}
	if got := splittingSplit(t, 100, 200, 100, 150); !slices.Equal(got, want) {
		t.Errorf("splitTokenRange = %v, want %v", got, want)
	}
}

// Java checks coverage only. Go also splits [100, 200) at a ring token equal to its end (the
// plan's Review Focus 1): isTokenInRange excludes the end, so no zero-length piece.
func TestRepairRunnerSegmentSplitting_testBoundaryAtEndToken(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Boundary at 200 (end token) should not create zero-length segment
	if !splittingCoverage(t, [2]int64{100, 200}, [2]int64{100, 150}, [2]int64{150, 200}) {
		t.Error("Coverage should be complete with boundary at end")
	}

	want := []string{"100:150", "150:200"}
	if got := splittingSplit(t, 100, 200, 150, 200); !slices.Equal(got, want) {
		t.Errorf("splitTokenRange = %v, want %v", got, want)
	}
}

func TestRepairRunnerSegmentSplitting_testDaoFindsByTokenRange(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testDaoReturnsEmptyForNonExistentSegment(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testDaoConditionalUpdateSucceedsWhenStateMatches(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testDaoConditionalUpdateFailsWhenStateDoesNotMatch(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testAddRepairSegments_IsAppendOnly(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testBatchSegmentCreation(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testConditionalUpdateToDone_Success(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testConditionalUpdateToDone_FailsWhenStateChanged(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip(splittingPortedInRGO10)
}

func TestRepairRunnerSegmentSplitting_testCoverageVerification_SuccessPath(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{100, 500}, [2]int64{100, 200}, [2]int64{200, 350}, [2]int64{350, 500}) {
		t.Error("Coverage should be complete with perfect coverage")
	}
}

// Java's case holds no zero-length replacement despite its name (its [150, 150) comment has no
// segment); ported as written. The skip itself is pinned by the Boundary cases above.
func TestRepairRunnerSegmentSplitting_testZeroLengthSegment_Skipped(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{100, 200}, [2]int64{100, 150}, [2]int64{150, 200}) {
		t.Error("Coverage should be complete even with zero-length segment filtered")
	}
}

// Duplicate ring tokens in the facade's answer (the plan's Review Focus 2): Java's distinct()
// drops the repeat, so the split has no zero-length piece. Goes through computeReplacementSegments
// so the facade's answer is the input.
func TestRepairRunnerSegmentSplitting_duplicateRingTokensGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newTopologyFailureFixture(t)
	runner := f.topologyFailureRunner(t, f.topologyFailureCreateRun(t, f.unitID))
	f.topologyFailureTokens(100, 50, 0, 50, 100, 50)
	original := topologySegment(t, core.NewTimeUUID(), core.NewTimeUUID(), f.unitID, topologyRange(0, 100))

	got := runner.computeReplacementSegments(context.Background(), original, original.TokenRange)

	want := []string{"0:50", "50:100"}
	if keys := topologyKeys(got); !slices.Equal(keys, want) {
		t.Fatalf("computeReplacementSegments = %v, want %v", keys, want)
	}
	if !verifyCompleteCoverage(original, got) {
		t.Error("verifyCompleteCoverage = false, want true")
	}
}

// splittingSegmentForRun is Java's buildSegmentForRun: a NOT_STARTED segment of runID and unitID
// over [start, end) with a random id.
func splittingSegmentForRun(t *testing.T, runID, unitID core.UUID, start, end int64) core.RepairSegment {
	t.Helper()
	return topologySegment(t, core.NewTimeUUID(), runID, unitID, topologyRange(start, end))
}

// splittingCreateMissing is Java's invokeCreateMissingReplacementSegments: the original is not
// stored and has an unrelated range [-1000, -900), so it never matches a lookup.
func splittingCreateMissing(t *testing.T, runner *RepairRunner, unitID core.UUID,
	replacements []core.RepairSegment) ([]core.RepairSegment, error) {
	t.Helper()
	original := splittingSegmentForRun(t, replacements[0].RunID, unitID, -1000, -900)
	return runner.createMissingReplacementSegments(context.Background(), replacements, original)
}

// splittingFixture is Java's setUp (stored cluster and unit, a bootstrap run with no segments,
// the runner on a mocked facade and RepairRunService) and returns the runner.
func splittingFixture(t *testing.T) (*topologyFailureFixture, *RepairRunner) {
	t.Helper()
	f := newTopologyFailureFixture(t)
	return f, f.topologyFailureRunner(t, f.topologyFailureCreateRun(t, f.unitID))
}

// splittingAssertKeys fails unless segs carry the "start:end" keys want, in order.
func splittingAssertKeys(t *testing.T, segs []core.RepairSegment, want ...string) {
	t.Helper()
	if got := topologyKeys(segs); !slices.Equal(got, want) {
		t.Fatalf("segments = %v, want %v", got, want)
	}
}

// Java adds the batch with the DAO directly; Go goes through createMissingReplacementSegments
// with the real store (plan Decision 4), then finds each replacement by its range as Java does.
func TestRepairRunnerSegmentSplitting_testBatchCreateReplacementSegments_AllNew(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, runner := splittingFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)

	// Create 5 replacement segments in batch
	replacements := []core.RepairSegment{}
	for i := int64(0); i < 5; i++ {
		replacements = append(replacements, splittingSegmentForRun(t, runID, f.unitID, i*100, (i+1)*100))
	}
	if _, err := splittingCreateMissing(t, runner, f.unitID, replacements); err != nil {
		t.Fatal(err)
	}

	// Verify all segments were created
	for i := int64(0); i < 5; i++ {
		start, end := big.NewInt(i*100), big.NewInt((i+1)*100)
		seg, ok, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentByTokenRange(context.Background(),
			runID, f.unitID, start, end)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("Segment [%s, %s) should exist", start, end)
		}
		if seg.StartToken().Cmp(start) != 0 {
			t.Errorf("Segment start token should match: %s, want %s", seg.StartToken(), start)
		}
		if seg.EndToken().Cmp(end) != 0 {
			t.Errorf("Segment end token should match: %s, want %s", seg.EndToken(), end)
		}
	}
}

// Java simulates createMissingReplacementSegments' loop against the DAO; Go calls it (plan
// Decision 4). The pre-existing [1, 4) is reused, not written again.
func TestRepairRunnerSegmentSplitting_testCreateReplacementSegments_SomeAlreadyExist(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, runner := splittingFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)

	// Pre-create one segment [1, 4)
	existing := f.topologyFailureAddSegment(t, runID, f.unitID, nil, topologyRange(1, 4))

	// Now try to create all three segments [1,4), [4,7), [7,10)
	created, err := splittingCreateMissing(t, runner, f.unitID, []core.RepairSegment{
		splittingSegmentForRun(t, runID, f.unitID, 1, 4),
		splittingSegmentForRun(t, runID, f.unitID, 4, 7),
		splittingSegmentForRun(t, runID, f.unitID, 7, 10),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify all 3 segments exist, each with the correct range
	if len(created) != 3 {
		t.Fatalf("Should have 3 segments total: %d", len(created))
	}
	splittingAssertKeys(t, created, "1:4", "4:7", "7:10")
	if created[0].ID != existing.ID {
		t.Errorf("[1, 4) = %s, want the existing segment %s", created[0].ID, existing.ID)
	}
	if n := f.topologyFailureCount(t, runID); n != 3 {
		t.Errorf("stored segments = %d, want 3", n)
	}
}

// Original [9B, -5B), internal token -8B: [9B, -8B), [-8B, -5B) in ring traversal order.
func TestRepairRunnerSegmentSplitting_testWrapAroundSplitWithOneInternalToken(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{9e18, -5e18}, [2]int64{9e18, -8e18}, [2]int64{-8e18, -5e18}) {
		t.Error("Wrap-around split with one internal token should have complete coverage")
	}
}

// Original [8B, -7B) split at MAX and MIN: [8B, MAX) non-wrapping, [MAX, MIN) wrapping,
// [MIN, -7B) non-wrapping. Ring order from start: 8B → MAX → MIN → -7B.
func TestRepairRunnerSegmentSplitting_testWrapAroundSplitWithMultipleTokensPreservesRingOrder(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{8e18, -7e18}, [2]int64{8e18, math.MaxInt64},
		[2]int64{math.MaxInt64, math.MinInt64}, [2]int64{math.MinInt64, -7e18}) {
		t.Error("Wrap-around split with multiple tokens should preserve ring order")
	}
}

// Original [9B, -8B) split at MIN: [9B, MIN) wrapping, [MIN, -8B) non-wrapping.
func TestRepairRunnerSegmentSplitting_testWrapAroundCoverageVerificationSucceeds(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{9e18, -8e18}, [2]int64{9e18, math.MinInt64}, [2]int64{math.MinInt64, -8e18}) {
		t.Error("Valid wrap-around replacements should pass coverage verification")
	}
}

// A = [9B, MIN) and C = [-9B, -8B) are both enclosed by [9B, -8B); B = [MIN, -9B) is absent, so
// verifyRangeCoverage finds the gap between A.end = MIN and C.start = -9B.
func TestRepairRunnerSegmentSplitting_testWrapAroundCoverageVerificationFailsWithGap(t *testing.T) {
	checkNoGoroutineLeak(t)
	if splittingCoverage(t, [2]int64{9e18, -8e18}, [2]int64{9e18, math.MinInt64}, [2]int64{-9e18, -8e18}) {
		t.Error("verifyRangeCoverage must detect the gap between A.end=MIN and C.start=-9B")
	}
}

// MIN comes right after MAX in ring traversal. Java checks coverage only; Go also splits
// [MAX, MIN+1000) at MIN and asserts Java's order of the pieces (plan Decision 2, the ticket's
// acceptance criterion): ringDistanceFromStart(MIN, MAX) is 1, so MIN sorts right after MAX.
func TestRepairRunnerSegmentSplitting_testLongMaxToMinBoundaryOrdering(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{math.MaxInt64, math.MinInt64 + 1000},
		[2]int64{math.MaxInt64, math.MinInt64}, [2]int64{math.MinInt64, math.MinInt64 + 1000}) {
		t.Error("MAX_VALUE to MIN_VALUE boundary should be handled correctly")
	}

	want := []string{"9223372036854775807:-9223372036854775808", "-9223372036854775808:-9223372036854774808"}
	if got := splittingSplit(t, math.MaxInt64, math.MinInt64+1000, math.MinInt64); !slices.Equal(got, want) {
		t.Errorf("splitTokenRange = %v, want %v", got, want)
	}
	if d := ringDistanceFromStart(big.NewInt(math.MinInt64), big.NewInt(math.MaxInt64)); d.Cmp(big.NewInt(1)) != 0 {
		t.Errorf("ringDistanceFromStart(MIN, MAX) = %s, want 1", d)
	}
}

func TestRepairRunnerSegmentSplitting_testNormalRangeSplitStillWorks(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{100, 500}, [2]int64{100, 300}, [2]int64{300, 500}) {
		t.Error("Normal range split should still work with ring distance ordering")
	}
}

// The valid split of [9B, -8B) at MIN, supplied in reverse ring order.
func TestRepairRunnerSegmentSplitting_testWrapAroundCoverageVerificationHandlesAnyOrder(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{9e18, -8e18}, [2]int64{math.MinInt64, -8e18}, [2]int64{9e18, math.MinInt64}) {
		t.Error("Wrap-around replacements should pass regardless of input order")
	}
}

// Two coalesced wrap-around ranges, numerically out of ring order, with the same (start, end)
// pairs listed in reverse order.
func TestRepairRunnerSegmentSplitting_testRangesUnchanged_WrapAroundCoalescedSameSet(t *testing.T) {
	checkNoGoroutineLeak(t)
	originalRanges := []core.RingRange{topologyRange(9e18, -5e18), topologyRange(-3e18, 2e18)}
	replacements := []core.RepairSegment{splittingSegment(t, -3e18, 2e18), splittingSegment(t, 9e18, -5e18)}

	if !rangesUnchanged(originalRanges, replacements) {
		t.Error("Wrap-around coalesced ranges with same (start,end) pairs must be considered unchanged" +
			" regardless of list order")
	}
}

func TestRepairRunnerSegmentSplitting_testRangesUnchanged_DifferentRangeReturnsFalse(t *testing.T) {
	checkNoGoroutineLeak(t)
	originalRanges := []core.RingRange{topologyRange(9e18, -5e18)}
	// Replacement has a different end token
	replacements := []core.RepairSegment{splittingSegment(t, 9e18, -4e18)}

	if rangesUnchanged(originalRanges, replacements) {
		t.Error("A different replacement range must not be considered unchanged")
	}
}

// [9B, -8B) split at MIN gives [9B, MIN), itself wrapping: it must not be dropped by the
// containment filter.
func TestRepairRunnerSegmentSplitting_testVerifyCompleteCoverage_WrappingSubRangeNotDropped(t *testing.T) {
	checkNoGoroutineLeak(t)
	if !splittingCoverage(t, [2]int64{9e18, -8e18}, [2]int64{9e18, math.MinInt64}, [2]int64{math.MinInt64, -8e18}) {
		t.Error("verifyCompleteCoverage must accept a wrapping sub-range [9B, MIN) as covering part of" +
			" the wrapping original [9B, -8B)")
	}
}

func TestRepairRunnerSegmentSplitting_testVerifyCompleteCoverage_WrappingSubRangeWithGapStillFails(t *testing.T) {
	checkNoGoroutineLeak(t)
	if splittingCoverage(t, [2]int64{9e18, -8e18}, [2]int64{9e18, math.MinInt64}, [2]int64{-9e18, -8e18}) {
		t.Error("verifyCompleteCoverage must detect the gap between [9B,MIN).end=MIN and [-9B,-8B).start=-9B")
	}
}

// Java swaps the runner's storage by reflection for a DAO whose addRepairSegments is a no-op and
// whose lookups find nothing. Go wraps the store with topologyMissingAfterWrite (the write is
// dropped; findSegmentByRangeExcluding's GetRepairSegmentsForRun reads the real DAO, which
// holds nothing for the range) (plan Decision 3).
func TestRepairRunnerSegmentSplitting_testCreateMissingReplacementSegments_ThrowsWhenPostWriteFetchMissing(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, runner := splittingFixture(t)
	f.topologyFailureCreateRun(t, f.unitID)
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return topologyMissingAfterWrite{RepairSegmentDAO: real}
	}})

	// A single replacement segment whose write will "succeed" but disappear on fetch
	created, err := splittingCreateMissing(t, runner, f.unitID, []core.RepairSegment{splittingSegment(t, 1, 10)})

	if created != nil {
		t.Errorf("created = %v, want nil", topologyKeys(created))
	}
	ise := assertIllegalState(t, err)
	if want := "Replacement segment for range [1, 10) was not found after creation"; ise.Message != want {
		t.Errorf("message = %q, want %q", ise.Message, want)
	}
}

func TestRepairRunnerSegmentSplitting_testCreateMissingReplacementSegments_AllCreatedSuccessfully(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, runner := splittingFixture(t)
	runID := f.topologyFailureCreateRun(t, f.unitID)

	created, err := splittingCreateMissing(t, runner, f.unitID, []core.RepairSegment{
		splittingSegmentForRun(t, runID, f.unitID, 1, 4),
		splittingSegmentForRun(t, runID, f.unitID, 4, 7),
		splittingSegmentForRun(t, runID, f.unitID, 7, 10),
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(created) != 3 {
		t.Fatalf("All three replacement segments must be returned: %d", len(created))
	}
	splittingAssertKeys(t, created, "1:4", "4:7", "7:10")
}

// A full-ring range [x, x) (the plan's Review Focus 3), faithful to Java (see RGO-27's note).
// Java by hand for [5, 5) with ring tokens {0, 10}: isTokenInRange takes the wrap branch
// (start < end is false), so token > 5 || token < 5 holds for both; splitTokens = [5, 0, 10, 5];
// distinct() drops the trailing 5, leaving [5, 0, 10]; ring distance from 5 is 0, MAX-5+1+(0-MIN)
// and 5, so the order is [5, 10, 0]; the pairs are [5, 10) and [10, 0). The piece [0, 5) is
// missing, so coverage fails (the last piece ends at 0, not 5). A ring token equal to x is not
// in the range, leaving [5] alone: no replacements.
func TestRepairRunnerSegmentSplitting_fullRingGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	original := splittingSegment(t, 5, 5)
	rng := original.TokenRange.TokenRanges[0]

	got := (&RepairRunner{}).splitTokenRange(rng, topologyTokens(0, 10), original)
	splittingAssertKeys(t, got, "5:10", "10:0")
	if verifyCompleteCoverage(original, got) {
		t.Error("verifyCompleteCoverage = true, want false (Java drops the closing piece)")
	}

	if alone := (&RepairRunner{}).splitTokenRange(rng, topologyTokens(5), original); len(alone) != 0 {
		t.Errorf("splitTokenRange at x alone = %v, want none", topologyKeys(alone))
	}
}

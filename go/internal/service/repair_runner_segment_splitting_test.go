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
	"math/big"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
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

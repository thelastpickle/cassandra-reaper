package service

// RepairRunner, part 3 (RGO-27): topology change detection and recovery, RepairRunner.java
// lines 992–1636 (detectAndHandleTopologyChange through retireOriginalSegment), in Java's order.
// failRepairDueToOutdatedSegment and updateRunSegmentCount (lines 931–991 and 1575–1605) live in
// repair_runner.go.
//
// Java member                          | Go member                         | Notes
// detectAndHandleTopologyChange        | (*RepairRunner).detectAndHandleTopologyChange | Returns only a bool: Java catches everything inside.
// computeReplacementSegments           | (*RepairRunner).computeReplacementSegments    |
// splitTokenRange                      | (*RepairRunner).splitTokenRange               |
// rangesUnchanged                      | rangesUnchanged                   | Plain function: reads no runner state.
// MURMUR3_MIN_TOKEN, MURMUR3_MAX_TOKEN | murmur3MinToken, murmur3MaxToken  | Never written to; arithmetic always goes into a new big.Int.
// isTokenInRange                       | isTokenInRange                    | Plain function.
// ringDistanceFromStart                | ringDistanceFromStart             | Plain function. Only Sub/Add/Cmp, as Java: no mod/rem.
// createMissingReplacementSegments     | (*RepairRunner).createMissingReplacementSegments | Java's IllegalStateException is *IllegalStateError.
// findSegmentByRangeExcluding          | (*RepairRunner).findSegmentByRangeExcluding |
// verifyCompleteCoverage               | verifyCompleteCoverage            | Plain function. A zero id is Java's null id.
// verifyRangeCoverage                  | verifyRangeCoverage               | Plain function.
// retireOriginalSegment                | (*RepairRunner).retireOriginalSegment |
//
// "LWT" (Cassandra's lightweight transaction) is kept in names and comments for diffability. On
// SQLite, RepairSegmentDAO.UpdateRepairSegmentStateConditional is the LWT's equivalent: the
// "lost LWT" path applies when it returns false.
//
// Locking: failRepairDueToOutdatedSegment holds r.mu while calling detectAndHandleTopologyChange.
// Nothing reached from here may take r.mu, call UpdateLastEvent or call endRepairRun.

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// computeReplacementSegments computes replacement segments for an original segment based on
// the current topology. Every token range of segmentTokenRange (a segment can hold several
// coalesced ranges) is split independently using the current ring token boundaries. The
// replacements are never coalesced back together: each carries exactly one token range, which
// keeps per-range coverage verification simple and correct.
//
// Java: RepairRunner.computeReplacementSegments
func (r *RepairRunner) computeReplacementSegments(ctx context.Context, originalSegment core.RepairSegment,
	segmentTokenRange core.Segment) []core.RepairSegment {
	log := slog.Default()
	log.Info(fmt.Sprintf("Computing replacement segments for original segment #%s", originalSegment.ID))

	replacements := []core.RepairSegment{}

	// Get current ring tokens from the cluster. Copy into a new slice: the slice is sorted in
	// place below and the facade's answer is not ours to change.
	tokens, err := r.clusterFacade.GetTokens(ctx, r.cluster)
	if err != nil {
		// Java: catch (ReaperException e)
		log.Error("Reaper error computing replacement segments", "error", err)
		return replacements
	}
	ringTokens := slices.Clone(tokens)

	if len(ringTokens) == 0 {
		log.Warn("No ring tokens available from cluster")
		return replacements
	}

	// Sort ring tokens
	slices.SortFunc(ringTokens, func(a, b *big.Int) int { return a.Cmp(b) })

	// Process every original token range independently so that segments with multiple
	// coalesced ranges are fully covered by the replacements, not just the base range.
	for _, originalRange := range segmentTokenRange.TokenRanges {
		replacements = append(replacements, r.splitTokenRange(originalRange, ringTokens, originalSegment)...)
	}

	log.Info(fmt.Sprintf("Computed %d replacement segments across %d original token range(s)",
		len(replacements), len(segmentTokenRange.TokenRanges)))

	return replacements
}

// splitTokenRange splits a single original token range into replacement segments using the
// current ring token boundaries. Each replacement carries exactly one token range (coalescing is
// disabled for this recovery path) and the run and unit of originalSegment.
//
// Java: RepairRunner.splitTokenRange
func (r *RepairRunner) splitTokenRange(originalRange core.RingRange, sortedRingTokens []*big.Int,
	originalSegment core.RepairSegment) []core.RepairSegment {
	log := slog.Default()
	replacements := []core.RepairSegment{}

	startToken := originalRange.Start
	endToken := originalRange.End

	log.Debug(fmt.Sprintf("Original token range: [%s, %s)", startToken, endToken))

	// Collect all split tokens: start + internal ring tokens + end
	splitTokens := []*big.Int{startToken}

	for _, token := range sortedRingTokens {
		if isTokenInRange(token, startToken, endToken) {
			splitTokens = append(splitTokens, token)
		}
	}

	splitTokens = append(splitTokens, endToken)

	// Remove duplicates (Java's distinct(): the first occurrence stays, in order)
	distinct := make([]*big.Int, 0, len(splitTokens))
	for _, token := range splitTokens {
		if !slices.ContainsFunc(distinct, func(d *big.Int) bool { return d.Cmp(token) == 0 }) {
			distinct = append(distinct, token)
		}
	}
	splitTokens = distinct

	// Sort by ring distance from start (handles both normal and wrap-around ranges). Stable, as
	// Java's List.sort.
	slices.SortStableFunc(splitTokens, func(a, b *big.Int) int {
		return ringDistanceFromStart(a, startToken).Cmp(ringDistanceFromStart(b, startToken))
	})

	log.Info(fmt.Sprintf("Found %d boundary tokens for splitting range [%s, %s)", len(splitTokens), startToken, endToken))

	// Create replacement segments for each consecutive pair
	for i := 0; i < len(splitTokens)-1; i++ {
		subStart := splitTokens[i]
		subEnd := splitTokens[i+1]

		// Skip zero-length ranges
		if subStart.Cmp(subEnd) == 0 {
			log.Debug(fmt.Sprintf("Skipping zero-length range [%s, %s)", subStart, subEnd))
			continue
		}

		subRange := core.NewRingRange(subStart, subEnd)
		// Coalescing is intentionally disabled here: each replacement segment gets its own single
		// token range so coverage of every original range can be verified independently.
		replacement := mustBuildReplacement(subRange, nil, originalSegment.RepairUnitID, originalSegment.RunID)

		replacements = append(replacements, replacement)

		log.Debug(fmt.Sprintf("Created replacement segment for range [%s, %s)", subStart, subEnd))
	}

	return replacements
}

// mustBuildReplacement is Java's
// RepairSegment.builder(Segment.builder().withTokenRange(r).withReplicas(replicas).build(), unitID)
// .withRunId(runID).withState(NOT_STARTED).build(). Its build errors (a zero run or unit id) are
// Java's unchecked NullPointerException; the original segment comes from storage, so they
// cannot happen, and a panic reaches Run's catch branch as Java's exception would.
func mustBuildReplacement(r core.RingRange, replicas map[string]string, unitID, runID core.UUID) core.RepairSegment {
	segment, err := core.NewSegmentBuilder().WithTokenRange(r).WithReplicas(replicas).Build()
	if err != nil {
		panic(err)
	}
	replacement, err := core.NewRepairSegmentBuilder(segment, unitID).
		WithRunID(runID).
		WithState(core.SegmentStateNotStarted).
		Build()
	if err != nil {
		panic(err)
	}
	return replacement
}

// rangesUnchanged reports whether the computed replacement ranges are identical to the original
// segment's token ranges, meaning the topology split did not change anything worth applying. It
// handles single-range and coalesced segments, including wrap-around ranges where numeric
// start-token ordering is not meaningful.
//
// Java: RepairRunner.rangesUnchanged
func rangesUnchanged(originalRanges []core.RingRange, replacementSegments []core.RepairSegment) bool {
	if len(originalRanges) != len(replacementSegments) {
		return false
	}

	// Compare as sets of (start, end) pairs to avoid ordering issues with wrap-around ranges
	// whose numeric start values cannot be sorted into a meaningful ring-consistent order.
	originalKeys := map[string]bool{}
	for _, r := range originalRanges {
		originalKeys[r.Start.String()+":"+r.End.String()] = true
	}

	replacementKeys := map[string]bool{}
	for _, seg := range replacementSegments {
		replacementKeys[seg.StartToken().String()+":"+seg.EndToken().String()] = true
	}

	if len(originalKeys) != len(replacementKeys) {
		return false
	}
	for k := range originalKeys {
		if !replacementKeys[k] {
			return false
		}
	}
	return true
}

// Murmur3Partitioner token bounds for ring distance calculations. Never written to.
var (
	murmur3MinToken = big.NewInt(math.MinInt64)
	murmur3MaxToken = big.NewInt(math.MaxInt64)
)

// isTokenInRange checks if a token falls within a given range, handling wrap-around.
//
// Java: RepairRunner.isTokenInRange
func isTokenInRange(token, start, end *big.Int) bool {
	if start.Cmp(end) < 0 {
		// Normal range (no wrap-around)
		return token.Cmp(start) > 0 && token.Cmp(end) < 0
	}
	// Wrap-around range
	return token.Cmp(start) > 0 || token.Cmp(end) < 0
}

// ringDistanceFromStart calculates the ring distance from start token to target token, treating
// the ring as circular. It orders tokens by their position in ring traversal order starting
// from start. It returns a new big.Int.
//
// Java: RepairRunner.ringDistanceFromStart
func ringDistanceFromStart(token, start *big.Int) *big.Int {
	if token.Cmp(start) >= 0 {
		// Token is after start in numeric order, distance is simple subtraction
		return new(big.Int).Sub(token, start)
	}
	// Token is before start numerically, so it wraps around the ring
	// Distance = (token - MIN) + (MAX - start) + 1
	d := new(big.Int).Sub(token, murmur3MinToken)
	d.Add(d, new(big.Int).Sub(murmur3MaxToken, start))
	return d.Add(d, big.NewInt(1))
}

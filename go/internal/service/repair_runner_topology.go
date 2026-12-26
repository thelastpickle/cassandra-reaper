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
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// replicaLookupError marks an error of repairRunService.getDCsByNodeForRepairSegment, the only
// ReaperException source in Java's detectAndHandleTopologyChange.
type replicaLookupError struct{ error }

func (e replicaLookupError) Unwrap() error { return e.error }

// detectAndHandleTopologyChange detects whether a segment failure is due to topology changes
// and handles it by splitting the segment. It reports whether the topology change was detected
// and handled. Java catches every exception inside it: errors are logged and answer false.
//
// Java: RepairRunner.detectAndHandleTopologyChange
func (r *RepairRunner) detectAndHandleTopologyChange(ctx context.Context, segmentID core.UUID, segmentTokenRange core.Segment) bool {
	log := logging.For(repairRunnerLogger)
	log.Info(fmt.Sprintf("Detecting topology change for segment #%s with range %s", segmentID, segmentString(segmentTokenRange)))

	// Incremental (non sub-range) repairs are pinned to a segment's hostID, which replacement
	// segments cannot inherit meaningfully. Do not guess one: skip recovery.
	if r.repairUnit.IncrementalRepair && !r.repairUnit.SubrangeIncrementalRepair {
		log.Warn(fmt.Sprintf("Topology change recovery is not supported for incremental repair runs, "+
			"not splitting segment #%s", segmentID))
		return false
	}

	handled, err := r.detectAndHandleTopologyChangeTry(ctx, segmentID, segmentTokenRange)
	if err != nil {
		var lookupErr replicaLookupError
		if errors.As(err, &lookupErr) {
			// Java: catch (ReaperException e)
			log.Error(fmt.Sprintf("Reaper error detecting/handling topology change for segment #%s", segmentID),
				"error", lookupErr.error)
			return false
		}
		// Java: catch (RuntimeException e)
		log.Error(fmt.Sprintf("Unexpected runtime error detecting/handling topology change for segment #%s", segmentID),
			"error", err)
		return false
	}
	return handled
}

// detectAndHandleTopologyChangeTry is the try block of Java's detectAndHandleTopologyChange.
// An error takes one of its catch branches.
func (r *RepairRunner) detectAndHandleTopologyChangeTry(ctx context.Context, segmentID core.UUID,
	segmentTokenRange core.Segment) (bool, error) {
	log := logging.For(repairRunnerLogger)
	segmentDao := r.appCtx.Storage.RepairSegmentDao()

	// Get the original segment from storage
	originalSegment, ok, err := segmentDao.GetRepairSegment(ctx, r.repairRunID, segmentID)
	if err != nil {
		return false, err
	}

	if !ok {
		log.Warn(fmt.Sprintf("Original segment #%s not found in storage", segmentID))
		return false, nil
	}

	// Compute replacement segments based on CURRENT topology
	// This will split the segment using current ring token boundaries
	replacementSegments := r.computeReplacementSegments(ctx, originalSegment, segmentTokenRange)

	if len(replacementSegments) == 0 {
		log.Warn(fmt.Sprintf("No replacement segments computed for segment #%s", segmentID))
		return false, nil
	}

	// If the computed replacements exactly match the original segment's token ranges, then
	// topology hasn't changed in a way that would help. This covers segments with a single
	// token range as well as coalesced segments with several token ranges.
	if rangesUnchanged(segmentTokenRange.TokenRanges, replacementSegments) {
		log.Info(fmt.Sprintf("Segment #%s ranges unchanged after topology split, not a topology change", segmentID))
		return false, nil
	}

	log.Info(fmt.Sprintf("Computed %d replacement segments for segment #%s, validating each has coordinators",
		len(replacementSegments), segmentID))

	// Validate that EACH replacement segment has valid coordinators
	// This is critical - we must not create segments that will also fail.
	// The computed topology is carried onto the replacement as its replicas, since node locking
	// and busy-host checks rely on segment.getReplicas().
	replacementsWithReplicas := make([]core.RepairSegment, 0, len(replacementSegments))
	for _, replacement := range replacementSegments {
		replacementRange, err := core.NewSegmentBuilder().
			WithTokenRange(core.NewRingRange(replacement.StartToken(), replacement.EndToken())).
			Build()
		if err != nil {
			return false, err
		}

		replacementTopology, err := r.repairRunService.getDCsByNodeForRepairSegment(
			ctx, r.cluster, replacementRange, r.repairUnit.KeyspaceName, r.repairUnit)
		if err != nil {
			return false, replicaLookupError{err}
		}

		if len(replacementTopology) == 0 {
			log.Warn(fmt.Sprintf("Replacement segment range [%s, %s) has no valid coordinators, cannot split segment #%s",
				replacement.StartToken(), replacement.EndToken(), segmentID))
			return false, nil
		}

		replacementsWithReplicas = append(replacementsWithReplicas, mustBuildReplacement(
			core.NewRingRange(replacement.StartToken(), replacement.EndToken()), replacementTopology,
			replacement.RepairUnitID, replacement.RunID))
	}

	log.Info(fmt.Sprintf("All %d replacement segments have valid coordinators", len(replacementSegments)))

	// Create-first approach: create all replacement segments before retiring original.
	// Pass originalSegment so the idempotency lookup can exclude it by id.
	createdSegments, err := r.createMissingReplacementSegments(ctx, replacementsWithReplicas, originalSegment)
	if err != nil {
		return false, err
	}

	log.Info(fmt.Sprintf("Created %d new replacement segments", len(createdSegments)))

	// Verify that replacement segments fully cover the original range
	if !verifyCompleteCoverage(originalSegment, createdSegments) {
		log.Error(fmt.Sprintf("Replacement segments do not fully cover original segment #%s", segmentID))
		return false, nil
	}

	// Retire the original segment by marking it DONE.
	// If the conditional update is lost (returns false) re-read the segment: another instance
	// may have already retired it. If it is DONE we can safely proceed; any other state means
	// a genuine conflict and we should not continue. (On SQLite the conditional update is the
	// LWT's equivalent and "lost" means it returned false.)
	retired := r.retireOriginalSegment(ctx, originalSegment)

	if retired {
		log.Info(fmt.Sprintf("Successfully retired original segment #%s after topology change", segmentID))
		if err := r.updateRunSegmentCount(ctx); err != nil {
			return false, err
		}
		return true, nil
	}

	// LWT lost — check whether the segment is already DONE (concurrent retirement)
	reRead, ok, err := segmentDao.GetRepairSegment(ctx, r.repairRunID, segmentID)
	if err != nil {
		return false, err
	}
	if ok && reRead.State == core.SegmentStateDone {
		log.Info(fmt.Sprintf("Segment #%s was already DONE (concurrent retirement); topology change handled", segmentID))
		if err := r.updateRunSegmentCount(ctx); err != nil {
			return false, err
		}
		return true, nil
	}
	state := "not found"
	if ok {
		state = reRead.State.String()
	}
	log.Warn(fmt.Sprintf("Failed to retire original segment #%s: state is %s", segmentID, state))
	return false, nil
}

// computeReplacementSegments computes replacement segments for an original segment based on
// the current topology. Every token range of segmentTokenRange (a segment can hold several
// coalesced ranges) is split independently using the current ring token boundaries. The
// replacements are never coalesced back together: each carries exactly one token range, which
// keeps per-range coverage verification simple and correct.
//
// Java: RepairRunner.computeReplacementSegments
func (r *RepairRunner) computeReplacementSegments(ctx context.Context, originalSegment core.RepairSegment,
	segmentTokenRange core.Segment) []core.RepairSegment {
	log := logging.For(repairRunnerLogger)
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
	log := logging.For(repairRunnerLogger)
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
//
// Java: RepairRunner.MURMUR3_MIN_TOKEN, RepairRunner.MURMUR3_MAX_TOKEN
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

// createMissingReplacementSegments creates the replacement segments that do not exist yet, and
// returns one stored segment per replacement (created or already existing), for idempotency.
//
// If a segment cannot be created or fetched, it returns an error at once: a partial
// replacement set must not be returned, since the caller verifies complete coverage of the
// original range from it before retiring the original.
//
// The idempotency lookup ignores originalSegment: its base range may equal a replacement range,
// and reusing it would retire it to DONE and leave that range unrepaired.
//
// Java: RepairRunner.createMissingReplacementSegments
func (r *RepairRunner) createMissingReplacementSegments(ctx context.Context, replacementSegments []core.RepairSegment,
	originalSegment core.RepairSegment) ([]core.RepairSegment, error) {
	log := logging.For(repairRunnerLogger)
	createdSegments := make([]core.RepairSegment, 0, len(replacementSegments))

	for _, replacement := range replacementSegments {
		// Check if a segment with this token range already exists (idempotency). The original
		// segment is ignored: its base range may equal this replacement's range, and reusing it
		// would retire it to DONE and leave that range unrepaired.
		existing, ok, err := r.findSegmentByRangeExcluding(ctx, replacement, originalSegment)
		if err != nil {
			return nil, err
		}

		if ok {
			log.Debug(fmt.Sprintf("Replacement segment for range [%s, %s) already exists with ID %s",
				replacement.StartToken(), replacement.EndToken(), existing.ID))
			createdSegments = append(createdSegments, existing)
		} else {
			// Create new segment using the DAO interface method
			builder := core.NewRepairSegmentBuilder(replacement.TokenRange, replacement.RepairUnitID).
				WithRunID(replacement.RunID).
				WithState(core.SegmentStateNotStarted)

			if err := r.appCtx.Storage.RepairSegmentDao().AddRepairSegments(ctx,
				[]core.RepairSegmentBuilder{builder}, replacement.RunID); err != nil {
				return nil, err
			}

			log.Info(fmt.Sprintf("Created new replacement segment for range [%s, %s)",
				replacement.StartToken(), replacement.EndToken()))

			// Fetch the created segment to get its ID; absence here means the write did not land.
			created, ok, err := r.findSegmentByRangeExcluding(ctx, replacement, originalSegment)
			if err != nil {
				return nil, err
			}

			if !ok {
				return nil, &IllegalStateError{Message: fmt.Sprintf(
					"Replacement segment for range [%s, %s) was not found after creation",
					replacement.StartToken(), replacement.EndToken())}
			}
			createdSegments = append(createdSegments, created)
		}
	}

	return createdSegments, nil
}

// findSegmentByRangeExcluding finds a segment of the run with the same repair unit and base
// token range as replacement, ignoring originalSegment. GetRepairSegmentByTokenRange cannot be
// used for this because it returns the first match, which may be the original.
//
// The first match in GetRepairSegmentsForRun's order wins. That query has no ORDER BY (SQLite
// table order; Java's in-memory DAO iterates in insertion order). Any order is correct as long
// as at most one non-original segment matches a range, which createMissingReplacementSegments
// guarantees.
//
// Java: RepairRunner.findSegmentByRangeExcluding
func (r *RepairRunner) findSegmentByRangeExcluding(ctx context.Context, replacement,
	originalSegment core.RepairSegment) (core.RepairSegment, bool, error) {
	segments, err := r.appCtx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(ctx, replacement.RunID)
	if err != nil {
		return core.RepairSegment{}, false, err
	}
	for _, seg := range segments {
		if seg.RepairUnitID == replacement.RepairUnitID &&
			seg.StartToken().Cmp(replacement.StartToken()) == 0 &&
			seg.EndToken().Cmp(replacement.EndToken()) == 0 &&
			seg.ID != originalSegment.ID {
			return seg, true, nil
		}
	}
	return core.RepairSegment{}, false, nil
}

// verifyCompleteCoverage verifies that the replacement segments fully cover every token range
// of the original segment (a segment can be coalesced from several ranges), each range
// independently.
//
// Two sanity checks apply to each replacement first:
//   - a replacement whose id equals the original's is rejected: the original was handed back by
//     the idempotency lookup, and would be retired before that range is repaired;
//   - a coalesced replacement (more than one token range) is rejected: the recovery path only
//     produces single-range segments.
//
// Java: RepairRunner.verifyCompleteCoverage
func verifyCompleteCoverage(originalSegment core.RepairSegment, replacementSegments []core.RepairSegment) bool {
	log := logging.For(repairRunnerLogger)

	if len(replacementSegments) == 0 {
		log.Warn("No replacement segments to verify coverage")
		return false
	}

	for _, rep := range replacementSegments {
		// A zero id is Java's null id: a replacement not stored yet.
		if !rep.ID.IsZero() && rep.ID == originalSegment.ID {
			log.Error(fmt.Sprintf("Replacement list contains the original segment %s itself — refusing coverage",
				originalSegment.ID))
			return false
		}
		if len(rep.TokenRange.TokenRanges) > 1 {
			log.Error(fmt.Sprintf("Replacement segment %s is coalesced (%d ranges) — expected exactly 1",
				topologySegmentID(rep), len(rep.TokenRange.TokenRanges)))
			return false
		}
	}

	originalRanges := originalSegment.TokenRange.TokenRanges

	for _, originalRange := range originalRanges {
		// Match replacement segments by checking that their start token lies on or after the
		// original range's start in ring-traversal order. We cannot use RingRange.Encloses here
		// because it misclassifies wrapping sub-ranges (e.g. [9B, MIN)) produced when a wrapping
		// original is split at math.MinInt64: the sub-range has start > end numerically, so
		// Encloses treats it as wrapping and applies the wrong containment logic.
		// Using isTokenInRange (which handles the wrap-around boundary correctly) on the
		// sub-range's start token, plus a direct equality check for the boundary case, is
		// sufficient because every replacement was produced by splitting exactly one original
		// range — there is no risk of a replacement spanning two different original ranges.
		var matchingReplacements []core.RepairSegment
		for _, seg := range replacementSegments {
			if seg.StartToken().Cmp(originalRange.Start) == 0 ||
				isTokenInRange(seg.StartToken(), originalRange.Start, originalRange.End) {
				matchingReplacements = append(matchingReplacements, seg)
			}
		}

		if !verifyRangeCoverage(originalRange, matchingReplacements) {
			log.Warn(fmt.Sprintf("Replacement segments do not fully cover original token range [%s, %s)",
				originalRange.Start, originalRange.End))
			return false
		}
	}

	log.Info(fmt.Sprintf("Verified complete coverage with %d replacement segments across %d original token range(s)",
		len(replacementSegments), len(originalRanges)))
	return true
}

// topologySegmentID is a segment id as Java's "{}" prints it: "null" for a segment not stored
// yet.
func topologySegmentID(s core.RepairSegment) string {
	if s.ID.IsZero() {
		return "null"
	}
	return s.ID.String()
}

// verifyRangeCoverage verifies that the replacement segments fully and contiguously cover a
// single original token range, with no gaps.
//
// Java: RepairRunner.verifyRangeCoverage
func verifyRangeCoverage(originalRange core.RingRange, replacementSegments []core.RepairSegment) bool {
	log := logging.For(repairRunnerLogger)

	if len(replacementSegments) == 0 {
		log.Warn(fmt.Sprintf("No replacement segments cover original token range [%s, %s)",
			originalRange.Start, originalRange.End))
		return false
	}

	originalStart := originalRange.Start
	originalEnd := originalRange.End

	log.Debug(fmt.Sprintf("Verifying coverage for original range [%s, %s)", originalStart, originalEnd))

	// Sort replacement segments by ring distance from original start
	// This handles both normal and wrap-around ranges correctly
	sorted := slices.Clone(replacementSegments)
	slices.SortStableFunc(sorted, func(a, b core.RepairSegment) int {
		return ringDistanceFromStart(a.StartToken(), originalStart).Cmp(ringDistanceFromStart(b.StartToken(), originalStart))
	})

	// Check that first replacement starts at original start
	if sorted[0].StartToken().Cmp(originalStart) != 0 {
		log.Warn(fmt.Sprintf("First replacement segment does not start at original start token. Expected: %s, Got: %s",
			originalStart, sorted[0].StartToken()))
		return false
	}

	// Check that last replacement ends at original end
	if sorted[len(sorted)-1].EndToken().Cmp(originalEnd) != 0 {
		log.Warn(fmt.Sprintf("Last replacement segment does not end at original end token. Expected: %s, Got: %s",
			originalEnd, sorted[len(sorted)-1].EndToken()))
		return false
	}

	// Check for gaps between replacement segments
	for i := 0; i < len(sorted)-1; i++ {
		currentEnd := sorted[i].EndToken()
		nextStart := sorted[i+1].StartToken()

		if currentEnd.Cmp(nextStart) != 0 {
			log.Warn(fmt.Sprintf("Gap detected between replacement segments: %s to %s", currentEnd, nextStart))
			return false
		}
	}

	log.Info(fmt.Sprintf("Verified complete coverage for range [%s, %s) with %d replacement segments",
		originalStart, originalEnd, len(sorted)))
	return true
}

// retireOriginalSegment retires the original segment by conditionally updating its state from
// NOT_STARTED to DONE, and reports whether it did. A storage error is logged and answers false.
//
// Java: RepairRunner.retireOriginalSegment
func (r *RepairRunner) retireOriginalSegment(ctx context.Context, originalSegment core.RepairSegment) bool {
	log := logging.For(repairRunnerLogger)
	log.Info(fmt.Sprintf("Retiring original segment #%s", originalSegment.ID))

	// Use conditional update to safely retire the segment
	// Only retire if it's still in NOT_STARTED state
	retired, err := r.appCtx.Storage.RepairSegmentDao().UpdateRepairSegmentStateConditional(ctx,
		originalSegment.RunID, originalSegment.ID, core.SegmentStateDone, core.SegmentStateNotStarted)
	if err != nil {
		// Java: catch (RuntimeException e)
		log.Error(fmt.Sprintf("Runtime error retiring original segment #%s", originalSegment.ID), "error", err)
		return false
	}

	if retired {
		log.Info(fmt.Sprintf("Successfully retired original segment #%s", originalSegment.ID))
	} else {
		log.Warn(fmt.Sprintf("Failed to retire original segment #%s - state may have changed", originalSegment.ID))
	}

	return retired
}

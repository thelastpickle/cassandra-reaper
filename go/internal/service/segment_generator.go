package service

// Java member                                  | Go member                              | Notes
// SegmentGenerator(String partitioner)         | NewSegmentGenerator                    | Same suffix checks in the same order; same "Unsupported partitioner" message.
// SegmentGenerator(BigInteger, BigInteger)     | NewSegmentGeneratorForRange            | partitioner = "(min,max)".
// partitioner, rangeMin, rangeMax, rangeSize   | unexported fields                      | *big.Int, never written after construction.
// COALESCING_DISABLED (system property)        | SegmentGenerator.CoalescingDisabled    | Deviation: a field instead of -Dio.cassandrareaper.service.SegmentGenerator.disable.tokenrange.coalescing. Default false, as in Java. Wiring to config is out of scope.
// LOG                                          | SegmentGenerator.Logger                | log/slog; nil means logging.For(segmentGeneratorLogger). Messages render the same text as Java's SLF4J output.
// max, min, lowerThan, lowerThanOrEqual,       | bigMax, bigMin, lowerThan,             | Unexported package helpers.
//   greaterThan                                |   lowerThanOrEqual, greaterThan        |
// greaterThanOrEqual                           | (dropped)                              | Only Java's RingRange used it; core.RingRange uses Cmp (RGO-05).
// generateSegments                             | GenerateSegments                       | Deviation: totalSegmentCount <= 0 returns an error. Java threw ArithmeticException on 0 and silently made one segment per range on a negative count; neither is reachable from Java's API.
// Map<List<String>, List<RingRange>>           | []ReplicaRanges                        | Deviation: ordered slice. Java's output follows the map's iteration order; the caller owns that order here.
// coalesceTokenRanges                          | coalesceTokenRanges                    | Same flush rule; tokenCount is not reset at the end of a replica group, as in Java.
// allTokensHaveBeenCoalesced                   | allTokensHaveBeenCoalesced             | The Preconditions.checkState around it is checkAllTokensCoalesced: *IllegalStateError with the same message (RGO-22), which generateSegments does not catch.
// getTargetSegmentSize                         | getTargetSegmentSize                   | (rangeMax - rangeMin) / count, not rangeSize, as in Java.
// inRange, supportsSegmentCoalescing           | inRange, supportsSegmentCoalescing     |
// ReaperException                              | *core.ReaperError                      | Byte-identical messages.
// IllegalStateException                        | *IllegalStateError                     | Same message.

import (
	"fmt"
	"log/slog"
	"math/big"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// segmentGeneratorLogger is the Java logger name of the code ported from SegmentGenerator.
const segmentGeneratorLogger = "io.cassandrareaper.service.SegmentGenerator"

// ReplicaRanges is one entry of Java's replicasToRange map: the sorted replica set and the
// token ranges it owns, in iteration order.
type ReplicaRanges struct {
	Replicas []string
	Ranges   []core.RingRange
}

// SegmentGenerator splits a cluster's token ring into repair segments.
type SegmentGenerator struct {
	// CoalescingDisabled turns token-range coalescing off (Java system property
	// io.cassandrareaper.service.SegmentGenerator.disable.tokenrange.coalescing).
	CoalescingDisabled bool
	// Logger receives the generator's log messages. Nil means logging.For(segmentGeneratorLogger).
	Logger *slog.Logger

	partitioner string
	rangeMin    *big.Int
	rangeMax    *big.Int
	rangeSize   *big.Int
}

// NewSegmentGenerator returns a generator for the ring of the given partitioner class.
//
// Java: SegmentGenerator(String partitioner)
func NewSegmentGenerator(partitioner string) (*SegmentGenerator, error) {
	two := big.NewInt(2)
	one := big.NewInt(1)
	var rangeMin, rangeMax *big.Int
	if strings.HasSuffix(partitioner, "RandomPartitioner") {
		rangeMin = big.NewInt(0)
		rangeMax = new(big.Int).Sub(new(big.Int).Exp(two, big.NewInt(127), nil), one)
	} else if strings.HasSuffix(partitioner, "Murmur3Partitioner") {
		rangeMin = new(big.Int).Neg(new(big.Int).Exp(two, big.NewInt(63), nil))
		rangeMax = new(big.Int).Sub(new(big.Int).Exp(two, big.NewInt(63), nil), one)
	} else {
		return nil, core.NewReaperError("Unsupported partitioner " + partitioner)
	}
	g := newGenerator(rangeMin, rangeMax)
	g.partitioner = partitioner
	return g, nil
}

// NewSegmentGeneratorForRange returns a generator for an arbitrary ring [rangeMin, rangeMax].
//
// Java: SegmentGenerator(BigInteger rangeMin, BigInteger rangeMax)
func NewSegmentGeneratorForRange(rangeMin, rangeMax *big.Int) *SegmentGenerator {
	g := newGenerator(new(big.Int).Set(rangeMin), new(big.Int).Set(rangeMax))
	g.partitioner = "(" + rangeMin.String() + "," + rangeMax.String() + ")"
	return g
}

func newGenerator(rangeMin, rangeMax *big.Int) *SegmentGenerator {
	size := new(big.Int).Sub(rangeMax, rangeMin)
	size.Add(size, big.NewInt(1))
	return &SegmentGenerator{rangeMin: rangeMin, rangeMax: rangeMax, rangeSize: size}
}

func (g *SegmentGenerator) log() *slog.Logger {
	if g.Logger != nil {
		return g.Logger
	}
	return logging.For(segmentGeneratorLogger)
}

// Java: SegmentGenerator.max
func bigMax(a, b *big.Int) *big.Int {
	if greaterThan(a, b) {
		return a
	}
	return b
}

// Java: SegmentGenerator.min
func bigMin(a, b *big.Int) *big.Int {
	if lowerThan(a, b) {
		return a
	}
	return b
}

// Java: SegmentGenerator.lowerThan
func lowerThan(a, b *big.Int) bool { return a.Cmp(b) < 0 }

// Java: SegmentGenerator.lowerThanOrEqual
func lowerThanOrEqual(a, b *big.Int) bool { return a.Cmp(b) <= 0 }

// Java: SegmentGenerator.greaterThan
func greaterThan(a, b *big.Int) bool { return a.Cmp(b) > 0 }

// GenerateSegments computes at least totalSegmentCount repair segments from ringTokens, which
// must be in ring order. When there are at least as many token ranges as requested segments and
// the Cassandra version supports it, ranges are coalesced by replica set instead.
//
// Java: SegmentGenerator.generateSegments
func (g *SegmentGenerator) GenerateSegments(
	totalSegmentCount int,
	ringTokens []*big.Int,
	incrementalRepair bool,
	replicasToRange []ReplicaRanges,
	cassandraVersion string,
) ([]core.Segment, error) {
	if totalSegmentCount <= 0 {
		// deviation: Java threw ArithmeticException on 0 and made one segment per range on a negative count.
		return nil, core.NewReaperError(fmt.Sprintf("totalSegmentCount must be positive, got %d", totalSegmentCount))
	}

	if len(ringTokens) < totalSegmentCount || !g.supportsSegmentCoalescing(cassandraVersion) {
		// We want more segments than there are token ranges.
		// Token ranges will be subdivided to match the requirements.
		return g.subdivideTokenRanges(totalSegmentCount, ringTokens, incrementalRepair)
	}
	// We want less segments than there are token ranges.
	// Token ranges will be grouped to match the requirements.
	g.log().Info("Less segments required than there are vnode. Coalescing eligible token ranges...")
	return g.coalesceTokenRanges(g.getTargetSegmentSize(totalSegmentCount), replicasToRange)
}

// subdivideTokenRanges splits each range between consecutive ring tokens in proportion to its
// size, and checks that the segments cover the whole ring unless the repair is incremental.
func (g *SegmentGenerator) subdivideTokenRanges(totalSegmentCount int, ringTokens []*big.Int, incrementalRepair bool) ([]core.Segment, error) {
	var repairSegments []core.Segment
	tokenRangeCount := len(ringTokens)
	total := big.NewInt(int64(totalSegmentCount))
	for i := 0; i < tokenRangeCount; i++ {
		start := ringTokens[i]
		stop := ringTokens[(i+1)%tokenRangeCount]

		if !g.inRange(start) || !g.inRange(stop) {
			return nil, core.NewReaperError(
				fmt.Sprintf("Tokens (%s,%s) not in range of %s", start, stop, g.partitioner))
		}
		if start.Cmp(stop) == 0 && tokenRangeCount != 1 {
			return nil, core.NewReaperError(
				fmt.Sprintf("Tokens (%s,%s): two nodes have the same token", start, stop))
		}

		segments, err := g.subdivideTokenRange(start, stop, total)
		if err != nil {
			return nil, err
		}
		repairSegments = append(repairSegments, segments...)
	}

	// verify that the whole range is repaired
	covered := new(big.Int)
	for _, segment := range repairSegments {
		for _, rng := range segment.TokenRanges {
			covered.Add(covered, rng.Span(g.rangeSize))
		}
	}
	if covered.Cmp(g.rangeSize) != 0 && !incrementalRepair {
		return nil, core.NewReaperError("Not entire ring would get repaired")
	}
	return repairSegments, nil
}

// subdivideTokenRange splits the range from start to stop into its share of total segments,
// rounded up. start == stop is the whole ring. It does not modify its arguments.
func (g *SegmentGenerator) subdivideTokenRange(start, stop, total *big.Int) ([]core.Segment, error) {
	rs := new(big.Int).Sub(stop, start)
	if lowerThanOrEqual(rs, big.NewInt(0)) {
		// wrap around case
		rs.Add(rs, g.rangeSize)
	}

	// segmentCount = ceiling((rs / rangeSize) * totalSegmentCount)
	q, r := new(big.Int).QuoRem(new(big.Int).Mul(rs, total), g.rangeSize, new(big.Int))
	segmentCount := int(q.Int64())
	if r.Sign() != 0 {
		segmentCount++
	}

	g.log().Info(fmt.Sprintf("Dividing token range [%s,%s) into %d segments", start, stop, segmentCount))

	endpointTokens := g.endpointTokens(start, rs, segmentCount)

	// Append the segments between the endpoints.
	var segments []core.Segment
	for j := 0; j < segmentCount; j++ {
		seg, err := core.NewSegmentBuilder().
			WithTokenRanges([]core.RingRange{core.NewRingRange(endpointTokens[j], endpointTokens[j+1])}).
			Build()
		if err != nil {
			return nil, err
		}
		segments = append(segments, seg)
		g.log().Debug(fmt.Sprintf("Segment #%d: [%s,%s)", j+1, endpointTokens[j], endpointTokens[j+1]))
	}
	return segments, nil
}

// endpointTokens returns all the endpoints for the repair segments of the range of size rs from
// start, including both start and stop. Each one is a new value.
func (g *SegmentGenerator) endpointTokens(start, rs *big.Int, segmentCount int) []*big.Int {
	var endpointTokens []*big.Int
	count := big.NewInt(int64(segmentCount))
	for j := 0; j <= segmentCount; j++ {
		offset := new(big.Int).Mul(rs, big.NewInt(int64(j)))
		offset.Quo(offset, count)
		reaperToken := offset.Add(start, offset)
		if greaterThan(reaperToken, g.rangeMax) {
			reaperToken.Sub(reaperToken, g.rangeSize)
		}
		endpointTokens = append(endpointTokens, reaperToken)
	}
	return endpointTokens
}

// Java: SegmentGenerator.coalesceTokenRanges
func (g *SegmentGenerator) coalesceTokenRanges(targetSegmentSize *big.Int, replicasToRange []ReplicaRanges) ([]core.Segment, error) {
	var coalescedRepairSegments []core.Segment
	var tokenRangesForCurrentSegment []core.RingRange
	tokenCount := new(big.Int)

	flush := func() error {
		seg, err := core.NewSegmentBuilder().WithTokenRanges(tokenRangesForCurrentSegment).Build()
		if err != nil {
			return err
		}
		coalescedRepairSegments = append(coalescedRepairSegments, seg)
		tokenRangesForCurrentSegment = nil
		return nil
	}

	for _, tokenRangesByReplica := range replicasToRange {
		g.log().Info(fmt.Sprintf("Coalescing segments for nodes %s", javaList(tokenRangesByReplica.Replicas)))
		for _, tokenRange := range tokenRangesByReplica.Ranges {
			span := tokenRange.Span(g.rangeSize)
			if new(big.Int).Add(span, tokenCount).Cmp(targetSegmentSize) > 0 &&
				len(tokenRangesForCurrentSegment) > 0 {
				// enough tokens in that segment
				g.log().Info(fmt.Sprintf("Got enough tokens for one segment (%s) : %s",
					tokenCount, javaList(tokenRangesForCurrentSegment)))
				if err := flush(); err != nil {
					return nil, err
				}
				tokenCount = new(big.Int)
			}

			tokenCount = new(big.Int).Add(tokenCount, span)
			tokenRangesForCurrentSegment = append(tokenRangesForCurrentSegment, tokenRange)
		}

		// As in Java, tokenCount is not reset here.
		if len(tokenRangesForCurrentSegment) > 0 {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}

	// Check that we haven't left any token range outside of the resulting segments.
	if err := g.checkAllTokensCoalesced(coalescedRepairSegments, replicasToRange); err != nil {
		return nil, err
	}

	return coalescedRepairSegments, nil
}

// checkAllTokensCoalesced is coalesceTokenRanges' Preconditions.checkState over
// allTokensHaveBeenCoalesced.
func (g *SegmentGenerator) checkAllTokensCoalesced(coalescedRepairSegments []core.Segment, replicasToRange []ReplicaRanges) error {
	if !g.allTokensHaveBeenCoalesced(coalescedRepairSegments, replicasToRange) {
		return &IllegalStateError{Message: "Number of coalesced tokens doesn't match with the total number of tokens"}
	}
	return nil
}

// Java: SegmentGenerator.allTokensHaveBeenCoalesced
func (g *SegmentGenerator) allTokensHaveBeenCoalesced(coalescedRepairSegments []core.Segment, replicasToRange []ReplicaRanges) bool {
	coalescedRanges := 0
	for _, segment := range coalescedRepairSegments {
		coalescedRanges += len(segment.TokenRanges)
	}
	totalRanges := 0
	for _, rr := range replicasToRange {
		totalRanges += len(rr.Ranges)
	}

	g.log().Debug(fmt.Sprintf("Coalesced ranges : %d", coalescedRanges))
	g.log().Debug(fmt.Sprintf("Total number of ranges : %d", totalRanges))

	return coalescedRanges == totalRanges
}

// javaList renders a slice the way Java's List.toString does: "[a, b]".
func javaList[T any](items []T) string {
	parts := make([]string, len(items))
	for i, it := range items {
		parts[i] = fmt.Sprint(it)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// Java: SegmentGenerator.getTargetSegmentSize
func (g *SegmentGenerator) getTargetSegmentSize(segmentCount int) *big.Int {
	d := new(big.Int).Sub(g.rangeMax, g.rangeMin)
	return d.Quo(d, big.NewInt(int64(segmentCount)))
}

// Java: SegmentGenerator.inRange
func (g *SegmentGenerator) inRange(token *big.Int) bool {
	return !(lowerThan(token, g.rangeMin) || greaterThan(token, g.rangeMax))
}

// Java: SegmentGenerator.supportsSegmentCoalescing
func (g *SegmentGenerator) supportsSegmentCoalescing(cassandraVersion string) bool {
	if g.CoalescingDisabled {
		g.log().Info("Token range coalescing is disabled")
	}
	return !g.CoalescingDisabled &&
		!strings.HasPrefix(cassandraVersion, "1.") &&
		!strings.HasPrefix(cassandraVersion, "2.0") &&
		!strings.HasPrefix(cassandraVersion, "2.1")
}

package core

import (
	"errors"
	"maps"
	"math/big"
	"slices"
)

// Java field / member              | Go field / member       | Notes
// RingRange (all members)          | RingRange               | Struct below; behaviour and its parity table are in ring_range.go. Java class lives in service; it is here because Segment needs it and core cannot import service.
// Segment.baseRange                | Segment.BaseRange       | RingRange. SegmentBuilder.Build defaults it to TokenRanges[0] unless WithBaseRange was called.
// Segment.tokenRanges (List)       | Segment.TokenRanges     | []RingRange, cloned by cloneSegment whenever a builder stores or hands out a Segment.
// Segment.replicas (Map)           | Segment.Replicas        | map[string]string, cloned by cloneSegment; nil when empty. Java used a ConcurrentHashMap copy.
// Segment.START_COMPARATOR         | CompareSegmentStart     | Compares BaseRange.Start.
// Segment.countTokens              | Segment.CountTokens     | Sums Span over TokenRanges into a fresh big.Int.
// Segment.Builder                  | SegmentBuilder          | Value-type builder; Build returns an error where Java threw IndexOutOfBoundsException on get(0) of an empty list.
// @JsonDeserialize on Segment      | (not ported)            | Segment JSON is not stored; only the token-range list is (see ring_range_json.go).
//
// Aliasing: *big.Int tokens are treated as immutable by convention and are not deep-copied.

// RingRange is a token range (Start, End]. Its methods are in ring_range.go.
type RingRange struct {
	Start, End *big.Int
}

// Segment is a group of token ranges repaired together. Construct with SegmentBuilder.
type Segment struct {
	BaseRange   RingRange
	TokenRanges []RingRange
	Replicas    map[string]string
}

// cloneSegment copies the slice and map so no two Segments share backing storage.
func cloneSegment(s Segment) Segment {
	s.TokenRanges = slices.Clone(s.TokenRanges)
	s.Replicas = maps.Clone(s.Replicas)
	return s
}

// SegmentBuilder builds a Segment. It is a value type: each With* returns a copy.
type SegmentBuilder struct {
	tokenRanges  []RingRange
	baseRange    RingRange
	baseRangeSet bool
	replicas     map[string]string
}

// NewSegmentBuilder returns an empty builder.
func NewSegmentBuilder() SegmentBuilder { return SegmentBuilder{} }

// WithTokenRanges sets the token ranges (copied).
func (b SegmentBuilder) WithTokenRanges(r []RingRange) SegmentBuilder {
	b.tokenRanges = slices.Clone(r)
	return b
}

// WithTokenRange sets a single token range.
func (b SegmentBuilder) WithTokenRange(r RingRange) SegmentBuilder {
	b.tokenRanges = []RingRange{r}
	return b
}

// WithBaseRange sets the base range explicitly.
func (b SegmentBuilder) WithBaseRange(r RingRange) SegmentBuilder {
	b.baseRange = r
	b.baseRangeSet = true
	return b
}

// WithReplicas sets the replicas (copied).
func (b SegmentBuilder) WithReplicas(m map[string]string) SegmentBuilder {
	b.replicas = maps.Clone(m)
	return b
}

// Build returns the Segment, or an error when there are no token ranges.
func (b SegmentBuilder) Build() (Segment, error) {
	if len(b.tokenRanges) == 0 {
		return Segment{}, errors.New("tokenRanges must not be empty")
	}
	base := b.tokenRanges[0]
	if b.baseRangeSet {
		base = b.baseRange
	}
	return cloneSegment(Segment{
		BaseRange:   base,
		TokenRanges: b.tokenRanges,
		Replicas:    nilIfEmptyMap(b.replicas),
	}), nil
}

// CountTokens returns the total span of all token ranges as a fresh value.
func (s Segment) CountTokens(rangeSize *big.Int) *big.Int {
	total := new(big.Int)
	for _, r := range s.TokenRanges {
		total.Add(total, r.Span(rangeSize))
	}
	return total
}

// CompareSegmentStart orders segments by BaseRange.Start (Java START_COMPARATOR).
func CompareSegmentStart(a, b Segment) int {
	return CompareRingRangeStart(a.BaseRange, b.BaseRange)
}

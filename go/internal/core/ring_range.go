package core

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
)

// Java field / member                      | Go field / member        | Notes
// RingRange.start, getStart()              | RingRange.Start          | Field, defined in segment.go. No getter.
// RingRange.end, getEnd()                  | RingRange.End            | Field, defined in segment.go. No getter.
// RingRange(BigInteger, BigInteger)        | NewRingRange             |
// RingRange(String...)                     | ParseRingRange           | Base-10 parse; returns an error on a bad token instead of throwing NumberFormatException.
// RingRange.Builder, withStart(String)     | NewRingRange, ParseRingRange | Replaced by the two constructors. JSON decoding lives in ring_range_json.go.
// span(BigInteger)                         | RingRange.Span           | Always returns a fresh *big.Int; never writes into Start or End.
// encloses(RingRange)                      | RingRange.Encloses       | Branch-for-branch transcription.
// isWrapping()                             | RingRange.IsWrapping     | start >= end.
// toString()                               | RingRange.String         | "(start,end]".
// START_COMPARATOR                         | CompareRingRangeStart    | Usable with slices.SortFunc.
// merge(List)                              | MergeRingRanges          | Sorts a copy; Java sorts the caller's list in place and no Java main-code caller depends on that. An empty input returns an error (Java throws IndexOutOfBoundsException).
// (no equals in Java)                      | (none)                   | == on two RingRange values compares the *big.Int pointers, like Java reference equality. Compare values with Cmp.
// SegmentGenerator.greaterThanOrEqual / lowerThanOrEqual | (none)     | Plain Cmp calls.

// NewRingRange returns the range (start, end].
func NewRingRange(start, end *big.Int) RingRange {
	return RingRange{Start: start, End: end}
}

// ParseRingRange parses base-10 start and end tokens.
func ParseRingRange(start, end string) (RingRange, error) {
	s, ok := new(big.Int).SetString(start, 10)
	if !ok {
		return RingRange{}, fmt.Errorf("invalid token %q", start)
	}
	e, ok := new(big.Int).SetString(end, 10)
	if !ok {
		return RingRange{}, fmt.Errorf("invalid token %q", end)
	}
	return RingRange{Start: s, End: e}, nil
}

// Span returns the size of the range: end - start, plus ringSize when the range wraps.
func (r RingRange) Span(ringSize *big.Int) *big.Int {
	span := new(big.Int).Sub(r.End, r.Start)
	if r.Start.Cmp(r.End) >= 0 {
		span.Add(span, ringSize)
	}
	return span
}

// Encloses reports whether other is enclosed in r.
func (r RingRange) Encloses(other RingRange) bool {
	startOK := other.Start.Cmp(r.Start) >= 0
	endOK := other.End.Cmp(r.End) <= 0
	if !r.IsWrapping() {
		return !other.IsWrapping() && startOK && endOK
	}
	return (!other.IsWrapping() && (startOK || endOK)) || (startOK && endOK)
}

// IsWrapping reports whether 0 is inside the range. When start == end the range wraps.
func (r RingRange) IsWrapping() bool {
	return r.Start.Cmp(r.End) >= 0
}

// String formats the range as "(start,end]".
func (r RingRange) String() string {
	return "(" + r.Start.String() + "," + r.End.String() + "]"
}

// CompareRingRangeStart orders ranges by start token.
func CompareRingRangeStart(a, b RingRange) int {
	return a.Start.Cmp(b.Start)
}

// MergeRingRanges merges adjacent ranges into one, wrapping around the first gap.
func MergeRingRanges(ranges []RingRange) (RingRange, error) {
	if len(ranges) == 0 {
		return RingRange{}, errors.New("cannot merge an empty list of ranges")
	}
	sorted := slices.Clone(ranges)
	slices.SortStableFunc(sorted, CompareRingRangeStart)

	gap := 0
	for ; gap < len(sorted)-1; gap++ {
		if sorted[gap].End.Cmp(sorted[gap+1].Start) != 0 {
			break
		}
	}
	if gap == len(sorted)-1 {
		return RingRange{Start: sorted[0].Start, End: sorted[gap].End}, nil
	}
	return RingRange{Start: sorted[gap+1].Start, End: sorted[gap].End}, nil
}

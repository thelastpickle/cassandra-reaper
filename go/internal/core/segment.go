package core

import (
	"maps"
	"math/big"
	"slices"
)

// Java field / member              | Go field / member       | Notes
// RingRange (all members)          | RingRange               | Struct below; behaviour and its parity table are in ring_range.go. Java class lives in service; it is here because Segment needs it and core cannot import service.
// Segment.baseRange                | Segment.BaseRange       | RingRange. Java defaults it to tokenRanges[0] in the builder: RGO-05.
// Segment.tokenRanges (List)       | Segment.TokenRanges     | []RingRange, cloned by cloneSegment whenever a builder stores or hands out a Segment.
// Segment.replicas (Map)           | Segment.Replicas        | map[string]string, cloned by cloneSegment. Java used a ConcurrentHashMap copy.
// Segment.START_COMPARATOR         | (none yet)              | RGO-05.
// Segment.countTokens, Builder     | (none yet)              | RGO-05.
//
// Aliasing: *big.Int tokens are treated as immutable by convention and are not deep-copied.

// RingRange is a token range (Start, End]. Its methods are in ring_range.go.
type RingRange struct {
	Start, End *big.Int
}

// Segment is a group of token ranges repaired together. The type only: RGO-05
// adds its builder and countTokens.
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

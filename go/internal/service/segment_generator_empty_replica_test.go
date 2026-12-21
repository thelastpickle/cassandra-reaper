package service

import (
	"math/big"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// A replica set that owns no range contributes no segment, whatever its place in the list.
func TestSegmentGenerator_coalesceTokenRangesSkipsReplicaWithoutRangesGoExtra(t *testing.T) {
	g := forRange(t, 1, 1000)
	rng := func(a, b int64) core.RingRange { return core.NewRingRange(big.NewInt(a), big.NewInt(b)) }
	first := ReplicaRanges{Replicas: []string{"a"}, Ranges: []core.RingRange{rng(0, 10)}}
	empty := ReplicaRanges{Replicas: []string{"b"}}
	last := ReplicaRanges{Replicas: []string{"c"}, Ranges: []core.RingRange{rng(10, 20)}}

	segs, err := g.coalesceTokenRanges(big.NewInt(100), []ReplicaRanges{first, empty, last})
	if err != nil {
		t.Fatalf("coalesceTokenRanges: %v", err)
	}
	assertSegments(t, segs, "(0,10]", "(10,20]")
}

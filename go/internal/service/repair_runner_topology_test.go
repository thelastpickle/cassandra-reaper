package service

import (
	"context"
	"errors"
	"math"
	"math/big"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// topologyRange is the ring range (start, end].
func topologyRange(start, end int64) core.RingRange {
	return core.NewRingRange(big.NewInt(start), big.NewInt(end))
}

// topologySegment is a stored-looking RepairSegment of run runID and unit unitID over ranges
// (the first is the base range), with id id (zero for "not stored yet").
func topologySegment(t *testing.T, id, runID, unitID core.UUID, ranges ...core.RingRange) core.RepairSegment {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRanges(ranges).Build()
	if err != nil {
		t.Fatal(err)
	}
	seg, err := core.NewRepairSegmentBuilder(s, unitID).WithRunID(runID).WithID(id).Build()
	if err != nil {
		t.Fatal(err)
	}
	return seg
}

// topologyKeys returns "start:end" of each segment's base range, in order (Java's
// seg.getStartToken() + ":" + seg.getEndToken()).
func topologyKeys(segs []core.RepairSegment) []string {
	keys := make([]string, len(segs))
	for i, s := range segs {
		keys[i] = s.StartToken().String() + ":" + s.EndToken().String()
	}
	return keys
}

// topologyTokens returns the tokens as *big.Int values.
func topologyTokens(tokens ...int64) []*big.Int {
	out := make([]*big.Int, len(tokens))
	for i, v := range tokens {
		out[i] = big.NewInt(v)
	}
	return out
}

func TestRepairRunnerTopology_isTokenInRangeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	cases := []struct {
		name              string
		token, start, end int64
		want              bool
	}{
		{"inside normal", 50, 0, 100, true},
		{"start excluded", 0, 0, 100, false},
		{"end excluded", 100, 0, 100, false},
		{"before normal", -1, 0, 100, false},
		{"after normal", 101, 0, 100, false},
		{"wrap after start", 250, 200, 0, true},
		{"wrap before end", -5, 200, 0, true},
		{"wrap start excluded", 200, 200, 0, false},
		{"wrap end excluded", 0, 200, 0, false},
		{"wrap outside", 100, 200, 0, false},
		{"start equals end, token after", 10, 5, 5, true},
		{"start equals end, token before", 1, 5, 5, true},
		{"start equals end, token equal", 5, 5, 5, false},
		{"wrap at min", math.MinInt64, 9e18, -9e18, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isTokenInRange(big.NewInt(c.token), big.NewInt(c.start), big.NewInt(c.end)); got != c.want {
				t.Errorf("isTokenInRange(%d, %d, %d) = %v, want %v", c.token, c.start, c.end, got, c.want)
			}
		})
	}
}

func TestRepairRunnerTopology_ringDistanceFromStartGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	cases := []struct {
		name         string
		token, start int64
		want         *big.Int
	}{
		{"equal", 7, 7, big.NewInt(0)},
		{"after", 107, 7, big.NewInt(100)},
		{"before wraps", -1, 0, new(big.Int).Add(new(big.Int).Sub(big.NewInt(-1), big.NewInt(math.MinInt64)),
			new(big.Int).Add(big.NewInt(math.MaxInt64), big.NewInt(1)))},
		{"min token from 9e18", math.MinInt64, 9e18, big.NewInt(math.MaxInt64 - 9e18 + 1)},
		{"max token from 9e18", math.MaxInt64, 9e18, big.NewInt(math.MaxInt64 - 9e18)},
		{"from min", math.MaxInt64, math.MinInt64, new(big.Int).Sub(big.NewInt(math.MaxInt64), big.NewInt(math.MinInt64))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ringDistanceFromStart(big.NewInt(c.token), big.NewInt(c.start)); got.Cmp(c.want) != 0 {
				t.Errorf("ringDistanceFromStart(%d, %d) = %s, want %s", c.token, c.start, got, c.want)
			}
		})
	}
	// The package bounds are never written to.
	if murmur3MinToken.Cmp(big.NewInt(math.MinInt64)) != 0 || murmur3MaxToken.Cmp(big.NewInt(math.MaxInt64)) != 0 {
		t.Errorf("murmur3 bounds changed: %s, %s", murmur3MinToken, murmur3MaxToken)
	}
}

func TestRepairRunnerTopology_splitTokenRangeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	runID, unitID, origID := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
	original := topologySegment(t, origID, runID, unitID, topologyRange(0, 100))
	r := &RepairRunner{}
	cases := []struct {
		name   string
		rng    core.RingRange
		tokens []*big.Int
		want   []string
	}{
		{"no internal token", topologyRange(0, 100), topologyTokens(0, 100, 200), []string{"0:100"}},
		{"two internal tokens, ordered", topologyRange(0, 100), topologyTokens(-10, 25, 50, 100, 200),
			[]string{"0:25", "25:50", "50:100"}},
		{"wrap-around normal ring", topologyRange(200, 50), topologyTokens(0, 50, 100, 200, 300),
			[]string{"200:300", "300:0", "0:50"}},
		{"zero-length skipped (start == end)", topologyRange(5, 5), topologyTokens(5),
			[]string{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := r.splitTokenRange(c.rng, c.tokens, original)
			if keys := topologyKeys(got); !slices.Equal(keys, c.want) {
				t.Fatalf("splitTokenRange = %v, want %v", keys, c.want)
			}
			for _, s := range got {
				if s.RunID != runID || s.RepairUnitID != unitID || s.State != core.SegmentStateNotStarted ||
					!s.ID.IsZero() || len(s.TokenRange.TokenRanges) != 1 {
					t.Errorf("replacement %+v: want run, unit, NOT_STARTED, no id, one range", s)
				}
			}
		})
	}
}

// Review Focus 1: a wrap-around range split at the ring's minimum keeps ring order and its
// coverage verifies.
func TestRepairRunnerTopology_splitWrapAroundGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	runID, unitID, origID := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
	rng := topologyRange(9e18, -9e18)
	original := topologySegment(t, origID, runID, unitID, rng)
	tokens := topologyTokens(math.MinInt64, -9e18, 0, 9e18, 9.1e18)
	got := (&RepairRunner{}).splitTokenRange(rng, tokens, original)
	want := []string{"9000000000000000000:9100000000000000000", "9100000000000000000:-9223372036854775808",
		"-9223372036854775808:-9000000000000000000"}
	if keys := topologyKeys(got); !slices.Equal(keys, want) {
		t.Fatalf("splitTokenRange = %v, want %v", keys, want)
	}
}

func TestRepairRunnerTopology_rangesUnchangedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	runID, unitID := core.NewTimeUUID(), core.NewTimeUUID()
	reps := func(ranges ...core.RingRange) []core.RepairSegment {
		out := make([]core.RepairSegment, len(ranges))
		for i, r := range ranges {
			out[i] = topologySegment(t, core.UUID{}, runID, unitID, r)
		}
		return out
	}
	cases := []struct {
		name         string
		original     []core.RingRange
		replacements []core.RepairSegment
		want         bool
	}{
		{"single unchanged", []core.RingRange{topologyRange(0, 100)}, reps(topologyRange(0, 100)), true},
		{"single split", []core.RingRange{topologyRange(0, 100)}, reps(topologyRange(0, 50), topologyRange(50, 100)), false},
		{"coalesced unchanged, other order", []core.RingRange{topologyRange(100, 200), topologyRange(200, 0)},
			reps(topologyRange(200, 0), topologyRange(100, 200)), true},
		{"same size, different ranges", []core.RingRange{topologyRange(0, 100), topologyRange(100, 200)},
			reps(topologyRange(0, 100), topologyRange(100, 150)), false},
		{"duplicate original vs distinct", []core.RingRange{topologyRange(0, 100), topologyRange(0, 100)},
			reps(topologyRange(0, 100), topologyRange(100, 200)), false},
		{"empty both", nil, nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := rangesUnchanged(c.original, c.replacements); got != c.want {
				t.Errorf("rangesUnchanged = %v, want %v", got, c.want)
			}
		})
	}
}

func TestRepairRunnerTopology_computeReplacementSegmentsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	runID, unitID, origID := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
	coalesced := topologySegment(t, origID, runID, unitID, topologyRange(100, 200), topologyRange(0, 100))
	bg := context.Background()

	t.Run("each range split, unsorted ring not sorted in place", func(t *testing.T) {
		ring := topologyTokens(200, 50, 0, 100)
		facade := &enginetest.FakeClusterFacade{GetTokensFn: func(context.Context, core.Cluster) ([]*big.Int, error) {
			return ring, nil
		}}
		r := &RepairRunner{clusterFacade: facade}
		got := r.computeReplacementSegments(bg, coalesced, coalesced.TokenRange)
		if keys, want := topologyKeys(got), []string{"100:200", "0:50", "50:100"}; !slices.Equal(keys, want) {
			t.Errorf("replacements = %v, want %v", keys, want)
		}
		if ring[0].Int64() != 200 {
			t.Errorf("ring tokens sorted in place: %v", ring)
		}
	})
	t.Run("no tokens", func(t *testing.T) {
		logs := repairRunnerLogs(t)
		facade := &enginetest.FakeClusterFacade{GetTokensFn: func(context.Context, core.Cluster) ([]*big.Int, error) {
			return nil, nil
		}}
		r := &RepairRunner{clusterFacade: facade}
		if got := r.computeReplacementSegments(bg, coalesced, coalesced.TokenRange); len(got) != 0 {
			t.Errorf("replacements = %v, want none", topologyKeys(got))
		}
		if logs.Count("No ring tokens available from cluster") != 1 {
			t.Errorf("logs = %s", logs)
		}
	})
	t.Run("GetTokens error", func(t *testing.T) {
		logs := repairRunnerLogs(t)
		facade := &enginetest.FakeClusterFacade{GetTokensFn: func(context.Context, core.Cluster) ([]*big.Int, error) {
			return nil, errors.New("boom")
		}}
		r := &RepairRunner{clusterFacade: facade}
		if got := r.computeReplacementSegments(bg, coalesced, coalesced.TokenRange); len(got) != 0 {
			t.Errorf("replacements = %v, want none", topologyKeys(got))
		}
		if logs.Count("Reaper error computing replacement segments") != 1 {
			t.Errorf("logs = %s", logs)
		}
	})
}

package service

import (
	"context"
	"errors"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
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
	if !verifyCompleteCoverage(original, got) {
		t.Error("verifyCompleteCoverage = false, want true")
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

func TestRepairRunnerTopology_verifyCoverageGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	runID, unitID, origID := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
	single := topologySegment(t, origID, runID, unitID, topologyRange(0, 100))
	multi := topologySegment(t, origID, runID, unitID, topologyRange(100, 200), topologyRange(0, 100))
	rep := func(id core.UUID, ranges ...core.RingRange) core.RepairSegment {
		return topologySegment(t, id, runID, unitID, ranges...)
	}
	reps := func(ranges ...core.RingRange) []core.RepairSegment {
		out := make([]core.RepairSegment, len(ranges))
		for i, r := range ranges {
			out[i] = rep(core.NewTimeUUID(), r)
		}
		return out
	}
	cases := []struct {
		name         string
		original     core.RepairSegment
		replacements []core.RepairSegment
		want         bool
	}{
		{"empty", single, nil, false},
		{"complete, unordered", single, reps(topologyRange(50, 100), topologyRange(0, 50)), true},
		{"first mismatch", single, reps(topologyRange(10, 50), topologyRange(50, 100)), false},
		{"last mismatch", single, reps(topologyRange(0, 50), topologyRange(50, 90)), false},
		{"gap", single, reps(topologyRange(0, 40), topologyRange(50, 100)), false},
		{"multi-range complete", multi, reps(topologyRange(100, 200), topologyRange(0, 50), topologyRange(50, 100)), true},
		{"multi-range, second range uncovered", multi, reps(topologyRange(100, 200)), false},
		{"original id present", single, []core.RepairSegment{rep(origID, topologyRange(0, 100))}, false},
		{"unstored replacements (zero ids)", single,
			[]core.RepairSegment{rep(core.UUID{}, topologyRange(0, 50)), rep(core.UUID{}, topologyRange(50, 100))}, true},
		{"multi-range replacement", single,
			[]core.RepairSegment{rep(core.NewTimeUUID(), topologyRange(0, 50), topologyRange(50, 100))}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := verifyCompleteCoverage(c.original, c.replacements); got != c.want {
				t.Errorf("verifyCompleteCoverage = %v, want %v", got, c.want)
			}
		})
	}
	if verifyRangeCoverage(topologyRange(0, 100), nil) {
		t.Error("verifyRangeCoverage(empty) = true")
	}
}

// topologyReplicaService is the RepairRunService of topology tests: fn answers
// getDCsByNodeForRepairSegment and every requested segment is recorded.
type topologyReplicaService struct {
	fn        func(seg core.Segment) (map[string]string, error)
	mu        sync.Mutex
	requested []core.Segment
}

func (s *topologyReplicaService) getDCsByNodeForRepairSegment(_ context.Context, _ core.Cluster, seg core.Segment,
	_ string, _ core.RepairUnit) (map[string]string, error) {
	s.mu.Lock()
	s.requested = append(s.requested, seg)
	s.mu.Unlock()
	return s.fn(seg)
}

// topologyAllReplicas answers every segment with three dc1 replicas.
func topologyAllReplicas(core.Segment) (map[string]string, error) {
	return map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc1", "127.0.0.3": "dc1"}, nil
}

// topologyFixture is a RUNNING run (segment count 1) of one NOT_STARTED segment over ranges, a
// ring of tokens, and a runner registered in the RepairManager whose RepairRunService answers
// with svc. It returns the fixture, the runner and the stored segment.
func topologyFixture(t *testing.T, svc *topologyReplicaService, tokens []*big.Int, opts []enginetest.UnitOption,
	ranges ...core.RingRange) (*repairRunnerFixture, *RepairRunner, core.RepairSegment) {
	t.Helper()
	f := newRepairRunnerFixture(t, "test", 0, opts...)
	bg := context.Background()
	s, err := core.NewSegmentBuilder().WithTokenRanges(ranges).
		WithReplicas(map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc1", "127.0.0.3": "dc1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := f.ctx.Storage.RepairSegmentDao().AddRepairSegments(bg,
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(s, f.unit.ID)}, f.run.ID); err != nil {
		t.Fatal(err)
	}
	f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder { return b.WithSegmentCount(1) })
	f.setRunState(t, core.RunStateRunning)
	testFacade(t, f.ctx).GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return tokens, nil }
	r, err := newRepairRunnerWithService(bg, f.ctx, f.run.ID, f.ctx.ClusterFacade, f.ctx.Storage.RepairRunDao(), svc)
	if err != nil {
		t.Fatal(err)
	}
	f.manager.addRunner(r)
	segs := topologySegments(t, f)
	if len(segs) != 1 {
		t.Fatalf("segments = %d, want 1", len(segs))
	}
	return f, r, segs[0]
}

// topologySegments returns the run's stored segments.
func topologySegments(t *testing.T, f *repairRunnerFixture) []core.RepairSegment {
	t.Helper()
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil {
		t.Fatal(err)
	}
	return segs
}

// topologyReplacements returns "start:end" of the run's stored segments other than originalID,
// sorted, and asserts each is a single-range NOT_STARTED segment of the fixture's unit.
func topologyReplacements(t *testing.T, f *repairRunnerFixture, originalID core.UUID) []string {
	t.Helper()
	var keys []string
	for _, s := range topologySegments(t, f) {
		if s.ID == originalID {
			continue
		}
		if len(s.TokenRange.TokenRanges) != 1 || s.RepairUnitID != f.unit.ID {
			t.Errorf("replacement %s: %d ranges, unit %s", s.ID, len(s.TokenRange.TokenRanges), s.RepairUnitID)
		}
		keys = append(keys, s.StartToken().String()+":"+s.EndToken().String())
	}
	slices.Sort(keys)
	return keys
}

// topologySegmentState returns the stored state of segment id.
func topologySegmentState(t *testing.T, f *repairRunnerFixture, id core.UUID) core.SegmentState {
	t.Helper()
	s, ok, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegment(context.Background(), f.run.ID, id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSegment(%s) = %v, %v", id, ok, err)
	}
	return s.State
}

// topologyAssertAborted asserts the run is ERROR with lastEvent wantEvent.
func topologyAssertAborted(t *testing.T, f *repairRunnerFixture, wantEvent string) {
	t.Helper()
	run := f.getRun(t)
	if run.RunState != core.RunStateError || run.LastEvent != wantEvent {
		t.Errorf("run = %s %q, want ERROR %q", run.RunState, run.LastEvent, wantEvent)
	}
}

func TestRepairRunnerTopology_detectAndHandleTopologyChangeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	svc := &topologyReplicaService{fn: topologyAllReplicas}
	f, r, original := topologyFixture(t, svc, topologyTokens(0, 50, 100, 200), nil, topologyRange(0, 100))

	if !r.detectAndHandleTopologyChange(context.Background(), original.ID, original.TokenRange) {
		t.Fatalf("detectAndHandleTopologyChange = false\n%s", logs)
	}
	if got, want := topologyReplacements(t, f, original.ID), []string{"0:50", "50:100"}; !slices.Equal(got, want) {
		t.Errorf("replacements = %v, want %v", got, want)
	}
	for _, s := range topologySegments(t, f) {
		if s.ID != original.ID && (s.State != core.SegmentStateNotStarted || len(s.Replicas) != 3) {
			t.Errorf("replacement %s: %s, replicas %v; want NOT_STARTED with the computed replicas", s.ID, s.State, s.Replicas)
		}
	}
	if s := topologySegmentState(t, f, original.ID); s != core.SegmentStateDone {
		t.Errorf("original = %s, want DONE", s)
	}
	if n := f.getRun(t).SegmentCount; n != 3 {
		t.Errorf("segment count = %d, want 3", n)
	}
	// Each replacement was validated on its own range.
	if len(svc.requested) != 2 || len(svc.requested[0].TokenRanges) != 1 {
		t.Errorf("replica lookups = %v", svc.requested)
	}
	if !strings.Contains(logs.String(), "Successfully retired original segment #"+original.ID.String()+" after topology change") {
		t.Errorf("logs:\n%s", logs)
	}
}

// Review Focus 2: a range the new ring leaves unchanged (single and coalesced) stores nothing
// and the run is aborted.
func TestRepairRunnerTopology_rangesUnchangedAbortsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	for _, c := range []struct {
		name   string
		ranges []core.RingRange
		event  string
	}{
		{"single", []core.RingRange{topologyRange(0, 100)}, "No coordinators for range [(0,100]]"},
		{"coalesced", []core.RingRange{topologyRange(100, 200), topologyRange(0, 100)},
			"No coordinators for range [(100,200] (0,100]]"},
	} {
		t.Run(c.name, func(t *testing.T) {
			logs := repairRunnerLogs(t)
			f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas},
				topologyTokens(0, 100, 200), nil, c.ranges...)
			if err := r.failRepairDueToOutdatedSegment(context.Background(), original.ID, original.TokenRange); err != nil {
				t.Fatal(err)
			}
			if got := topologyReplacements(t, f, original.ID); len(got) != 0 {
				t.Errorf("replacements = %v, want none", got)
			}
			if s := topologySegmentState(t, f, original.ID); s != core.SegmentStateNotStarted {
				t.Errorf("original = %s, want NOT_STARTED", s)
			}
			topologyAssertAborted(t, f, c.event)
			if logs.Count("ranges unchanged after topology split, not a topology change") != 1 {
				t.Errorf("logs:\n%s", logs)
			}
		})
	}
}

// Review Focus 3: a replacement with no coordinators: nothing stored, original untouched, run
// aborted.
func TestRepairRunnerTopology_replacementWithoutCoordinatorsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	svc := &topologyReplicaService{fn: func(seg core.Segment) (map[string]string, error) {
		if seg.BaseRange.Start.Int64() == 50 {
			return map[string]string{}, nil
		}
		return topologyAllReplicas(seg)
	}}
	f, r, original := topologyFixture(t, svc, topologyTokens(0, 50, 100, 200), nil, topologyRange(0, 100))
	if err := r.failRepairDueToOutdatedSegment(context.Background(), original.ID, original.TokenRange); err != nil {
		t.Fatal(err)
	}
	if got := topologyReplacements(t, f, original.ID); len(got) != 0 {
		t.Errorf("replacements = %v, want none", got)
	}
	if s := topologySegmentState(t, f, original.ID); s != core.SegmentStateNotStarted {
		t.Errorf("original = %s, want NOT_STARTED", s)
	}
	topologyAssertAborted(t, f, "No coordinators for range [(0,100]]")
	if logs.Count("Replacement segment range [50, 100) has no valid coordinators, cannot split segment #"+original.ID.String()) != 1 {
		t.Errorf("logs:\n%s", logs)
	}
}

// Review Focus 4: recovery run twice for the same segment reuses the stored replacements and
// retires the original once.
func TestRepairRunnerTopology_idempotentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas},
		topologyTokens(0, 50, 100, 200), nil, topologyRange(0, 100))
	bg := context.Background()
	if !r.detectAndHandleTopologyChange(bg, original.ID, original.TokenRange) {
		t.Fatalf("first call = false\n%s", logs)
	}
	first := topologySegments(t, f)
	if !r.detectAndHandleTopologyChange(bg, original.ID, original.TokenRange) {
		t.Fatalf("second call = false\n%s", logs)
	}
	second := topologySegments(t, f)
	if len(first) != 3 || len(second) != 3 {
		t.Fatalf("segments = %d then %d, want 3", len(first), len(second))
	}
	for i := range first {
		if first[i].ID != second[i].ID || first[i].State != second[i].State {
			t.Errorf("segment %d changed: %+v -> %+v", i, first[i], second[i])
		}
	}
	if n := logs.Count("Created new replacement segment for range"); n != 2 {
		t.Errorf("replacements created %d times, want 2", n)
	}
	if n := logs.Count("Successfully retired original segment #" + original.ID.String() + " after topology change"); n != 1 {
		t.Errorf("original retired %d times, want 1", n)
	}
	if n := logs.Count("was already DONE (concurrent retirement); topology change handled"); n != 1 {
		t.Errorf("lost-LWT DONE path taken %d times, want 1", n)
	}
}

// topologyLostLWT is the segment DAO whose conditional update first moves the segment to
// RUNNING through the real DAO, then reports the update lost.
type topologyLostLWT struct{ storage.RepairSegmentDAO }

func (d topologyLostLWT) UpdateRepairSegmentStateConditional(ctx context.Context, runID, segmentID core.UUID,
	_, _ core.SegmentState) (bool, error) {
	s, _, err := d.GetRepairSegment(ctx, runID, segmentID)
	if err != nil {
		return false, err
	}
	running, err := s.With().WithState(core.SegmentStateRunning).WithStartTime(enginetest.FixedNow).Build()
	if err != nil {
		return false, err
	}
	if _, err := d.UpdateRepairSegment(ctx, running); err != nil {
		return false, err
	}
	return false, nil
}

// Review Focus 5: the original is no longer NOT_STARTED at retirement: false, replacements stay,
// run aborted.
func TestRepairRunnerTopology_retireLostGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas},
		topologyTokens(0, 50, 100, 200), nil, topologyRange(0, 100))
	storage.WithFaults(f.ctx.Storage, storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return topologyLostLWT{real}
	}})
	if err := r.failRepairDueToOutdatedSegment(context.Background(), original.ID, original.TokenRange); err != nil {
		t.Fatal(err)
	}
	if got, want := topologyReplacements(t, f, original.ID), []string{"0:50", "50:100"}; !slices.Equal(got, want) {
		t.Errorf("replacements = %v, want %v", got, want)
	}
	if s := topologySegmentState(t, f, original.ID); s != core.SegmentStateRunning {
		t.Errorf("original = %s, want RUNNING", s)
	}
	topologyAssertAborted(t, f, "No coordinators for range [(0,100]]")
	for _, want := range []string{
		"Failed to retire original segment #" + original.ID.String() + " - state may have changed",
		"Failed to retire original segment #" + original.ID.String() + ": state is RUNNING",
	} {
		if logs.Count(want) != 1 {
			t.Errorf("no %q in logs:\n%s", want, logs)
		}
	}
}

func TestRepairRunnerTopology_createMissingReplacementSegmentsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	bg := context.Background()
	replacementsOf := func(f *repairRunnerFixture, ranges ...core.RingRange) []core.RepairSegment {
		out := make([]core.RepairSegment, len(ranges))
		for i, r := range ranges {
			out[i] = mustBuildReplacement(r, map[string]string{"127.0.0.1": "dc1"}, f.unit.ID, f.run.ID)
		}
		return out
	}

	t.Run("all new", func(t *testing.T) {
		f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas}, nil, nil, topologyRange(0, 100))
		got, err := r.createMissingReplacementSegments(bg, replacementsOf(f, topologyRange(0, 50), topologyRange(50, 100)), original)
		if err != nil {
			t.Fatal(err)
		}
		if keys := topologyKeys(got); !slices.Equal(keys, []string{"0:50", "50:100"}) {
			t.Errorf("created = %v", keys)
		}
		for _, s := range got {
			if s.ID.IsZero() || s.ID == original.ID {
				t.Errorf("created segment id = %s", s.ID)
			}
		}
		if n := len(topologySegments(t, f)); n != 3 {
			t.Errorf("stored segments = %d, want 3", n)
		}
	})
	t.Run("one existing reused", func(t *testing.T) {
		f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas}, nil, nil, topologyRange(0, 100))
		existing, err := r.createMissingReplacementSegments(bg, replacementsOf(f, topologyRange(50, 100)), original)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.createMissingReplacementSegments(bg, replacementsOf(f, topologyRange(0, 50), topologyRange(50, 100)), original)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got[1].ID != existing[0].ID {
			t.Errorf("created = %v, want the existing (50,100] %s reused", got, existing[0].ID)
		}
		if n := len(topologySegments(t, f)); n != 3 {
			t.Errorf("stored segments = %d, want 3", n)
		}
	})
	t.Run("original excluded", func(t *testing.T) {
		f, r, original := topologyFixture(t, &topologyReplicaService{fn: topologyAllReplicas}, nil, nil,
			topologyRange(100, 200), topologyRange(0, 100))
		got, err := r.createMissingReplacementSegments(bg, replacementsOf(f, topologyRange(100, 200)), original)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0].ID == original.ID || got[0].ID.IsZero() {
			t.Errorf("created = %v, want a new segment, not the original %s", got, original.ID)
		}
		if n := len(topologySegments(t, f)); n != 2 {
			t.Errorf("stored segments = %d, want 2", n)
		}
	})
}

// topologyMissingAfterWrite is the segment DAO whose AddRepairSegments drops the write.
type topologyMissingAfterWrite struct{ storage.RepairSegmentDAO }

func (topologyMissingAfterWrite) AddRepairSegments(context.Context, []core.RepairSegmentBuilder, core.UUID) error {
	return nil
}

// topologyFailingGet is the segment DAO whose GetRepairSegment fails.
type topologyFailingGet struct{ storage.RepairSegmentDAO }

func (topologyFailingGet) GetRepairSegment(context.Context, core.UUID, core.UUID) (core.RepairSegment, bool, error) {
	return core.RepairSegment{}, false, errors.New("storage down")
}

// topologyFailingConditional is the segment DAO whose conditional update fails.
type topologyFailingConditional struct{ storage.RepairSegmentDAO }

func (topologyFailingConditional) UpdateRepairSegmentStateConditional(context.Context, core.UUID, core.UUID,
	core.SegmentState, core.SegmentState) (bool, error) {
	return false, errors.New("storage down")
}

// The early-return and error branches of detectAndHandleTopologyChange: each answers false and
// logs Java's text.
func TestRepairRunnerTopology_detectBranchesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	bg := context.Background()
	tokens := topologyTokens(0, 50, 100, 200)
	faults := func(wrap func(storage.RepairSegmentDAO) storage.RepairSegmentDAO) func(f *repairRunnerFixture) {
		return func(f *repairRunnerFixture) {
			storage.WithFaults(f.ctx.Storage, storage.Faults{RepairSegmentDao: wrap})
		}
	}
	cases := []struct {
		name    string
		opts    []enginetest.UnitOption
		svc     func(core.Segment) (map[string]string, error)
		tokens  []*big.Int
		setup   func(f *repairRunnerFixture)
		otherID bool
		want    string
	}{
		{name: "incremental", opts: []enginetest.UnitOption{enginetest.UnitIncremental(true)},
			want: "Topology change recovery is not supported for incremental repair runs, not splitting segment #"},
		{name: "original not found", otherID: true, want: "not found in storage"},
		{name: "no ring tokens", tokens: []*big.Int{}, want: "No replacement segments computed for segment #"},
		{name: "replica lookup error", svc: func(core.Segment) (map[string]string, error) {
			return nil, core.NewReaperError("Failed getting replicas")
		}, want: "Reaper error detecting/handling topology change for segment #"},
		{name: "storage error", setup: faults(func(d storage.RepairSegmentDAO) storage.RepairSegmentDAO {
			return topologyFailingGet{d}
		}), want: "Unexpected runtime error detecting/handling topology change for segment #"},
		{name: "missing after write", setup: faults(func(d storage.RepairSegmentDAO) storage.RepairSegmentDAO {
			return topologyMissingAfterWrite{d}
		}), want: "Replacement segment for range [0, 50) was not found after creation"},
		{name: "retire error", setup: faults(func(d storage.RepairSegmentDAO) storage.RepairSegmentDAO {
			return topologyFailingConditional{d}
		}), want: "Runtime error retiring original segment #"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logs := repairRunnerLogs(t)
			svc := c.svc
			if svc == nil {
				svc = topologyAllReplicas
			}
			ring := tokens
			if c.tokens != nil {
				ring = c.tokens
			}
			f, r, original := topologyFixture(t, &topologyReplicaService{fn: svc}, ring, c.opts, topologyRange(0, 100))
			if c.setup != nil {
				c.setup(f)
			}
			id := original.ID
			if c.otherID {
				id = core.NewTimeUUID()
			}
			if r.detectAndHandleTopologyChange(bg, id, original.TokenRange) {
				t.Fatal("detectAndHandleTopologyChange = true, want false")
			}
			if !strings.Contains(logs.String(), c.want) {
				t.Errorf("no %q in logs:\n%s", c.want, logs)
			}
		})
	}
}

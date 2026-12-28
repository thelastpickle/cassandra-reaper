package service

import (
	"bytes"
	"errors"
	"log/slog"
	"math/big"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

const (
	randomPartitioner = "foo.bar.RandomPartitioner"
	murmur3           = "org.apache.cassandra.dht.Murmur3Partitioner"
)

func bigs(t *testing.T, s ...string) []*big.Int {
	t.Helper()
	out := make([]*big.Int, len(s))
	for i, v := range s {
		b, ok := new(big.Int).SetString(v, 10)
		if !ok {
			t.Fatalf("bad token %q", v)
		}
		out[i] = b
	}
	return out
}

func quietGenerator(t *testing.T, partitioner string) *SegmentGenerator {
	t.Helper()
	g, err := NewSegmentGenerator(partitioner)
	if err != nil {
		t.Fatalf("NewSegmentGenerator(%q): %v", partitioner, err)
	}
	g.Logger = slog.New(slog.DiscardHandler)
	return g
}

func assertBaseRange(t *testing.T, segs []core.Segment, i int, want string) {
	t.Helper()
	if got := segs[i].BaseRange.String(); got != want {
		t.Errorf("segments[%d].BaseRange = %s, want %s", i, got, want)
	}
}

func segmentStrings(segs []core.Segment) []string {
	out := make([]string, len(segs))
	for i, s := range segs {
		parts := make([]string, len(s.TokenRanges))
		for j, r := range s.TokenRanges {
			parts[j] = r.String()
		}
		out[i] = strings.Join(parts, " ")
	}
	return out
}

func assertSegments(t *testing.T, segs []core.Segment, want ...string) {
	t.Helper()
	got := segmentStrings(segs)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("segments =\n  %v\nwant\n  %v", got, want)
	}
}

func assertReaperError(t *testing.T, err error, want string) {
	t.Helper()
	var re *core.ReaperError
	if !errors.As(err, &re) {
		t.Fatalf("error = %v, want *core.ReaperError %q", err, want)
	}
	if re.Error() != want {
		t.Errorf("error = %q, want %q", re.Error(), want)
	}
}

func TestSegmentGenerator_testGenerateSegments(t *testing.T) {
	g := quietGenerator(t, randomPartitioner)
	tokens := bigs(t, "0", "1",
		"56713727820156410577229101238628035242", "56713727820156410577229101238628035243",
		"113427455640312821154458202477256070484", "113427455640312821154458202477256070485")
	segs, err := g.GenerateSegments(10, tokens, false, nil, "2.2.10")
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 15 {
		t.Fatalf("len = %d, want 15", len(segs))
	}
	assertBaseRange(t, segs, 0, "(0,1]")
	assertBaseRange(t, segs, 5, "(56713727820156410577229101238628035242,56713727820156410577229101238628035243]")
	assertBaseRange(t, segs, 10, "(113427455640312821154458202477256070484,113427455640312821154458202477256070485]")

	tokens = bigs(t, "5", "6",
		"56713727820156410577229101238628035242", "56713727820156410577229101238628035243",
		"113427455640312821154458202477256070484", "113427455640312821154458202477256070485")
	segs, err = g.GenerateSegments(10, tokens, false, nil, "2.2.10")
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 15 {
		t.Fatalf("len = %d, want 15", len(segs))
	}
	assertBaseRange(t, segs, 0, "(5,6]")
	assertBaseRange(t, segs, 5, "(56713727820156410577229101238628035242,56713727820156410577229101238628035243]")
	assertBaseRange(t, segs, 10, "(113427455640312821154458202477256070484,113427455640312821154458202477256070485]")
}

func TestSegmentGenerator_testZeroSizeRange(t *testing.T) {
	g := quietGenerator(t, randomPartitioner)
	tokens := bigs(t, "0", "1",
		"56713727820156410577229101238628035242", "56713727820156410577229101238628035242",
		"113427455640312821154458202477256070484", "113427455640312821154458202477256070485")
	_, err := g.GenerateSegments(10, tokens, false, nil, "2.2.10")
	assertReaperError(t, err, "Tokens (56713727820156410577229101238628035242,56713727820156410577229101238628035242): two nodes have the same token")
}

func TestSegmentGenerator_testRotatedRing(t *testing.T) {
	g := quietGenerator(t, randomPartitioner)
	tokens := bigs(t,
		"56713727820156410577229101238628035243", "113427455640312821154458202477256070484",
		"113427455640312821154458202477256070485", "5", "6",
		"56713727820156410577229101238628035242")
	segs, err := g.GenerateSegments(10, tokens, false, nil, "2.2.10")
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 15 {
		t.Fatalf("len = %d, want 15", len(segs))
	}
	assertBaseRange(t, segs, 4, "(113427455640312821154458202477256070484,113427455640312821154458202477256070485]")
	assertBaseRange(t, segs, 9, "(5,6]")
	assertBaseRange(t, segs, 14, "(56713727820156410577229101238628035242,56713727820156410577229101238628035243]")
}

var disorderedRing = []string{"0", "113427455640312821154458202477256070485", "1",
	"56713727820156410577229101238628035242", "56713727820156410577229101238628035243",
	"113427455640312821154458202477256070484"}

func TestSegmentGenerator_testDisorderedRing(t *testing.T) {
	g := quietGenerator(t, randomPartitioner)
	_, err := g.GenerateSegments(10, bigs(t, disorderedRing...), false, nil, "2.2.10")
	assertReaperError(t, err, "Not entire ring would get repaired")
}

func TestSegmentGenerator_testMax(t *testing.T) {
	one, ten, minusTen := big.NewInt(1), big.NewInt(10), big.NewInt(-10)
	check := func(got, want *big.Int) {
		t.Helper()
		if got.Cmp(want) != 0 {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	check(bigMax(one, ten), ten)
	check(bigMax(ten, one), ten)
	check(bigMax(one, one), one)
	check(bigMax(one, minusTen), one)
}

func TestSegmentGenerator_testMin(t *testing.T) {
	one, ten, minusTen := big.NewInt(1), big.NewInt(10), big.NewInt(-10)
	check := func(got, want *big.Int) {
		t.Helper()
		if got.Cmp(want) != 0 {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	check(bigMin(one, ten), one)
	check(bigMin(ten, one), one)
	check(bigMin(one, one), one)
	check(bigMin(one, minusTen), minusTen)
}

func TestSegmentGenerator_testLowerThan(t *testing.T) {
	one, ten, minusTen := big.NewInt(1), big.NewInt(10), big.NewInt(-10)
	if !lowerThan(one, ten) || lowerThan(ten, one) || lowerThan(ten, ten) ||
		!lowerThan(minusTen, one) || lowerThan(one, minusTen) {
		t.Error("lowerThan mismatch")
	}
}

func TestSegmentGenerator_testGreaterThan(t *testing.T) {
	one, ten, minusTen := big.NewInt(1), big.NewInt(10), big.NewInt(-10)
	if !greaterThan(ten, one) || greaterThan(one, ten) || greaterThan(one, one) ||
		greaterThan(minusTen, one) || !greaterThan(one, minusTen) {
		t.Error("greaterThan mismatch")
	}
}

func TestNewSegmentGenerator_Partitioners(t *testing.T) {
	two := big.NewInt(2)
	pow := func(n int64) *big.Int { return new(big.Int).Exp(two, big.NewInt(n), nil) }
	cases := []struct {
		partitioner    string
		min, max, size *big.Int
	}{
		{murmur3, new(big.Int).Neg(pow(63)), new(big.Int).Sub(pow(63), big.NewInt(1)), pow(64)},
		{randomPartitioner, big.NewInt(0), new(big.Int).Sub(pow(127), big.NewInt(1)), pow(127)},
	}
	for _, c := range cases {
		g, err := NewSegmentGenerator(c.partitioner)
		if err != nil {
			t.Fatal(err)
		}
		if g.rangeMin.Cmp(c.min) != 0 || g.rangeMax.Cmp(c.max) != 0 || g.rangeSize.Cmp(c.size) != 0 {
			t.Errorf("%s: got (%s,%s,%s), want (%s,%s,%s)", c.partitioner,
				g.rangeMin, g.rangeMax, g.rangeSize, c.min, c.max, c.size)
		}
	}
	if g, _ := NewSegmentGenerator(murmur3); g.rangeMin.String() != "-9223372036854775808" || g.rangeMax.String() != "9223372036854775807" {
		t.Errorf("murmur3 bounds = (%s,%s)", g.rangeMin, g.rangeMax)
	}
	_, err := NewSegmentGenerator("org.apache.cassandra.dht.ByteOrderedPartitioner")
	assertReaperError(t, err, "Unsupported partitioner org.apache.cassandra.dht.ByteOrderedPartitioner")
}

func TestGenerateSegments_OutOfRangeToken(t *testing.T) {
	g := quietGenerator(t, murmur3)
	_, err := g.GenerateSegments(10, bigs(t, "0", "9223372036854775808"), false, nil, "2.1.22")
	assertReaperError(t, err, "Tokens (0,9223372036854775808) not in range of org.apache.cassandra.dht.Murmur3Partitioner")
}

func TestGenerateSegments_SingleToken(t *testing.T) {
	g := quietGenerator(t, murmur3)
	segs, err := g.GenerateSegments(4, bigs(t, "-9223372036854775808"), false, nil, "2.1.22")
	if err != nil {
		t.Fatal(err)
	}
	assertSegments(t, segs,
		"(-9223372036854775808,-4611686018427387904]",
		"(-4611686018427387904,0]",
		"(0,4611686018427387904]",
		"(4611686018427387904,-9223372036854775808]")
}

func TestGenerateSegments_Murmur3Extremes(t *testing.T) {
	g := quietGenerator(t, murmur3)
	segs, err := g.GenerateSegments(4, bigs(t, "-9223372036854775808", "9223372036854775807"), false, nil, "2.1.22")
	if err != nil {
		t.Fatal(err)
	}
	assertSegments(t, segs,
		"(-9223372036854775808,-4611686018427387905]",
		"(-4611686018427387905,-1]",
		"(-1,4611686018427387903]",
		"(4611686018427387903,9223372036854775807]",
		"(9223372036854775807,-9223372036854775808]")
}

func TestGenerateSegments_VersionGate(t *testing.T) {
	g := quietGenerator(t, murmur3)
	for v, want := range map[string]bool{
		"1.2.19": false, "2.0.17": false, "2.1.22": false,
		"2.2.10": true, "3.11.16": true, "4.0.11": true, "": true,
	} {
		if got := g.supportsSegmentCoalescing(v); got != want {
			t.Errorf("supportsSegmentCoalescing(%q) = %v, want %v", v, got, want)
		}
	}
	disabled := quietGenerator(t, murmur3)
	disabled.CoalescingDisabled = true
	if disabled.supportsSegmentCoalescing("4.0.11") {
		t.Error("CoalescingDisabled: supportsSegmentCoalescing(4.0.11) = true")
	}

	tokens := bigs(t, "-6000000000000000000", "-1000000000000000000", "2000000000000000000", "7000000000000000000")
	segs, err := g.GenerateSegments(2, tokens, false, nil, "2.1.22")
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) < 4 {
		t.Errorf("2.1.22 subdivision: len = %d, want >= 4", len(segs))
	}
}

func TestGenerateSegments_IncrementalSkipsCoverageCheck(t *testing.T) {
	g := quietGenerator(t, randomPartitioner)
	segs, err := g.GenerateSegments(10, bigs(t, disorderedRing...), true, nil, "2.2.10")
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) == 0 {
		t.Error("no segments")
	}
}

func TestGenerateSegments_DoesNotMutateInputs(t *testing.T) {
	g := quietGenerator(t, murmur3)
	in := []string{"-9223372036854775808", "-5", "9223372036854775000"}
	tokens := bigs(t, in...)
	segs, err := g.GenerateSegments(7, tokens, false, nil, "2.1.22")
	if err != nil {
		t.Fatal(err)
	}
	for i, tok := range tokens {
		if tok.String() != in[i] {
			t.Errorf("token %d changed: %s, want %s", i, tok, in[i])
		}
	}
	for _, s := range segs {
		s.TokenRanges[0].Start.SetInt64(42)
		s.TokenRanges[0].End.SetInt64(43)
	}
	for i, tok := range tokens {
		if tok.String() != in[i] {
			t.Errorf("token %d aliased by a segment: %s, want %s", i, tok, in[i])
		}
	}
}

func TestGenerateSegments_NonPositiveSegmentCount(t *testing.T) {
	g := quietGenerator(t, murmur3)
	for _, n := range []int{0, -1} {
		for _, v := range []string{"2.1.22", "4.0.11"} {
			if _, err := g.GenerateSegments(n, bigs(t, "0", "100"), false, nil, v); err == nil {
				t.Errorf("GenerateSegments(%d, %s): no error", n, v)
			}
		}
	}
}

func TestGenerateSegments_LogsSegmentCounts(t *testing.T) {
	var buf bytes.Buffer
	g := quietGenerator(t, randomPartitioner)
	g.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	tokens := bigs(t, "0", "1",
		"56713727820156410577229101238628035242", "56713727820156410577229101238628035243",
		"113427455640312821154458202477256070484", "113427455640312821154458202477256070485")
	if _, err := g.GenerateSegments(10, tokens, false, nil, "2.2.10"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Dividing token range [0,1) into 1 segments", "Segment #1: [0,1)"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log missing %q:\n%s", want, buf.String())
		}
	}
}

type rangeEndpoints struct {
	start, end string
	endpoints  []string
}

// buildReplicasToRange groups ranges like RepairRunService.buildReplicasToRangeMap (endpoints sorted,
// ranges grouped by the sorted list) but in first-seen order. Java's ConcurrentHashMap iterates in
// hash-bucket order instead, and coalescing depends on that order: this helper is a test convenience,
// not a model for RGO-22.
func buildReplicasToRange(t *testing.T, entries []rangeEndpoints) []ReplicaRanges {
	t.Helper()
	var out []ReplicaRanges
	index := map[string]int{}
	for _, e := range entries {
		r, err := core.ParseRingRange(e.start, e.end)
		if err != nil {
			t.Fatal(err)
		}
		replicas := slices.Sorted(slices.Values(e.endpoints))
		key := strings.Join(replicas, ",")
		i, ok := index[key]
		if !ok {
			i = len(out)
			index[key] = i
			out = append(out, ReplicaRanges{Replicas: replicas})
		}
		out[i].Ranges = append(out[i].Ranges, r)
	}
	return out
}

func forRange(t *testing.T, min, max int64) *SegmentGenerator {
	t.Helper()
	g := NewSegmentGeneratorForRange(big.NewInt(min), big.NewInt(max))
	g.Logger = slog.New(slog.DiscardHandler)
	return g
}

func TestSegmentGenerator_coalesceTokenRangesTests(t *testing.T) {
	g := forRange(t, 1, 1600)
	n123, n1, n12 := []string{"node1", "node2", "node3"}, []string{"node1"}, []string{"node1", "node2"}
	rtr := buildReplicasToRange(t, []rangeEndpoints{
		{"1", "200", n123}, {"200", "400", n123}, {"400", "600", n1},
		{"600", "800", n12}, {"800", "1000", n12}, {"1100", "1200", []string{"node2", "node3", "node1"}},
	})
	segs, err := g.coalesceTokenRanges(big.NewInt(1200), rtr)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 3 {
		t.Errorf("len = %d, want 3", len(segs))
	}
}

func TestSegmentGenerator_coalesceTokenRangesTooFewTokensPerSegmentTests(t *testing.T) {
	g := forRange(t, 1, 1600)
	a, b := []string{"node1", "node2", "node3"}, []string{"node2", "node3", "node1"}
	rtr := buildReplicasToRange(t, []rangeEndpoints{
		{"1", "200", a}, {"200", "400", a}, {"400", "600", a}, {"600", "800", a}, {"800", "1000", a},
		{"1100", "1200", b}, {"1200", "1300", b}, {"1300", "1400", b}, {"1400", "1500", b},
	})
	segs, err := g.coalesceTokenRanges(big.NewInt(1), rtr)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 9 {
		t.Errorf("len = %d, want 9", len(segs))
	}
}

func TestSegmentGenerator_coalesceTokenRangesBy200TokensPerSegmentTests(t *testing.T) {
	g := forRange(t, 1, 1500)
	a := []string{"node1", "node2", "node3"}
	rtr := buildReplicasToRange(t, []rangeEndpoints{
		{"1", "200", a}, {"200", "400", a}, {"400", "600", a}, {"600", "800", a}, {"800", "1000", a},
		{"1100", "1200", a}, {"1200", "1300", a}, {"1300", "1400", a}, {"1400", "1500", a},
	})
	segs, err := g.coalesceTokenRanges(big.NewInt(200), rtr)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) != 7 {
		t.Errorf("len = %d, want 7", len(segs))
	}
}

func TestCoalesceTokenRanges_PreservesInputOrder(t *testing.T) {
	g := forRange(t, 1, 1000)
	groupA := ReplicaRanges{Replicas: []string{"a"}, Ranges: []core.RingRange{
		core.NewRingRange(big.NewInt(0), big.NewInt(10)), core.NewRingRange(big.NewInt(10), big.NewInt(20))}}
	groupB := ReplicaRanges{Replicas: []string{"b"}, Ranges: []core.RingRange{
		core.NewRingRange(big.NewInt(20), big.NewInt(30))}}
	for range 20 {
		segs, err := g.coalesceTokenRanges(big.NewInt(100), []ReplicaRanges{groupA, groupB})
		if err != nil {
			t.Fatal(err)
		}
		assertSegments(t, segs, "(0,10] (10,20]", "(20,30]")
		segs, err = g.coalesceTokenRanges(big.NewInt(100), []ReplicaRanges{groupB, groupA})
		if err != nil {
			t.Fatal(err)
		}
		assertSegments(t, segs, "(20,30]", "(0,10] (10,20]")
	}
}

func TestCoalesceTokenRanges_TokenCountCarriesAcrossGroups(t *testing.T) {
	g := forRange(t, 1, 1000)
	rtr := []ReplicaRanges{
		{Replicas: []string{"a"}, Ranges: []core.RingRange{core.NewRingRange(big.NewInt(0), big.NewInt(60))}},
		{Replicas: []string{"b"}, Ranges: []core.RingRange{
			core.NewRingRange(big.NewInt(60), big.NewInt(100)), core.NewRingRange(big.NewInt(100), big.NewInt(140))}},
	}
	segs, err := g.coalesceTokenRanges(big.NewInt(100), rtr)
	if err != nil {
		t.Fatal(err)
	}
	// Java does not reset tokenCount at the end of a replica group.
	assertSegments(t, segs, "(0,60]", "(60,100]", "(100,140]")
}

func TestGenerateSegments_Coalesces(t *testing.T) {
	g := quietGenerator(t, murmur3)
	if got := g.getTargetSegmentSize(2).String(); got != "9223372036854775807" {
		t.Errorf("getTargetSegmentSize(2) = %s", got)
	}
	tok := []string{"-6000000000000000000", "-1000000000000000000", "2000000000000000000", "7000000000000000000"}
	rtr := buildReplicasToRange(t, []rangeEndpoints{
		{tok[0], tok[1], []string{"n2", "n1"}}, {tok[1], tok[2], []string{"n3", "n2"}},
		{tok[2], tok[3], []string{"n1", "n2"}}, {tok[3], tok[0], []string{"n2", "n3"}},
	})
	segs, err := g.GenerateSegments(2, bigs(t, tok...), false, rtr, "4.0.11")
	if err != nil {
		t.Fatal(err)
	}
	want, err := g.coalesceTokenRanges(g.getTargetSegmentSize(2), rtr)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	assertSegments(t, segs, segmentStrings(want)...)
}

func TestCoalesceTokenRanges_Empty(t *testing.T) {
	segs, err := forRange(t, 1, 1000).coalesceTokenRanges(big.NewInt(100), nil)
	if segs != nil || err != nil {
		t.Errorf("got (%v, %v), want (nil, nil)", segs, err)
	}
}

// Java's Preconditions.checkState in coalesceTokenRanges throws IllegalStateException, which
// RepairRunService.generateSegments does not catch; Go returns *IllegalStateError (RGO-22).
// Unreachable through coalesceTokenRanges, so the check is tested directly.
func TestSegmentGenerator_checkAllTokensCoalescedGoExtra(t *testing.T) {
	g, err := NewSegmentGenerator("org.apache.cassandra.dht.Murmur3Partitioner")
	if err != nil {
		t.Fatal(err)
	}
	r := core.NewRingRange(big.NewInt(0), big.NewInt(10))
	rtr := []ReplicaRanges{{Replicas: []string{"a"}, Ranges: []core.RingRange{r, r}}}
	one, err := core.NewSegmentBuilder().WithTokenRange(r).Build()
	if err != nil {
		t.Fatal(err)
	}
	ise := assertIllegalState(t, g.checkAllTokensCoalesced([]core.Segment{one}, rtr))
	if ise.Message != "Number of coalesced tokens doesn't match with the total number of tokens" {
		t.Fatalf("message = %q", ise.Message)
	}
	if err := g.checkAllTokensCoalesced([]core.Segment{one, one}, rtr); err != nil {
		t.Fatal(err)
	}
}

// What GenerateSegments logs, in order, and returns on every path, over the ring [0, 99]. A
// failure returns no segment, not those made so far. An empty ring gives a nil slice.
func TestGenerateSegments_logsAndResultsGoExtra(t *testing.T) {
	const (
		disabled = "INFO Token range coalescing is disabled"
		ring     = "Tokens (%s) not in range of (0,99)"
	)
	firstHalf := []string{"INFO Dividing token range [0,50) into 2 segments",
		"DEBUG Segment #1: [0,25)", "DEBUG Segment #2: [25,50)"}
	bothHalves := slices.Concat(firstHalf, []string{"INFO Dividing token range [50,0) into 2 segments",
		"DEBUG Segment #1: [50,75)", "DEBUG Segment #2: [75,0)"})
	disordered := []string{
		"INFO Dividing token range [0,60) into 1 segments", "DEBUG Segment #1: [0,60)",
		"INFO Dividing token range [60,30) into 1 segments", "DEBUG Segment #1: [60,30)",
		"INFO Dividing token range [30,0) into 1 segments", "DEBUG Segment #1: [30,0)"}

	cases := []struct {
		name               string
		count              int
		tokens             []string
		incremental        bool
		coalescingDisabled bool
		version            string
		events             []string
		segments           []string // nil: a nil slice
		err                string
	}{
		{name: "more segments than tokens", count: 3, tokens: []string{"0", "50"}, version: "4.0.11",
			events: bothHalves, segments: []string{"(0,25]", "(25,50]", "(50,75]", "(75,0]"}},
		{name: "more segments than tokens does not ask about coalescing", count: 3, tokens: []string{"0", "50"},
			coalescingDisabled: true, version: "4.0.11",
			events: bothHalves, segments: []string{"(0,25]", "(25,50]", "(50,75]", "(75,0]"}},
		{name: "coalescing disabled", count: 2, tokens: []string{"0", "50"}, coalescingDisabled: true, version: "4.0.11",
			events: []string{disabled, "INFO Dividing token range [0,50) into 1 segments", "DEBUG Segment #1: [0,50)",
				"INFO Dividing token range [50,0) into 1 segments", "DEBUG Segment #1: [50,0)"},
			segments: []string{"(0,50]", "(50,0]"}},
		{name: "coalescing", count: 2, tokens: []string{"0", "50"}, version: "4.0.11",
			events: []string{"INFO Less segments required than there are vnode. Coalescing eligible token ranges...",
				"INFO Coalescing segments for nodes [a]", "DEBUG Coalesced ranges : 1", "DEBUG Total number of ranges : 1"},
			segments: []string{"(0,50]"}},
		{name: "start out of range", count: 4, tokens: []string{"-1", "50"},
			err: strings.Replace(ring, "%s", "-1,50", 1)},
		{name: "stop out of range, after a first range", count: 4, tokens: []string{"0", "50", "100"},
			events: firstHalf, err: strings.Replace(ring, "%s", "50,100", 1)},
		{name: "same token, after a first range", count: 4, tokens: []string{"0", "50", "50"},
			events: firstHalf, err: "Tokens (50,50): two nodes have the same token"},
		{name: "same token out of range", count: 4, tokens: []string{"100", "100"},
			err: strings.Replace(ring, "%s", "100,100", 1)},
		{name: "ring not covered", count: 1, tokens: []string{"0", "60", "30"}, version: "2.1.22",
			events: disordered, err: "Not entire ring would get repaired"},
		{name: "ring not covered, incremental", count: 1, tokens: []string{"0", "60", "30"}, version: "2.1.22",
			incremental: true, events: disordered, segments: []string{"(0,60]", "(60,30]", "(30,0]"}},
		{name: "empty ring", count: 1, err: "Not entire ring would get repaired"},
		{name: "empty ring, incremental", count: 1, incremental: true},
		{name: "no segment asked for", count: 0, tokens: []string{"-1"}, coalescingDisabled: true,
			err: "totalSegmentCount must be positive, got 0"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			trace := &eventTrace{}
			g := forRange(t, 0, 99)
			g.CoalescingDisabled = c.coalescingDisabled
			g.Logger = slog.New(trace)
			replicas := []ReplicaRanges{{Replicas: []string{"a"},
				Ranges: []core.RingRange{core.NewRingRange(big.NewInt(0), big.NewInt(50))}}}

			segs, err := g.GenerateSegments(c.count, bigs(t, c.tokens...), c.incremental, replicas, c.version)

			trace.assert(t, c.events)
			if c.err != "" {
				assertReaperError(t, err, c.err)
			} else if err != nil {
				t.Fatal(err)
			}
			if (segs == nil) != (c.segments == nil) {
				t.Errorf("segments = %v, want nil: %v", segs, c.segments == nil)
			}
			assertSegments(t, segs, c.segments...)
		})
	}
}

// With no injected Logger the generator logs through the default logger, named as Java's
// SegmentGenerator logger.
func TestSegmentGenerator_defaultLoggerName(t *testing.T) {
	var buf bytes.Buffer
	loggingtest.Capture(t, slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	g, err := NewSegmentGenerator(randomPartitioner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.GenerateSegments(10, bigs(t, "0", "1"), false, nil, "2.2.10"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "logger=io.cassandrareaper.service.SegmentGenerator") {
		t.Errorf("log lacks logger=io.cassandrareaper.service.SegmentGenerator:\n%s", buf.String())
	}
}

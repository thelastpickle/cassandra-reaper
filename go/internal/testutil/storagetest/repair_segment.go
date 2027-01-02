package storagetest

import (
	"context"
	"math/big"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var segmentStates = []core.SegmentState{core.SegmentStateNotStarted, core.SegmentStateRunning, core.SegmentStateDone, core.SegmentStateStarted}

// TestRepairSegmentDAO is the suite of storage.RepairSegmentDAO.
func TestRepairSegmentDAO(t *testing.T, b Backend) {
	for name, test := range map[string]func(context.Context, *testing.T, Backend){
		"add, get":           segmentAdd,
		"update":             segmentUpdate,
		"missing":            segmentMissing,
		"with state":         segmentWithState,
		"by token range":     segmentByTokenRange,
		"next free":          segmentNextFree,
		"conditional update": segmentConditional,
		"one winner":         segmentOneWinner,
	} {
		t.Run(name, func(t *testing.T) { test(context.Background(), t, b) })
	}
}

// newSegment is a segment of the unit with a range of ten tokens from every start, on the replicas.
func newSegment(t *testing.T, unitID core.UUID, ranges []int64, replicas ...string) core.RepairSegmentBuilder {
	t.Helper()
	var l []core.RingRange
	for _, start := range ranges {
		l = append(l, core.RingRange{Start: big.NewInt(start), End: big.NewInt(start + 10)})
	}
	m := map[string]string{}
	for _, r := range replicas {
		m[r] = "dc1"
	}
	s, err := core.NewSegmentBuilder().WithTokenRanges(l).WithReplicas(m).Build()
	if err != nil {
		t.Fatal(err)
	}
	return core.NewRepairSegmentBuilder(s, unitID)
}

func buildSegment(t *testing.T, b core.RepairSegmentBuilder) core.RepairSegment {
	t.Helper()
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// addSegments adds segments to a new run and returns them as stored, in the order given.
func addSegments(ctx context.Context, t *testing.T, b Backend, unitID core.UUID, segments ...core.RepairSegmentBuilder) []core.RepairSegment {
	t.Helper()
	runID := addRun(ctx, t, b, run("suite_segments", unitID)).ID
	if err := b.Segments.AddRepairSegments(ctx, segments, runID); err != nil {
		t.Fatalf("AddRepairSegments: %v", err)
	}
	stored, err := b.Segments.GetRepairSegmentsForRun(ctx, runID)
	if err != nil || len(stored) != len(segments) {
		t.Fatalf("GetRepairSegmentsForRun = %d segments, %v; want %d", len(stored), err, len(segments))
	}
	byStart := map[string]core.RepairSegment{}
	for _, s := range stored {
		byStart[s.StartToken().String()] = s
	}
	sorted := make([]core.RepairSegment, len(segments))
	for i, s := range segments {
		start := buildSegment(t, s.WithRunID(runID)).StartToken().String()
		if sorted[i] = byStart[start]; sorted[i].ID.IsZero() {
			t.Fatalf("no segment with an id starts at %s: %+v", start, stored)
		}
	}
	return sorted
}

func segmentUnit(ctx context.Context, t *testing.T, b Backend) core.UUID {
	t.Helper()
	return addUnit(ctx, t, b, unit("suite_segments")).ID
}

// wantSegment checks what GetRepairSegment returns for want's id.
func wantSegment(ctx context.Context, t *testing.T, b Backend, name string, want core.RepairSegment) {
	t.Helper()
	if got, ok, err := b.Segments.GetRepairSegment(ctx, want.RunID, want.ID); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("%s: GetRepairSegment = %+v, %v, %v; want %+v", name, got, ok, err, want)
	}
}

func wantSegments(t *testing.T, name string, got []core.RepairSegment, err error, want ...core.RepairSegment) {
	t.Helper()
	wantSame(t, name, func(s core.RepairSegment) core.UUID { return s.ID }, got, err, want)
}

func segmentAdd(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID, host := segmentUnit(ctx, t, b), core.NewTimeUUID()
	builders := []core.RepairSegmentBuilder{
		newSegment(t, unitID, []int64{0, 10, 50}, "h1", "h2"),
		newSegment(t, unitID, []int64{100}),
		newSegment(t, unitID, []int64{200}, "h1").WithCoordinatorHost("h1").WithHostID(host).WithFailCount(3),
	}
	stored := addSegments(ctx, t, b, unitID, builders...)
	for i, builder := range builders {
		want := buildSegment(t, builder.WithRunID(stored[i].RunID).WithID(stored[i].ID))
		if b.Behaviour.DropsNewCoordinator {
			want.CoordinatorHost = ""
		}
		if !reflect.DeepEqual(stored[i], want) {
			t.Errorf("listed %+v, want %+v", stored[i], want)
		}
		wantSegment(ctx, t, b, "added", want)
	}
	if n, err := b.Segments.GetSegmentAmountForRepairRun(ctx, stored[0].RunID); err != nil || n != 3 {
		t.Errorf("GetSegmentAmountForRepairRun = %d, %v; want 3", n, err)
	}
	bad := newSegment(t, unitID, []int64{0}).WithState(core.SegmentStateRunning) // no start time
	if err := b.Segments.AddRepairSegments(ctx, []core.RepairSegmentBuilder{bad}, stored[0].RunID); err == nil {
		t.Error("added a RUNNING segment without a start time")
	}
}

func segmentUpdate(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID, host := segmentUnit(ctx, t, b), core.NewTimeUUID()
	s := addSegments(ctx, t, b, unitID, newSegment(t, unitID, []int64{0}, "h1"), newSegment(t, unitID, []int64{10}, "h1"))
	started := runCreated.Add(time.Hour)
	b.LockNodes(t, s[0].RunID, s[0].ID, "h1")
	for _, update := range []func(context.Context, core.RepairSegment) (bool, error){b.Segments.UpdateRepairSegment, b.Segments.UpdateRepairSegmentUnsafe} {
		for _, c := range []struct {
			name    string
			builder core.RepairSegmentBuilder
		}{
			{"STARTED", s[0].With().WithState(core.SegmentStateStarted).WithCoordinatorHost("h1").WithStartTime(started)},
			{"RUNNING", s[0].With().WithState(core.SegmentStateRunning).WithCoordinatorHost("h2").WithStartTime(started).WithHostID(host)},
			{"DONE", s[0].With().WithState(core.SegmentStateDone).WithCoordinatorHost("h2").WithStartTime(started).WithEndTime(started.Add(time.Minute))},
			{"NOT_STARTED again", s[0].With().WithFailCount(2)},
		} {
			want := buildSegment(t, c.builder)
			if ok, err := update(ctx, want); err != nil || !ok {
				t.Fatalf("%s: update = %v, %v", c.name, ok, err)
			}
			if !b.Behaviour.UpdatesHostID {
				want.HostID = s[0].HostID
			}
			wantSegment(ctx, t, b, c.name, want)
		}
	}
	wantSegment(ctx, t, b, "the other segment", s[1])
}

func segmentMissing(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	bare := addRun(ctx, t, b, run("suite_segments", segmentUnit(ctx, t, b))).ID
	for name, runID := range map[string]core.UUID{"no run": core.NewTimeUUID(), "a run without segments": bare} {
		got, err := b.Segments.GetRepairSegmentsForRun(ctx, runID)
		wantSegments(t, name+", list", got, err)
		got, err = b.Segments.GetNextFreeSegments(ctx, runID)
		wantSegments(t, name+", free", got, err)
		got, err = b.Segments.GetSegmentsWithState(ctx, runID, core.SegmentStateNotStarted)
		wantSegments(t, name+", with state", got, err)
		if n, err := b.Segments.GetSegmentAmountForRepairRun(ctx, runID); err != nil || n != 0 {
			t.Errorf("%s: GetSegmentAmountForRepairRun = %d, %v", name, n, err)
		}
		if n, err := b.Segments.GetSegmentAmountForRepairRunWithState(ctx, runID, core.SegmentStateNotStarted); err != nil || n != 0 {
			t.Errorf("%s: GetSegmentAmountForRepairRunWithState = %d, %v", name, n, err)
		}
		if got, ok, err := b.Segments.GetRepairSegment(ctx, runID, core.NewTimeUUID()); err != nil || ok {
			t.Errorf("%s: GetRepairSegment = %+v, %v, %v", name, got, ok, err)
		}
		if ok, err := b.Segments.UpdateRepairSegmentStateConditional(ctx, runID, core.NewTimeUUID(), core.SegmentStateDone, core.SegmentStateNotStarted); err != nil || ok {
			t.Errorf("%s: UpdateRepairSegmentStateConditional = %v, %v", name, ok, err)
		}
	}
	missing := buildSegment(t, newSegment(t, core.NewTimeUUID(), []int64{0}).WithRunID(core.NewTimeUUID()).WithID(core.NewTimeUUID()))
	if ok, err := b.Segments.UpdateRepairSegment(ctx, missing); err != nil || ok != b.Behaviour.WritesMissingSegments {
		t.Errorf("UpdateRepairSegment = %v, %v; want %v", ok, err, b.Behaviour.WritesMissingSegments)
	}
}

func segmentWithState(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := segmentUnit(ctx, t, b)
	var builders []core.RepairSegmentBuilder
	for i := range int64(10) {
		builders = append(builders, newSegment(t, unitID, []int64{i * 10}))
	}
	stored := addSegments(ctx, t, b, unitID, builders...)
	want := map[core.SegmentState][]core.RepairSegment{}
	for i, s := range stored { // 4 NOT_STARTED, 1 RUNNING, 2 DONE, 3 STARTED
		state := []core.SegmentState{0, 0, 0, 0, 1, 2, 2, 3, 3, 3}[i]
		if state != core.SegmentStateNotStarted {
			builder := s.With().WithState(state).WithStartTime(runCreated)
			if state == core.SegmentStateDone {
				builder = builder.WithEndTime(runCreated)
			}
			s = buildSegment(t, builder)
			if ok, err := b.Segments.UpdateRepairSegment(ctx, s); err != nil || !ok {
				t.Fatalf("UpdateRepairSegment = %v, %v", ok, err)
			}
		}
		want[state] = append(want[state], s)
	}
	for _, state := range segmentStates {
		got, err := b.Segments.GetSegmentsWithState(ctx, stored[0].RunID, state)
		wantSegments(t, "GetSegmentsWithState "+state.String(), got, err, want[state]...)
		if n, err := b.Segments.GetSegmentAmountForRepairRunWithState(ctx, stored[0].RunID, state); err != nil || n != len(want[state]) {
			t.Errorf("GetSegmentAmountForRepairRunWithState %s = %d, %v; want %d", state, n, err, len(want[state]))
		}
	}
}

func segmentByTokenRange(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := segmentUnit(ctx, t, b)
	s := addSegments(ctx, t, b, unitID, newSegment(t, unitID, []int64{0, 10}), newSegment(t, unitID, []int64{20}))
	for _, c := range []struct {
		name       string
		runID      core.UUID
		unitID     core.UUID
		start, end int64
		want       *core.RepairSegment
	}{
		{"first range", s[0].RunID, unitID, 0, 10, &s[0]},
		{"only range", s[0].RunID, unitID, 20, 30, &s[1]},
		{"all the ranges", s[0].RunID, unitID, 0, 20, nil},
		{"other start", s[0].RunID, unitID, 1, 10, nil},
		{"other unit", s[0].RunID, core.NewTimeUUID(), 0, 10, nil},
		{"other run", core.NewTimeUUID(), unitID, 0, 10, nil},
	} {
		got, ok, err := b.Segments.GetRepairSegmentByTokenRange(ctx, c.runID, c.unitID, big.NewInt(c.start), big.NewInt(c.end))
		if err != nil || ok != (c.want != nil) || ok && !reflect.DeepEqual(got, *c.want) {
			t.Errorf("%s: %+v, %v, %v; want %+v", c.name, got, ok, err, c.want)
		}
	}
}

func segmentNextFree(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := segmentUnit(ctx, t, b)
	s := addSegments(ctx, t, b, unitID, newSegment(t, unitID, []int64{0}, "h1", "h2"), newSegment(t, unitID, []int64{10}, "h2", "h3"),
		newSegment(t, unitID, []int64{20}, "h4"), newSegment(t, unitID, []int64{30}), newSegment(t, unitID, []int64{40}, "h5"))
	running := buildSegment(t, s[4].With().WithState(core.SegmentStateRunning).WithStartTime(runCreated))
	if ok, err := b.Segments.UpdateRepairSegmentUnsafe(ctx, running); err != nil || !ok {
		t.Fatalf("UpdateRepairSegmentUnsafe = %v, %v", ok, err)
	}
	free := func(name string, want ...core.RepairSegment) {
		t.Helper()
		got, err := b.Segments.GetNextFreeSegments(ctx, s[0].RunID)
		wantSegments(t, name, got, err, want...)
	}
	free("no lock", s[:4]...)
	b.LockNodes(t, core.NewTimeUUID(), running.ID, "h4")
	free("a lock of another run", s[:4]...)
	b.LockNodes(t, s[0].RunID, running.ID, "h2")
	free("h2 locked", s[2], s[3])
}

func segmentConditional(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := segmentUnit(ctx, t, b)
	for _, from := range segmentStates {
		for _, to := range segmentStates {
			// Neither a segment that is not DONE with an end time nor a STARTED one without a start time can be read.
			if from == core.SegmentStateDone && to != from || from == core.SegmentStateNotStarted && to == core.SegmentStateStarted {
				continue
			}
			t.Run(from.String()+" to "+to.String(), func(t *testing.T) {
				changeSegment(ctx, t, b, segmentInState(ctx, t, b, unitID, from), to)
			})
		}
	}
}

// segmentInState is a stored segment in state, with the times that the state needs.
func segmentInState(ctx context.Context, t *testing.T, b Backend, unitID core.UUID, state core.SegmentState) core.RepairSegment {
	t.Helper()
	s := addSegments(ctx, t, b, unitID, newSegment(t, unitID, []int64{0}, "h1"))[0]
	if state == core.SegmentStateNotStarted {
		return s
	}
	builder := s.With().WithState(state).WithCoordinatorHost("h1").WithStartTime(runCreated)
	if state == core.SegmentStateDone {
		builder = builder.WithEndTime(runCreated.Add(time.Hour))
	}
	s = buildSegment(t, builder)
	if ok, err := b.Segments.UpdateRepairSegmentUnsafe(ctx, s); err != nil || !ok {
		t.Fatalf("UpdateRepairSegmentUnsafe = %v, %v", ok, err)
	}
	return s
}

// changeSegment changes the state of s, which is stored, from every other state and then from its own.
func changeSegment(ctx context.Context, t *testing.T, b Backend, s core.RepairSegment, to core.SegmentState) {
	t.Helper()
	for _, other := range segmentStates {
		if other == s.State {
			continue
		}
		if ok, err := b.Segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, s.ID, to, other); err != nil || ok {
			t.Errorf("expected %s: %v, %v; want false", other, ok, err)
		}
	}
	wantSegment(ctx, t, b, "not changed", s)

	before := b.Now().Truncate(time.Millisecond)
	if ok, err := b.Segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, s.ID, to, s.State); err != nil || !ok {
		t.Errorf("changed: %v, %v; want true", ok, err)
	}
	got, _, err := b.Segments.GetRepairSegment(ctx, s.RunID, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	// setNow takes over the time that was set, if it was due and is the time of the call.
	setNow := func(due bool, want *time.Time, set time.Time) {
		if due && want.IsZero() && !set.Before(before) && !set.After(b.Now()) {
			*want = set
		}
	}
	setNow(to == core.SegmentStateRunning || to == core.SegmentStateDone, &s.StartTime, got.StartTime)
	setNow(to == core.SegmentStateDone, &s.EndTime, got.EndTime)
	s.State = to
	if !reflect.DeepEqual(got, s) || to == core.SegmentStateDone && !got.HasEndTime() {
		t.Errorf("changed to %+v, want %+v", got, s)
	}
}

// segmentOneWinner has several callers change the state of a segment at once.
func segmentOneWinner(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	unitID := segmentUnit(ctx, t, b)
	for range 5 {
		s := addSegments(ctx, t, b, unitID, newSegment(t, unitID, []int64{0}))[0]
		var (
			wg   sync.WaitGroup
			wins atomic.Int32
		)
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				ok, err := b.Segments.UpdateRepairSegmentStateConditional(ctx, s.RunID, s.ID, core.SegmentStateRunning, core.SegmentStateNotStarted)
				if err != nil {
					t.Errorf("UpdateRepairSegmentStateConditional: %v", err)
				}
				if ok {
					wins.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		if n := wins.Load(); n != 1 {
			t.Errorf("%d winners, want 1", n)
		}
	}
}

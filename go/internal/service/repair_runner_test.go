package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// repairRunnerLogBuffer collects slog output written from any goroutine.
type repairRunnerLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *repairRunnerLogBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *repairRunnerLogBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (l *repairRunnerLogBuffer) Count(substr string) int { return strings.Count(l.String(), substr) }

// repairRunnerLogs sends the default logger to a buffer at Debug level until cleanup. Tests
// using it must not run in parallel.
func repairRunnerLogs(t *testing.T) *repairRunnerLogBuffer {
	t.Helper()
	buf := &repairRunnerLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// repairRunnerFixture is a stored cluster, a unit of keyspace "reaper" (timeout 30) and a
// NOT_STARTED run of it, with a RepairManager (retry delay 1 h) on the context.
type repairRunnerFixture struct {
	ctx     *AppContext
	manager *RepairManager
	cluster core.Cluster
	unit    core.RepairUnit
	run     core.RepairRun
}

func newRepairRunnerFixture(t *testing.T, clusterName string, segments int, opts ...enginetest.UnitOption) *repairRunnerFixture {
	t.Helper()
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	cluster := enginetest.AddCluster(t, ctx.Storage, clusterName)
	opts = append([]enginetest.UnitOption{enginetest.UnitTimeout(30)}, opts...)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", opts...)
	run, _ := enginetest.AddRunWithSegments(t, ctx.Storage, unit, segments)
	return &repairRunnerFixture{ctx: ctx, manager: m, cluster: cluster, unit: unit, run: run}
}

// newRunner is RepairRunner.create(context, runId, clusterFacade, storage.getRepairRunDao()).
func (f *repairRunnerFixture) newRunner(t *testing.T) *RepairRunner {
	t.Helper()
	r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, f.ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatalf("NewRepairRunner: %v", err)
	}
	return r
}

func (f *repairRunnerFixture) getRun(t *testing.T) core.RepairRun {
	t.Helper()
	run, ok, err := f.ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), f.run.ID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun = %v, %v", ok, err)
	}
	return run
}

// setRun stores the fixture's run changed by edit.
func (f *repairRunnerFixture) setRun(t *testing.T, edit func(core.RepairRunBuilder) core.RepairRunBuilder) core.RepairRun {
	t.Helper()
	run, err := edit(f.getRun(t).With()).Build(f.run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	return run
}

func (f *repairRunnerFixture) setRunState(t *testing.T, state core.RunState) core.RepairRun {
	t.Helper()
	now := f.ctx.Clock.Now()
	return f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		b = b.WithRunState(state)
		if state != core.RunStateNotStarted {
			b = b.WithStartTime(now)
		}
		if state == core.RunStatePaused {
			b = b.WithPauseTime(now)
		}
		if state.IsTerminated() {
			b = b.WithEndTime(now)
		}
		return b
	})
}

// repairRunnerTimeUUIDs returns n time UUIDs, 2 ms apart so their millisecond timestamps
// differ (Java's Uuids.timeBased() calls in a loop; isAllowedToRun sorts by milliseconds).
func repairRunnerTimeUUIDs(n int) []core.UUID {
	ids := make([]core.UUID, n)
	for i := range ids {
		if i > 0 {
			time.Sleep(2 * time.Millisecond)
		}
		ids[i] = core.NewTimeUUID()
	}
	return ids
}

// Java: RepairRunnerTest.setUp (the currentRunners part): 3 runners for cluster1, 1 for
// cluster2, each a mock(RepairRunner.class) with getClusterName and isRunning stubbed.
func repairRunnerTestCurrentRunners() map[core.UUID]*RepairRunner {
	currentRunners := map[core.UUID]*RepairRunner{}
	add := func(cluster string) {
		r := &RepairRunner{clusterName: cluster}
		r.isRunning.Store(true)
		currentRunners[core.NewTimeUUID()] = r
	}
	for range 3 {
		add("cluster1")
	}
	add("cluster2")
	return currentRunners
}

func TestRepairRunner_testGetRunningRepairRunIds(t *testing.T) {
	checkNoGoroutineLeak(t)
	currentRunners := repairRunnerTestCurrentRunners()
	currentClusterName := "cluster1"
	actualIDs := getRunningRepairRunIds(currentRunners, currentClusterName)
	if len(actualIDs) != 3 {
		t.Errorf("Expected 3 running repair run IDs: got %d", len(actualIDs))
	}

	otherCurrentClusterName := "cluster2"
	actualIDs = getRunningRepairRunIds(currentRunners, otherCurrentClusterName)
	if len(actualIDs) != 1 {
		t.Errorf("Expected 1 running repair run IDs: got %d", len(actualIDs))
	}
}

func TestRepairRunner_testGetRunningRepairRunIdsEmpty(t *testing.T) {
	checkNoGoroutineLeak(t)
	currentRunners := repairRunnerTestCurrentRunners()
	currentClusterName := "cluster3"
	actualIDs := getRunningRepairRunIds(currentRunners, currentClusterName)
	if len(actualIDs) != 0 {
		t.Errorf("Expected no running repair run ID: got %d", len(actualIDs))
	}
}

// getRunningRepairRunIds leaves out runners that are not running.
func TestRepairRunner_getRunningRepairRunIdsNotRunningGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	currentRunners := repairRunnerTestCurrentRunners()
	currentRunners[core.NewTimeUUID()] = &RepairRunner{clusterName: "cluster2"}
	if got := getRunningRepairRunIds(currentRunners, "cluster2"); len(got) != 1 {
		t.Errorf("running ids for cluster2 = %v, want 1", got)
	}
}

func TestRepairRunner_isAllowedToRunTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.ctx.Config.MaxParallelRepairs = 3

	// The allowed run time UUID will be the first one generated
	ids := repairRunnerTimeUUIDs(4)
	allowedRun := ids[0]
	runningRepairs := append(slices.Clone(ids[1:]), allowedRun)

	repairRunner := f.newRunner(t)
	if !repairRunner.isAllowedToRun(runningRepairs, allowedRun) {
		t.Error("isAllowedToRun = false, want true")
	}
}

func TestRepairRunner_isNotAllowedToRunTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.ctx.Config.MaxParallelRepairs = 3

	ids := repairRunnerTimeUUIDs(4)
	runningRepairs := slices.Clone(ids[:3])
	unallowedRun := ids[3]
	runningRepairs = append(runningRepairs, unallowedRun)

	repairRunner := f.newRunner(t)
	if repairRunner.isAllowedToRun(runningRepairs, unallowedRun) {
		t.Error("isAllowedToRun = true, want false")
	}
}

// Review Focus 1: fewer running ids than MaxParallelRepairs. Java throws
// IndexOutOfBoundsException when the id is not found; Go returns false.
func TestRepairRunner_isAllowedToRunShortListGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.ctx.Config.MaxParallelRepairs = 3
	r := f.newRunner(t)
	ids := repairRunnerTimeUUIDs(2)
	if r.isAllowedToRun([]core.UUID{ids[0]}, ids[1]) {
		t.Error("isAllowedToRun(list of 1 without current) = true, want false")
	}
	if !r.isAllowedToRun([]core.UUID{ids[1]}, ids[1]) {
		t.Error("isAllowedToRun(list of 1 with current) = false, want true")
	}
	if r.isAllowedToRun(nil, ids[1]) {
		t.Error("isAllowedToRun(empty list) = true, want false")
	}
	in := []core.UUID{ids[1], ids[0]}
	r.isAllowedToRun(in, ids[0])
	if in[0] != ids[1] {
		t.Error("isAllowedToRun sorted the caller's slice")
	}
}

// The six gauges the constructor registers carry Java's names: cluster and keyspace cleaned,
// then the repair unit's id (Java passes the unit id where the parameter says repairRunId).
func TestRepairRunner_metricNamesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test.cluster", 1)
	f.newRunner(t)
	id := f.unit.ID.String()
	want := []string{
		"io.cassandrareaper.service.RepairRunner.repairProgress.testcluster." + id,
		"io.cassandrareaper.service.RepairRunner.repairProgress.testcluster.reaper." + id,
		"io.cassandrareaper.service.RepairRunner.segmentsDone.testcluster." + id,
		"io.cassandrareaper.service.RepairRunner.segmentsDone.testcluster.reaper." + id,
		"io.cassandrareaper.service.RepairRunner.segmentsTotal.testcluster." + id,
		"io.cassandrareaper.service.RepairRunner.segmentsTotal.testcluster.reaper." + id,
	}
	reg := testMetrics(t, f.ctx)
	if got := reg.Names(); !slices.Equal(got, want) {
		t.Fatalf("metric names:\n got %q\nwant %q", got, want)
	}
	for _, n := range want {
		perCluster := !strings.Contains(n, ".reaper.")
		if reg.Ignored(n) != perCluster {
			t.Errorf("Ignored(%s) = %v, want %v", n, reg.Ignored(n), perCluster)
		}
		if v, _ := reg.GaugeValue(n); v != 0 {
			t.Errorf("gauge %s = %v, want 0", n, v)
		}
	}

	// A second runner of the same unit replaces the gauges (registerMetric removes first).
	f.newRunner(t)
	if got := reg.Names(); !slices.Equal(got, want) {
		t.Fatalf("metric names after a second runner: %q", got)
	}
}

// The gauges read the float32 fields: Java's (int) casts truncate two of them.
func TestRepairRunner_gaugeValuesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	storeFloat32(&r.segmentsDone, 2.5)
	storeFloat32(&r.segmentsTotal, 7.5)
	storeFloat32(&r.repairProgress, 0.25)
	id := f.unit.ID.String()
	reg := testMetrics(t, f.ctx)
	for name, want := range map[string]float64{
		"repairProgress.test.reaper." + id: 0.25,
		"repairProgress.test." + id:        0.25,
		"segmentsDone.test.reaper." + id:   2.5,
		"segmentsDone.test." + id:          2,
		"segmentsTotal.test.reaper." + id:  7,
		"segmentsTotal.test." + id:         7.5,
	} {
		if got, ok := reg.GaugeValue("io.cassandrareaper.service.RepairRunner." + name); !ok || got != want {
			t.Errorf("gauge %s = %v, %v; want %v", name, got, ok, want)
		}
	}
}

func TestRepairRunner_constructorGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	if r.GetClusterName() != "test" || r.GetCluster().Name != "test" || r.GetRepairRunID() != f.run.ID || r.IsRunning() {
		t.Errorf("runner = %q, %q, %s, running %v", r.GetClusterName(), r.GetCluster().Name, r.GetRepairRunID(), r.IsRunning())
	}
	f.setRunState(t, core.RunStateRunning)
	if !f.newRunner(t).IsRunning() {
		t.Error("runner of a RUNNING run is not running")
	}

	_, err := NewRepairRunner(context.Background(), f.ctx, core.NewTimeUUID(), f.ctx.ClusterFacade, f.ctx.Storage.RepairRunDao())
	if err == nil || !strings.HasPrefix(err.Error(), "No RepairRun with ID ") {
		t.Errorf("NewRepairRunner(missing run) = %v", err)
	}
}

func TestRepairRunner_okToRepairSegmentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	cases := []struct {
		all, local bool
		dc         config.DatacenterAvailability
		want       bool
	}{
		{true, false, config.DatacenterAvailabilityAll, true},
		{false, true, config.DatacenterAvailabilityLocal, true},
		{false, true, config.DatacenterAvailabilityAll, false},
		{false, false, config.DatacenterAvailabilityLocal, false},
	}
	for _, c := range cases {
		if got := okToRepairSegment(c.all, c.local, c.dc); got != c.want {
			t.Errorf("okToRepairSegment(%v, %v, %s) = %v", c.all, c.local, c.dc, got)
		}
	}
}

// start: a NOT_STARTED run becomes RUNNING with the clock's start time, then the
// startNextSegment stub returns without a retry or a failure.
func TestRepairRunner_startGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	f.manager.addRunner(r)
	testClock(t, f.ctx).Advance(time.Minute)

	r.Run(context.Background())

	run := f.getRun(t)
	if run.RunState != core.RunStateRunning || !run.StartTime.Equal(f.ctx.Clock.Now()) {
		t.Errorf("run = %s started %v, want RUNNING started %v", run.RunState, run.StartTime, f.ctx.Clock.Now())
	}
	if n := logs.Count("Repairs for repair run #" + f.run.ID.String() + " starting"); n != 1 {
		t.Errorf("start log lines = %d, want 1", n)
	}
	if strings.Contains(logs.String(), "FAILURE") || f.manager.pendingRetries() != 0 {
		t.Errorf("start failed or armed a retry:\n%s", logs)
	}
}

// updateClusterNodeList rewrites the seed list with the live nodes only when the dynamic seed
// list is on, the lists differ and some node is live.
func TestRepairRunner_updateClusterNodeListGoExtra(t *testing.T) {
	cases := []struct {
		name    string
		dynamic bool
		live    []string
		want    []string
	}{
		{"dynamic, differ", true, []string{"127.0.0.3", "127.0.0.2"}, []string{"127.0.0.2", "127.0.0.3"}},
		{"dynamic, same", true, []string{"127.0.0.1"}, []string{"127.0.0.1"}},
		{"dynamic, none live", true, nil, []string{"127.0.0.1"}},
		{"static", false, []string{"127.0.0.2"}, []string{"127.0.0.1"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			f.ctx.Config.EnableDynamicSeedList = c.dynamic
			testFacade(t, f.ctx).GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return c.live, nil }
			if err := f.newRunner(t).updateClusterNodeList(context.Background()); err != nil {
				t.Fatal(err)
			}
			got, err := f.ctx.Storage.ClusterDao().GetCluster(context.Background(), "test")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.SeedHosts, c.want) {
				t.Errorf("seed hosts = %v, want %v", got.SeedHosts, c.want)
			}
		})
	}
}

// UpdateLastEvent stores the event of a running run, and leaves a terminated one alone.
func TestRepairRunner_updateLastEventGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	var _ segmentRunnerParent = r

	f.setRunState(t, core.RunStateRunning)
	r.UpdateLastEvent("event one")
	if got := f.getRun(t).LastEvent; got != "event one" {
		t.Errorf("last event = %q, want %q", got, "event one")
	}

	f.setRunState(t, core.RunStateAborted)
	r.UpdateLastEvent("event two")
	if got := f.getRun(t).LastEvent; got != "event one" {
		t.Errorf("last event of a terminated run = %q, want %q", got, "event one")
	}
	if !strings.Contains(logs.String(), `Will not update lastEvent of run that has already terminated. The message was: \"event two\"`) {
		t.Errorf("no Warn for the terminated run:\n%s", logs)
	}
}

// Review Focus 2: Run on a terminated or deleted run removes the runner, arms no retry and
// logs a Warn.
func TestRepairRunner_runTerminatedGoExtra(t *testing.T) {
	for _, name := range []string{"done", "missing"} {
		t.Run(name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			f := newRepairRunnerFixture(t, "test", 1)
			r := f.newRunner(t)
			f.manager.addRunner(r)
			if name == "done" {
				f.setRunState(t, core.RunStateDone)
			} else if _, _, err := f.ctx.Storage.RepairRunDao().DeleteRepairRun(context.Background(), f.run.ID); err != nil {
				t.Fatal(err)
			}

			r.Run(context.Background())

			if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; ok {
				t.Error("runner still registered")
			}
			if n := f.manager.pendingRetries(); n != 0 {
				t.Errorf("pendingRetries = %d, want 0", n)
			}
			want := `level=WARN msg="RepairRun \"` + f.run.ID.String() + `\" does not exist. Killing RepairRunner for this run instance."`
			if !strings.Contains(logs.String(), want) {
				t.Errorf("missing %s in:\n%s", want, logs)
			}
		})
	}
}

// repairRunnerFaultyRunDao fails or panics in GetRepairRun once armed.
type repairRunnerFaultyRunDao struct {
	storage.RepairRunDAO
	mu    sync.Mutex
	err   error
	panic bool
}

func (d *repairRunnerFaultyRunDao) arm(err error, panics bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err, d.panic = err, panics
}

func (d *repairRunnerFaultyRunDao) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	d.mu.Lock()
	err, panics := d.err, d.panic
	d.mu.Unlock()
	if panics {
		panic("boom")
	}
	if err != nil {
		return core.RepairRun{}, false, err
	}
	return d.RepairRunDAO.GetRepairRun(ctx, id)
}

// Review Focus 4: an error or a panic inside run() is logged at Error and arms a retry; a
// PAUSED run arms a retry too; an unknown state is Java's IllegalStateException.
func TestRepairRunner_runFailureSchedulesRetryGoExtra(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		panics  bool
		state   core.RunState
		wantErr bool
	}{
		{name: "storage error", err: errors.New("disk on fire"), wantErr: true},
		{name: "panic", panics: true, wantErr: true},
		{name: "paused", state: core.RunStatePaused},
		{name: "unknown state", state: core.RunState(42), wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			f := newRepairRunnerFixture(t, "test", 1)
			dao := &repairRunnerFaultyRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao()}
			r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, dao)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case c.state == core.RunStatePaused:
				f.setRunState(t, c.state)
			case c.state != 0:
				run := f.getRun(t)
				run.RunState = c.state
				dao.RepairRunDAO = repairRunnerFixedRunDao{dao.RepairRunDAO, run}
			}
			dao.arm(c.err, c.panics)

			r.Run(context.Background())

			if n := f.manager.pendingRetries(); n != 1 {
				t.Errorf("pendingRetries = %d, want 1", n)
			}
			failed := strings.Contains(logs.String(), `level=ERROR msg="RepairRun FAILURE, scheduling retry"`)
			if failed != c.wantErr {
				t.Errorf("FAILURE logged = %v, want %v:\n%s", failed, c.wantErr, logs)
			}
			if c.state == 42 && !strings.Contains(logs.String(), "un-known/implemented state RunState(42)") {
				t.Errorf("no IllegalStateException message:\n%s", logs)
			}
		})
	}
}

// repairRunnerFixedRunDao returns run from GetRepairRun.
type repairRunnerFixedRunDao struct {
	storage.RepairRunDAO
	run core.RepairRun
}

func (d repairRunnerFixedRunDao) GetRepairRun(context.Context, core.UUID) (core.RepairRun, bool, error) {
	return d.run, true, nil
}

// A RUNNING run over the parallel cap is retried later, with Java's Info lines.
func TestRepairRunner_runOverCapGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.ctx.Config.MaxParallelRepairs = 1
	older := &RepairRunner{repairRunID: core.NewTimeUUID(), clusterName: "test"}
	older.isRunning.Store(true)
	f.manager.addRunner(older)
	time.Sleep(2 * time.Millisecond)
	// the fixture's run id was made before older's: give the runner a newer run
	f.setRunState(t, core.RunStateRunning)
	r := f.newRunner(t)
	r.repairRunID = core.NewTimeUUID()
	r.repairRunDao = repairRunnerFixedRunDao{f.ctx.Storage.RepairRunDao(), f.getRun(t)}
	f.manager.addRunner(r)

	r.Run(context.Background())

	if n := f.manager.pendingRetries(); n != 1 {
		t.Errorf("pendingRetries = %d, want 1", n)
	}
	if !strings.Contains(logs.String(), "Maximum number of concurrent repairs reached. Repair "+r.repairRunID.String()+" will resume later.") ||
		!strings.Contains(logs.String(), "Current active repair runners: [(") {
		t.Errorf("missing Info lines:\n%s", logs)
	}
}

// A RUNNING run within the cap runs startNextSegment (a stub until RGO-26), then updates the
// node list.
func TestRepairRunner_runRunningGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	testFacade(t, f.ctx).GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) {
		return []string{"127.0.0.9"}, nil
	}
	r := f.newRunner(t)
	f.manager.addRunner(r)

	r.Run(context.Background())

	got, err := f.ctx.Storage.ClusterDao().GetCluster(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.SeedHosts, []string{"127.0.0.9"}) {
		t.Errorf("seed hosts = %v", got.SeedHosts)
	}
	if strings.Contains(logs.String(), "FAILURE") || f.manager.pendingRetries() != 0 {
		t.Errorf("unexpected failure or retry:\n%s", logs)
	}
}

// killAndCleanupRunner unregisters the runner and cancels the context of its current Run.
func TestRepairRunner_killAndCleanupRunnerGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	r := f.newRunner(t)
	f.manager.addRunner(r)
	var seen context.Context
	testFacade(t, f.ctx).GetLiveNodesFn = func(ctx context.Context, _ core.Cluster) ([]string, error) {
		r.killAndCleanupRunner()
		seen = ctx
		return nil, nil
	}

	r.Run(context.Background())

	if seen == nil || seen.Err() == nil {
		t.Error("killAndCleanupRunner did not cancel the running Run's context")
	}
	if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; ok {
		t.Error("runner still registered")
	}
	r.killAndCleanupRunner() // outside Run: only unregisters
}

func TestRepairRunner_handleResultGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	newRepairManagerForTest(t, ctx, time.Hour)
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper")
	run, segs := enginetest.AddRunWithSegments(t, ctx.Storage, unit, 3)
	r, err := NewRepairRunner(context.Background(), ctx, run.ID, ctx.ClusterFacade, ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatal(err)
	}
	bg := context.Background()
	set := func(s core.RepairSegment, state core.SegmentState) {
		b := s.With().WithState(state)
		if state != core.SegmentStateNotStarted {
			b = b.WithStartTime(ctx.Clock.Now())
		}
		if state == core.SegmentStateDone {
			b = b.WithEndTime(ctx.Clock.Now())
		}
		updated, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, updated); err != nil {
			t.Fatal(err)
		}
	}
	set(segs[1], core.SegmentStateDone)
	set(segs[2], core.SegmentStateRunning)

	if err := r.handleResult(bg, segs[0].ID); err != nil {
		t.Errorf("handleResult(NOT_STARTED) = %v", err)
	}
	if err := r.handleResult(bg, segs[1].ID); err != nil {
		t.Errorf("handleResult(DONE) = %v", err)
	}
	err = r.handleResult(bg, segs[2].ID)
	want := "handleResult called with a segment state (RUNNING) that it should not have after segmentRunner has tried a repair"
	if err == nil || err.Error() != want {
		t.Errorf("handleResult(RUNNING) = %v, want %q", err, want)
	}
	if err := r.handleResult(bg, core.NewTimeUUID()); err != nil {
		t.Errorf("handleResult(missing) = %v", err)
	}
}

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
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
	loggingtest.Capture(t, slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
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
	segmentsBusyCluster(t, f.ctx)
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
	// startNextSegment found the node busy and armed its retry.
	if strings.Contains(logs.String(), "FAILURE") || f.manager.pendingRetries() != 1 {
		t.Errorf("start failed or armed no retry:\n%s", logs)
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
	segmentsBusyCluster(t, f.ctx)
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
	// The one retry is startNextSegment's (node busy).
	if strings.Contains(logs.String(), "FAILURE") || f.manager.pendingRetries() != 1 {
		t.Errorf("unexpected failure or retry count:\n%s", logs)
	}
}

// killAndCleanupRunner unregisters the runner and cancels the context of its current Run.
func TestRepairRunner_killAndCleanupRunnerGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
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

// generateRepairSegments ports RepairRunnerTest.generateRepairSegments: nbSegments DONE
// segments starting now and lasting segmentDuration minutes, the first extendedSegments with
// a fail count of 1. Like Java, the run id is the unit id.
func generateRepairSegments(t *testing.T, now time.Time, nbSegments, extendedSegments, segmentDuration int, repairUnitID core.UUID) []core.RepairSegment {
	t.Helper()
	tokens, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(1))).Build()
	if err != nil {
		t.Fatal(err)
	}
	segments := make([]core.RepairSegment, 0, nbSegments)
	for i := range nbSegments {
		failCount := 0
		if extendedSegments > i {
			failCount = 1
		}
		startTime := now
		segment, err := core.NewRepairSegmentBuilder(tokens, repairUnitID).
			WithStartTime(startTime).
			WithEndTime(startTime.Add(time.Duration(segmentDuration) * time.Minute)).
			WithFailCount(failCount).
			WithID(core.NewTimeUUID()).
			WithRunID(repairUnitID).
			WithState(core.SegmentStateDone).
			Build()
		if err != nil {
			t.Fatal(err)
		}
		segments = append(segments, segment)
	}
	return segments
}

// repairRunnerDoneSegmentsDao answers GetSegmentsWithState with fixed segments (Java's
// mockedRepairSegmentDao.getSegmentsWithState).
type repairRunnerDoneSegmentsDao struct {
	storage.RepairSegmentDAO
	segments []core.RepairSegment
}

func (d repairRunnerDoneSegmentsDao) GetSegmentsWithState(context.Context, core.UUID, core.SegmentState) ([]core.RepairSegment, error) {
	return d.segments, nil
}

// repairRunnerAdaptiveFixture is the adaptive tests' setup: a run of segmentCount segments
// (adaptiveSchedule as given), an adaptive schedule on its unit (64 segments per node,
// ACTIVE, next activation now, DATACENTER_AWARE, owner reaper, every day, intensity 1), and a
// segment DAO whose DONE segments are segments.
func repairRunnerAdaptiveFixture(t *testing.T, segmentCount int, adaptive bool,
	segments func(unitID core.UUID) []core.RepairSegment) (*repairRunnerFixture, core.RepairSchedule) {
	t.Helper()
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitTables("reaper"),
		enginetest.UnitNodes("127.0.0.1", "127.0.0.2", "127.0.0.3"))
	f.run = f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithSegmentCount(segmentCount).WithAdaptiveSchedule(adaptive)
	})
	schedule := repairRunnerAddSchedule(t, f, f.ctx.Clock.Now())
	if segments != nil {
		done := segments(f.unit.ID)
		storage.WithFaults(testStorage(t, f.ctx), storage.Faults{
			RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
				return repairRunnerDoneSegmentsDao{real, done}
			},
		})
	}
	return f, schedule
}

// repairRunnerAddSchedule stores Java's adaptive test schedule on the fixture's unit.
func repairRunnerAddSchedule(t *testing.T, f *repairRunnerFixture, nextActivation time.Time) core.RepairSchedule {
	t.Helper()
	s, err := f.ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
		core.NewRepairScheduleBuilder(f.unit.ID).
			WithAdaptive(true).
			WithDaysBetween(1).
			WithIntensity(1).
			WithOwner("reaper").
			WithSegmentCountPerNode(64).
			WithState(core.ScheduleStateActive).
			WithNextActivation(nextActivation).
			WithRepairParallelism(core.RepairParallelismDatacenterAware))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (f *repairRunnerFixture) schedule(t *testing.T, id core.UUID) core.RepairSchedule {
	t.Helper()
	s, ok, err := f.ctx.Storage.RepairScheduleDao().GetRepairSchedule(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule = %v, %v", ok, err)
	}
	return s
}

func (f *repairRunnerFixture) unitTimeout(t *testing.T) int {
	t.Helper()
	u, err := f.ctx.Storage.RepairUnitDao().GetRepairUnit(context.Background(), f.unit.ID)
	if err != nil {
		t.Fatal(err)
	}
	return u.Timeout
}

// assertTuning checks what the tuning methods write: the schedule's segments per node and the
// unit's timeout (Java verifies the spy's calls instead).
func (f *repairRunnerFixture) assertTuning(t *testing.T, scheduleID core.UUID, segmentsPerNode, timeout int) {
	t.Helper()
	if got := f.schedule(t, scheduleID).SegmentCountPerNode; got != segmentsPerNode {
		t.Errorf("segmentCountPerNode = %d, want %d", got, segmentsPerNode)
	}
	if got := f.unitTimeout(t); got != timeout {
		t.Errorf("unit timeout = %d, want %d", got, timeout)
	}
}

// Java: verify(spy, times(1)).reduceSegmentsPerNodeToScheduleForUnit(): 64 / 1.1 → 58.
func TestRepairRunner_adaptiveRepairReduceSegmentsTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, schedule := repairRunnerAdaptiveFixture(t, 64, true, func(unitID core.UUID) []core.RepairSegment {
		return generateRepairSegments(t, time.Now(), 10, 0, 1, unitID)
	})
	if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.assertTuning(t, schedule.ID, 58, 30)
}

// Java: verify(spy, times(1)).addSegmentsPerNodeToScheduleForUnit(): 64 * 1.2 → 76.
func TestRepairRunner_adaptiveRepairAddSegmentsTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, schedule := repairRunnerAdaptiveFixture(t, 100, true, func(unitID core.UUID) []core.RepairSegment {
		return generateRepairSegments(t, time.Now(), 100, 35, 10, unitID)
	})
	if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.assertTuning(t, schedule.ID, 76, 30)
}

// Java: verify(spy, times(1)).raiseTimeoutOfUnit(): timeout 30 → 60.
func TestRepairRunner_adaptiveRepairRaiseTimeoutTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, schedule := repairRunnerAdaptiveFixture(t, 100, true, func(unitID core.UUID) []core.RepairSegment {
		return generateRepairSegments(t, time.Now(), 100, 10, 10, unitID)
	})
	if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.assertTuning(t, schedule.ID, 64, 60)
}

// Java: verify(spy, never()).tuneAdaptiveRepair(..): schedule and unit unchanged.
func TestRepairRunner_notAdaptiveScheduleTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, schedule := repairRunnerAdaptiveFixture(t, 100, false, func(unitID core.UUID) []core.RepairSegment {
		return generateRepairSegments(t, time.Now(), 100, 30, 10, unitID)
	})
	if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.assertTuning(t, schedule.ID, 64, 30)
}

// Review Focus 5: the tuning thresholds, and no DONE segment (Java's NoSuchElementException).
func TestRepairRunner_tuneAdaptiveRepairBoundariesGoExtra(t *testing.T) {
	cases := []struct {
		name            string
		percent         float64
		maxDuration     int
		segmentsPerNode int
		timeout         int
	}{
		{"20% raises the timeout", 20, 10, 64, 60},
		{"20.5% adds segments", 20.5, 10, 76, 30},
		{"0.5% does nothing", 0.5, 10, 64, 30},
		{"0% in 4 min reduces segments", 0, 4, 58, 30},
		{"0% in 5 min does nothing", 0, 5, 64, 30},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f, schedule := repairRunnerAdaptiveFixture(t, 100, true, nil)
			if err := f.newRunner(t).tuneAdaptiveRepair(context.Background(), c.percent, c.maxDuration); err != nil {
				t.Fatal(err)
			}
			f.assertTuning(t, schedule.ID, c.segmentsPerNode, c.timeout)
		})
	}

	t.Run("no DONE segment", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f, schedule := repairRunnerAdaptiveFixture(t, 100, true, func(core.UUID) []core.RepairSegment { return nil })
		if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err == nil {
			t.Error("maybeAdaptRepairSchedule without DONE segments returned nil")
		}
		f.assertTuning(t, schedule.ID, 64, 30)
	})

	// 1 extended of 5 is float32 0.2 * 100.0 = 20.000000298…: more than 20, as in Java.
	t.Run("1 of 5 extended adds segments", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f, schedule := repairRunnerAdaptiveFixture(t, 5, true, func(unitID core.UUID) []core.RepairSegment {
			return generateRepairSegments(t, time.Now(), 5, 1, 10, unitID)
		})
		if err := f.newRunner(t).maybeAdaptRepairSchedule(context.Background()); err != nil {
			t.Fatal(err)
		}
		f.assertTuning(t, schedule.ID, 76, 30)
	})
}

// repairRunnerSchedulingManager records MaybeRegisterRepairRunCompleted calls.
type repairRunnerSchedulingManager struct {
	mu   sync.Mutex
	runs []core.RepairRun
}

func (m *repairRunnerSchedulingManager) MaybeRegisterRepairRunCompleted(_ context.Context, run core.RepairRun) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs = append(m.runs, run)
	return nil
}

// A Run that ends the repair (its last segment is DONE) must not log a FAILURE or schedule a
// retry: endRepairRun's killAndCleanupRunner cancels this Run's context, and the node-list
// refresh that follows used to fail with "context canceled". The retry then found the run DONE
// and logged "does not exist. Killing RepairRunner".
func TestRepairRunner_runEndingTheRepairDoesNotRetryGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 2)
	f.setRunState(t, core.RunStateRunning)
	bg := context.Background()
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range segs {
		done, err := s.With().WithState(core.SegmentStateDone).
			WithStartTime(f.ctx.Clock.Now()).WithEndTime(f.ctx.Clock.Now()).Build()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, done); err != nil {
			t.Fatal(err)
		}
	}
	r := f.newRunner(t)
	f.manager.addRunner(r)

	r.Run(bg)

	if got := f.getRun(t).RunState; got != core.RunStateDone {
		t.Errorf("run state = %s, want DONE", got)
	}
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries = %d, want 0", n)
	}
	if strings.Contains(logs.String(), "RepairRun FAILURE") {
		t.Errorf("FAILURE logged for a run that ended:\n%s", logs)
	}
}

func TestRepairRunner_endRepairRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test.cluster", 3)
	sm := &repairRunnerSchedulingManager{}
	f.ctx.SchedulingManager = sm
	f.setRunState(t, core.RunStateRunning)
	f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder { return b.WithSegmentCount(5) })
	r := f.newRunner(t)
	f.manager.addRunner(r)
	clock := testClock(t, f.ctx)
	clock.Advance(time.Hour)

	if err := r.endRepairRun(context.Background()); err != nil {
		t.Fatal(err)
	}

	run := f.getRun(t)
	if run.RunState != core.RunStateDone || !run.EndTime.Equal(clock.Now()) || run.LastEvent != "All done" {
		t.Errorf("run = %s ended %v %q; want DONE ended %v \"All done\"", run.RunState, run.EndTime, run.LastEvent, clock.Now())
	}
	if run.SegmentCount != 3 {
		t.Errorf("segment count = %d, want 3 (corrected by updateRunSegmentCount)", run.SegmentCount)
	}
	reg := testMetrics(t, f.ctx)
	if got := reg.CounterValue("io.cassandrareaper.service.RepairManager.repairDone.DONE"); got != 1 {
		t.Errorf("repairDone.DONE = %d, want 1", got)
	}
	perKeyspace := "io.cassandrareaper.service.RepairRunner.millisSinceLastRepair.testcluster.reaper." + f.unit.ID.String()
	perCluster := "io.cassandrareaper.service.RepairRunner.millisSinceLastRepair.testcluster." + f.unit.ID.String()
	for _, step := range []struct {
		advance time.Duration
		want    float64
	}{{0, 0}, {time.Minute, 60000}} {
		clock.Advance(step.advance)
		for _, n := range []string{perKeyspace, perCluster} {
			if got, ok := reg.GaugeValue(n); !ok || got != step.want {
				t.Errorf("%s = %v, %v; want %v", n, got, ok, step.want)
			}
		}
	}
	if !reg.Ignored(perCluster) || reg.Ignored(perKeyspace) {
		t.Errorf("Ignored per cluster, per keyspace = %v, %v; want true, false", reg.Ignored(perCluster), reg.Ignored(perKeyspace))
	}
	if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; ok {
		t.Error("runner still registered")
	}
	sm.mu.Lock()
	calls := slices.Clone(sm.runs)
	sm.mu.Unlock()
	if len(calls) != 1 || calls[0].ID != f.run.ID || calls[0].RunState != core.RunStateRunning {
		t.Errorf("MaybeRegisterRepairRunCompleted calls = %v (Java passes the run read before the DONE write)", calls)
	}

	// A second end of the same run (a new runner, as after a restart) re-registers the gauges.
	r2 := f.newRunner(t)
	if err := r2.endRepairRun(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := reg.CounterValue("io.cassandrareaper.service.RepairManager.repairDone.DONE"); got != 2 {
		t.Errorf("repairDone.DONE = %d, want 2", got)
	}
}

// endRepairRun on a deleted run does nothing, and without a SchedulingManager skips the call.
func TestRepairRunner_endRepairRunMissingGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	f.manager.addRunner(r)
	if _, _, err := f.ctx.Storage.RepairRunDao().DeleteRepairRun(context.Background(), f.run.ID); err != nil {
		t.Fatal(err)
	}
	if err := r.endRepairRun(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; !ok {
		t.Error("runner of a missing run was removed (Java only cleans up when the run exists)")
	}
	if got := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.RepairManager.repairDone.DONE"); got != 0 {
		t.Errorf("repairDone.DONE = %d, want 0", got)
	}
}

func TestRepairRunner_maybeScheduleRetryOnErrorGoExtra(t *testing.T) {
	cases := []struct {
		name     string
		on       bool
		next     time.Duration
		wantNext time.Duration
	}{
		{"on, next activation later than the retry", true, 2 * time.Hour, time.Hour},
		{"on, next activation sooner than the retry", true, 30 * time.Minute, 30 * time.Minute},
		{"off", false, 2 * time.Hour, 2 * time.Hour},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			f.ctx.Config.ScheduleRetryOnError = c.on
			f.ctx.Config.ScheduleRetryDelay = time.Hour + 59*time.Second // toMinutes truncates
			now := f.ctx.Clock.Now()
			s := repairRunnerAddSchedule(t, f, now.Add(c.next))
			if err := f.newRunner(t).maybeScheduleRetryOnError(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := f.schedule(t, s.ID).NextActivation; !got.Equal(now.Add(c.wantNext)) {
				t.Errorf("next activation = %v, want %v", got, now.Add(c.wantNext))
			}
		})
	}

	t.Run("no schedule", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "test", 1)
		f.ctx.Config.ScheduleRetryOnError = true
		if err := f.newRunner(t).maybeScheduleRetryOnError(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("two schedules", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "test", 1)
		f.ctx.Config.ScheduleRetryOnError = true
		repairRunnerAddSchedule(t, f, f.ctx.Clock.Now())
		repairRunnerAddSchedule(t, f, f.ctx.Clock.Now())
		err := f.newRunner(t).maybeScheduleRetryOnError(context.Background())
		assertIllegalArgumentMsg(t, err, "Update for repair run "+f.run.ID.String()+" and unit "+f.unit.ID.String()+
			" should impact a single schedule. 2 were found")
	})
}

func TestRepairRunner_getScheduleForRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	// a schedule of another unit of the keyspace is not counted
	other := enginetest.AddRepairUnit(t, f.ctx.Storage, f.cluster, "reaper", enginetest.UnitTables("other"))
	if _, err := f.ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
		core.NewRepairScheduleBuilder(other.ID).WithDaysBetween(1).WithIntensity(1).WithSegmentCountPerNode(1).
			WithNextActivation(f.ctx.Clock.Now()).WithRepairParallelism(core.RepairParallelismParallel)); err != nil {
		t.Fatal(err)
	}
	r := f.newRunner(t)
	_, err := r.getScheduleForRun(context.Background())
	assertIllegalArgumentMsg(t, err, "Update for repair run "+f.run.ID.String()+" and unit "+f.unit.ID.String()+
		" should impact a single schedule. 0 were found")

	s := repairRunnerAddSchedule(t, f, f.ctx.Clock.Now())
	got, err := r.getScheduleForRun(context.Background())
	if err != nil || got.ID != s.ID {
		t.Fatalf("getScheduleForRun = %v, %v; want %s", got.ID, err, s.ID)
	}

	repairRunnerAddSchedule(t, f, f.ctx.Clock.Now())
	_, err = r.getScheduleForRun(context.Background())
	assertIllegalArgumentMsg(t, err, "Update for repair run "+f.run.ID.String()+" and unit "+f.unit.ID.String()+
		" should impact a single schedule. 2 were found")
}

// A cause that is not "scheduled run (schedule id <uuid>)" is skipped or logged at Warn; it
// never fails the run's end.
func TestRepairRunner_updateScheduleMetricsIfScheduledGoExtra(t *testing.T) {
	scheduleID := core.NewTimeUUID()
	cases := []struct {
		cause, wantLog string
	}{
		{"scheduled run (schedule id not-a-uuid)", "level=WARN msg=\"Failed to update schedule metrics for repair run %s: "},
		{"scheduled run (schedule id " + scheduleID.String() + ")", "Updated schedule metrics for schedule " + scheduleID.String() + " after repair run %s completed"},
		{"scheduled run (schedule id " + scheduleID.String(), ""},
		{"manual run", ""},
		{"", ""},
	}
	for _, c := range cases {
		t.Run(c.cause, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			f := newRepairRunnerFixture(t, "test", 1)
			run := f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder { return b.WithCause(c.cause) })
			f.newRunner(t).updateScheduleMetricsIfScheduled(context.Background(), run, f.ctx.Clock.Now())
			if c.wantLog == "" {
				if strings.Contains(logs.String(), "schedule metrics") {
					t.Errorf("unexpected log:\n%s", logs)
				}
				return
			}
			if want := fmt.Sprintf(c.wantLog, f.run.ID); !strings.Contains(logs.String(), want) {
				t.Errorf("missing %q in:\n%s", want, logs)
			}
		})
	}
}

// updateRunSegmentCount writes the actual number of segments only when it differs.
func TestRepairRunner_updateRunSegmentCountGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 4)
	r := f.newRunner(t)
	if err := r.updateRunSegmentCount(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.getRun(t).SegmentCount; got != 4 {
		t.Errorf("segment count = %d, want 4", got)
	}
	f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder { return b.WithSegmentCount(9) })
	if err := r.updateRunSegmentCount(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.getRun(t).SegmentCount; got != 4 {
		t.Errorf("segment count = %d, want 4", got)
	}
}

// segmentsNoIncrementalSleep zeroes the random sleep of the incremental branch of repairSegment
// until cleanup.
func segmentsNoIncrementalSleep(t *testing.T) {
	t.Helper()
	prev := incrementalCoordinatorSleep
	incrementalCoordinatorSleep = func() time.Duration { return 0 }
	t.Cleanup(func() { incrementalCoordinatorSleep = prev })
}

// segmentsSubmitRecorder is a submitSegmentHook: it records the SegmentRunners and returns a
// channel that never closes (Java: SettableFuture.create()).
type segmentsSubmitRecorder struct {
	mu      sync.Mutex
	runners []*SegmentRunner
}

func (s *segmentsSubmitRecorder) hook(sr *SegmentRunner) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runners = append(s.runners, sr)
	return make(chan struct{}), nil
}

func (s *segmentsSubmitRecorder) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.runners)
}

// segmentsBusyCluster makes startNextSegment find every segment's node (127.0.0.1, dc1) busy
// with 100 pending compactions: no segment starts and a retry is armed.
func segmentsBusyCluster(t *testing.T, ctx *AppContext) {
	t.Helper()
	facade := testFacade(t, ctx)
	facade.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return []string{"127.0.0.1"}
	}
	facade.ListActiveCompactionsFn = segmentsCompactions(100)
	p := testFactory(t, ctx).Proxy("127.0.0.1")
	p.GetUntranslatedHostFn = func(context.Context) (string, error) { return "127.0.0.1", nil }
	p.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
}

// segmentsCompactions returns a ListActiveCompactionsFn answering pending for every node.
func segmentsCompactions(pending int) func(context.Context, core.Cluster, core.Node) (core.CompactionStats, error) {
	return func(context.Context, core.Cluster, core.Node) (core.CompactionStats, error) {
		return core.CompactionStats{PendingCompactions: &pending, ActiveCompactions: []core.Compaction{}}, nil
	}
}

// segmentsLocalAvailability switches f to LOCAL datacenter availability, as Java's
// context.config.setDatacenterAvailability(LOCAL) with a facade whose factory reaches dc1 only:
// the spied facade is rebuilt with that availability.
func segmentsLocalAvailability(t *testing.T, ctx *AppContext) {
	t.Helper()
	ctx.Config.DatacenterAvailability = config.DatacenterAvailabilityLocal
	factory := testFactory(t, ctx)
	factory.AccessibleDatacenters = []string{"dc1"}
	real := management.NewClusterFacade(
		management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityLocal},
		factory, ctx.Storage.ClusterDao(), testClock(t, ctx))
	real.SetAsync(func(fn func()) { fn() })
	ctx.ClusterFacade = &enginetest.FakeClusterFacade{Real: real}
	if ctx.RepairManager != nil {
		ctx.RepairManager.clusterFacade = ctx.ClusterFacade
	}
}

func TestRepairRunner_isItOkToRepairTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	cases := []struct {
		all, local bool
		dc         config.DatacenterAvailability
		want       bool
	}{
		{false, true, config.DatacenterAvailabilityAll, false},
		{false, false, config.DatacenterAvailabilityAll, false},
		{true, true, config.DatacenterAvailabilityAll, true},

		{false, true, config.DatacenterAvailabilityLocal, true},
		{false, false, config.DatacenterAvailabilityLocal, false},
		{true, true, config.DatacenterAvailabilityLocal, true},

		{false, true, config.DatacenterAvailabilityEach, false},
		{false, false, config.DatacenterAvailabilityEach, false},
		{true, true, config.DatacenterAvailabilityEach, true},
	}
	for _, c := range cases {
		if got := okToRepairSegment(c.all, c.local, c.dc); got != c.want {
			t.Errorf("okToRepairSegment(%v, %v, %s) = %v, want %v", c.all, c.local, c.dc, got, c.want)
		}
	}
}

// segmentsCoalescingCount is the body of the two coalescing tests: SegmentGenerator(0, 299),
// tokens 0..250 by 25, sixNodeCluster, 6 segments per node, on version.
func segmentsCoalescingCount(t *testing.T, version string) int {
	t.Helper()
	g := forRange(t, 0, 299)
	tokens := bigs(t, "0", "25", "50", "75", "100", "125", "150", "175", "200", "225", "250")
	rtr, err := buildReplicasToRangeMap(enginetest.SixNodeCluster())
	if err != nil {
		t.Fatal(err)
	}
	segments, err := g.GenerateSegments(6, tokens, false, rtr, version)
	if err != nil {
		t.Fatal(err)
	}
	return len(segments)
}

func TestRepairRunner_getNoSegmentCoalescingTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	if n := segmentsCoalescingCount(t, "2.1.17"); n != 11 {
		t.Errorf("segments = %d, want 11", n)
	}
}

func TestRepairRunner_getSegmentCoalescingTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	if n := segmentsCoalescingCount(t, "2.2.17"); n != 6 {
		t.Errorf("segments = %d, want 6", n)
	}
}

// Java mocks ClusterFacade.listActiveCompactions to return null. Here the facade is the spy on
// the real one with LOCAL availability: node-some is in dc2, which the factory can't reach, so
// ListActiveCompactions errors (Java's absent result) without connecting to node-some.
func TestRepairRunner_getNodeMetricsInLocalDcAvailabilityForRemoteDcNodeTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitNodes("127.0.0.1", "127.0.0.2", "127.0.0.3"))
	segmentsLocalAvailability(t, f.ctx)
	factory := testFactory(t, f.ctx)
	factory.Proxy("127.0.0.1").GetDatacenterFn = func(_ context.Context, host string) (string, error) {
		if host == "node-some" {
			return "dc2", nil
		}
		return "dc1", nil
	}
	repairRunner := f.newRunner(t)

	node, call := repairRunner.getNodeMetrics("node-some", "dc1", "dc2")
	if node != "node-some" {
		t.Errorf("node = %q", node)
	}
	if _, err := call(context.Background()); err == nil {
		t.Error("metrics of a node in a remote DC were read, want an error (Java: absent)")
	}
	for _, c := range factory.Calls("ConnectAny") {
		for _, n := range c.Args[0].([]core.Node) {
			if n.Hostname == "node-some" {
				t.Errorf("connected to node-some: %v", c.Args)
			}
		}
	}
}

func TestRepairRunner_getNodeMetricsInLocalDcAvailabilityForLocalDcNodeTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitNodes("127.0.0.1", "127.0.0.2", "127.0.0.3"))
	segmentsLocalAvailability(t, f.ctx)
	testFacade(t, f.ctx).ListActiveCompactionsFn = segmentsCompactions(3)
	repairRunner := f.newRunner(t)

	_, call := repairRunner.getNodeMetrics("node-some", "dc1", "dc1")
	metrics, err := call(context.Background())
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	if metrics.PendingCompactions == nil || *metrics.PendingCompactions != 3 {
		t.Errorf("pending compactions = %v, want 3", metrics.PendingCompactions)
	}
}

// segmentsReplicaService is Java's mock(RepairRunService.class) of
// RepairRunnerIncrementalReplicasTest: it captures the segments and answers per base range.
type segmentsReplicaService struct {
	mu        sync.Mutex
	requested []core.Segment
}

func (s *segmentsReplicaService) getDCsByNodeForRepairSegment(_ context.Context, _ core.Cluster, seg core.Segment,
	_ string, _ core.RepairUnit) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requested = append(s.requested, seg)
	replicas := map[string]string{}
	if len(seg.TokenRanges) > 1 {
		return replicas, nil
	}
	if seg.BaseRange.Start.Sign() == 0 {
		replicas["127.0.0.1"] = "dc1"
		replicas["127.0.0.2"] = "dc1"
	} else {
		replicas["127.0.0.3"] = "dc1"
	}
	return replicas, nil
}

func TestRepairRunnerIncrementalReplicas_testNonSubrangeIncrementalUsesBaseRangeReplicas(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	segmentsNoIncrementalSleep(t)
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	submits := &segmentsSubmitRecorder{}
	m.submitSegmentHook = submits.hook
	cluster := enginetest.AddCluster(t, ctx.Storage, "test_incremental")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "test_keyspace",
		enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(false),
		enginetest.UnitNodes("127.0.0.1", "127.0.0.2", "127.0.0.3"))

	// Two ranges of one node with different replica sets; the first one is the base range.
	baseRange := core.NewRingRange(big.NewInt(0), big.NewInt(100))
	otherRange := core.NewRingRange(big.NewInt(100), big.NewInt(200))
	hostID := core.NewTimeUUID()
	multiRange, err := core.NewSegmentBuilder().WithTokenRanges([]core.RingRange{baseRange, otherRange}).Build()
	if err != nil {
		t.Fatal(err)
	}
	bg := context.Background()
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).
		WithIntensity(0.5).WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(multiRange, unit.ID).WithHostID(hostID)})
	if err != nil {
		t.Fatal(err)
	}
	running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(ctx.Clock.Now()).Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctx.Storage.RepairRunDao().UpdateRepairRun(bg, running); err != nil {
		t.Fatal(err)
	}

	service := &segmentsReplicaService{}
	coordinator := enginetest.NewFakeProxy("127.0.0.1")
	coordinator.GetUntranslatedHostFn = func(context.Context) (string, error) { return "127.0.0.1", nil }
	coordinator.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	facade := testFacade(t, ctx)
	facade.ConnectEndpointsFn = func(context.Context, core.Cluster, []string) (management.CassandraManagementProxy, error) {
		return coordinator, nil
	}
	facade.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.1": hostID.String()}, nil
	}
	facade.ListActiveCompactionsFn = segmentsCompactions(0)

	runner, err := newRepairRunnerWithService(bg, ctx, run.ID, facade, ctx.Storage.RepairRunDao(), service)
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.startNextSegment(bg); err != nil {
		t.Fatalf("startNextSegment: %v", err)
	}

	// Replicas were resolved from a single-range Segment built from the base range only.
	service.mu.Lock()
	requested := slices.Clone(service.requested)
	service.mu.Unlock()
	if len(requested) != 1 {
		t.Fatalf("getDCsByNodeForRepairSegment calls = %d, want 1", len(requested))
	}
	if len(requested[0].TokenRanges) != 1 || requested[0].BaseRange.Start.Cmp(baseRange.Start) != 0 ||
		requested[0].BaseRange.End.Cmp(baseRange.End) != 0 {
		t.Errorf("requested segment = %v, want the base range %v only", requested[0].TokenRanges, baseRange)
	}

	// The base range replicas reached nodesReadyForNewRepair, which checks compactions on exactly
	// those nodes.
	checkedHosts := map[string]bool{}
	for _, c := range facade.Calls("ListActiveCompactions") {
		checkedHosts[c.Args[1].(core.Node).Hostname] = true
	}
	if len(checkedHosts) != 2 || !checkedHosts["127.0.0.1"] || !checkedHosts["127.0.0.2"] {
		t.Errorf("checked hosts = %v, want 127.0.0.1 and 127.0.0.2", checkedHosts)
	}

	// The segment is startable: it was handed to the segment executor.
	testutil.Eventually(t, func() bool { return submits.count() == 1 }, 30*time.Second, "submitSegment called once")
}

// Review Focus 2: a node's metrics call erroring, with ALL and LOCAL availability, and a node
// with too many pending compactions.
func TestRepairRunner_nodesReadyMetricsErrorGoExtra(t *testing.T) {
	cases := []struct {
		name      string
		avail     config.DatacenterAvailability
		failing   string // node whose metrics call errors
		pending   int
		want      bool
		lastEvent string // %[1]s segment id, %[2]s run id
	}{
		{"ALL, remote node fails", config.DatacenterAvailabilityAll, "127.0.0.2", 0, false,
			"Postponed repair segment %[1]s on repair run with id %[2]s because we couldn't get hosts metrics on 127.0.0.2"},
		{"LOCAL, remote node fails", config.DatacenterAvailabilityLocal, "127.0.0.2", 0, true, ""},
		{"LOCAL, local node fails", config.DatacenterAvailabilityLocal, "127.0.0.1", 0, false,
			"Postponed repair segment %[1]s on repair run with id %[2]s because we couldn't get datacenter hosts metrics on 127.0.0.1"},
		{"too many pending compactions", config.DatacenterAvailabilityAll, "", 100, false,
			"postponed repair segment %[2]s because of too many pending compactions (Optional[100] > 20) on host 127.0.0.1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			f.setRunState(t, core.RunStateRunning)
			f.ctx.Config.DatacenterAvailability = c.avail
			testFacade(t, f.ctx).ListActiveCompactionsFn = func(_ context.Context, _ core.Cluster, n core.Node) (core.CompactionStats, error) {
				if n.Hostname == c.failing {
					return core.CompactionStats{}, errors.New("unreachable")
				}
				p := c.pending
				return core.CompactionStats{PendingCompactions: &p}, nil
			}
			coordinator := enginetest.NewFakeProxy("127.0.0.1")
			coordinator.GetUntranslatedHostFn = func(context.Context) (string, error) { return "127.0.0.1", nil }
			coordinator.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
			r := f.newRunner(t)
			segment, err := f.ctx.Storage.RepairSegmentDao().GetNextFreeSegments(context.Background(), f.run.ID)
			if err != nil || len(segment) != 1 {
				t.Fatalf("segments = %v, %v", segment, err)
			}
			dcByNode := map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc2"}
			if c.pending > 0 {
				dcByNode = map[string]string{"127.0.0.1": "dc1"}
			}

			got, err := r.nodesReadyForNewRepair(context.Background(), coordinator, segment[0], dcByNode, f.run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("nodesReadyForNewRepair = %v, want %v", got, c.want)
			}
			want := ""
			if c.lastEvent != "" {
				want = fmt.Sprintf(c.lastEvent, segment[0].ID, f.run.ID)
			}
			if ev := f.getRun(t).LastEvent; ev != want && !(want == "" && !strings.Contains(ev, "ostponed")) {
				t.Errorf("lastEvent = %q, want %q", ev, want)
			}
		})
	}
}

// Review Focus 3: free segments exist but none has replicas. failRepairDueToOutdatedSegment
// sets the run ERROR, counts it and removes the runner.
func TestRepairRunner_noCoordinatorsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
	testFacade(t, f.ctx).TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return nil
	}
	r := f.newRunner(t)
	f.manager.addRunner(r)

	r.Run(context.Background())

	run := f.getRun(t)
	if run.RunState != core.RunStateError || run.EndTime.IsZero() {
		t.Errorf("run = %s ended %v, want ERROR with an end time", run.RunState, run.EndTime)
	}
	if want := "No coordinators for range [(0,100]]"; run.LastEvent != want {
		t.Errorf("lastEvent = %q, want %q", run.LastEvent, want)
	}
	if n := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.RepairManager.repairDone.ERROR"); n != 1 {
		t.Errorf("repairDone.ERROR = %d, want 1", n)
	}
	if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; ok {
		t.Error("runner still registered")
	}
	if !strings.Contains(logs.String(), "is faulty, no potential coordinators for range: [(0,100]]") {
		t.Errorf("no faulty-segment warning:\n%s", logs)
	}
}

func TestRepairRunner_filterPotentialCoordinatorsByDatacentersGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	dcs := map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc2", "127.0.0.3": "dc2"}
	testFacade(t, f.ctx).GetDatacenterFn = func(_ context.Context, _ core.Cluster, node string) (string, error) {
		if dc, ok := dcs[node]; ok {
			return dc, nil
		}
		return "", errors.New("unknown host")
	}
	r := f.newRunner(t)
	nodes := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}
	bg := context.Background()

	got, err := r.filterPotentialCoordinatorsByDatacenters(bg, []string{"dc2"}, nodes)
	if err != nil || !slices.Equal(got, []string{"127.0.0.2", "127.0.0.3"}) {
		t.Errorf("dc2 coordinators = %v, %v", got, err)
	}
	got, err = r.filterPotentialCoordinatorsByDatacenters(bg, nil, nodes)
	if err != nil || !slices.Equal(got, nodes) {
		t.Errorf("all coordinators = %v, %v", got, err)
	}
	if _, err := r.filterPotentialCoordinatorsByDatacenters(bg, nil, []string{"127.0.0.9"}); err == nil {
		t.Error("an unknown node's datacenter error was dropped")
	}
}

func TestRepairRunner_fixMissingRepairRunTablesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitTables("t1", "t2"), enginetest.UnitBlacklistedTables("t2"))
	r := f.newRunner(t)
	bg := context.Background()

	// Tables set: unchanged.
	run := f.getRun(t)
	got, err := r.fixMissingRepairRunTables(bg, run, f.unit)
	if err != nil || !slices.Equal(got.Tables, run.Tables) {
		t.Errorf("fixMissingRepairRunTables = %v, %v; want %v", got.Tables, err, run.Tables)
	}

	// No tables: the unit's tables to repair, stored.
	run = f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder { return b.WithTables([]string{}) })
	got, err = r.fixMissingRepairRunTables(bg, run, f.unit)
	if err != nil || !slices.Equal(got.Tables, []string{"t1"}) {
		t.Errorf("fixMissingRepairRunTables = %v, %v; want [t1]", got.Tables, err)
	}
	if stored := f.getRun(t).Tables; !slices.Equal(stored, []string{"t1"}) {
		t.Errorf("stored tables = %v, want [t1]", stored)
	}
}

// segmentsStubRing is the Java end-to-end tests' mocked facade: every segment's replicas are
// nodes (all dc1, whichever proxy answers), each node has pending compactions, and
// getLiveNodes answers nothing (Mockito's default).
func segmentsStubRing(t *testing.T, ctx *AppContext, pending int, nodes ...string) {
	t.Helper()
	facade := testFacade(t, ctx)
	facade.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return slices.Clone(nodes)
	}
	facade.ListActiveCompactionsFn = segmentsCompactions(pending)
	facade.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return nil, nil }
	for _, n := range nodes {
		p := testFactory(t, ctx).Proxy(n)
		p.GetUntranslatedHostFn = func(context.Context) (string, error) { return n, nil }
		p.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	}
}

// segmentsRepairs answers TriggerRepair on the proxies of nodes as Java's
// jmx.triggerRepair(...).then(...): check may refuse the call; otherwise it returns the next
// repair number and, in a new goroutine, notifies START, SUCCESS and COMPLETE gap apart, once
// the SegmentRunner has stored that number (awaitRepairNo). It returns the number of calls
// answered so far.
func segmentsRepairs(t *testing.T, ctx *AppContext, gap time.Duration,
	check func(no int, repairType core.RepairType) error, nodes ...string) func() int {
	t.Helper()
	var (
		mu      sync.Mutex
		counter int
		wg      sync.WaitGroup
	)
	t.Cleanup(wg.Wait)
	for _, n := range nodes {
		p := testFactory(t, ctx).Proxy(n)
		p.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string,
			repairType core.RepairType, _ []string, handler management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
			mu.Lock()
			counter++
			repairNumber := counter
			mu.Unlock()
			if check != nil {
				if err := check(repairNumber, repairType); err != nil {
					return 0, err
				}
			}
			wg.Go(func() {
				awaitRepairNo(handler, repairNumber)
				for i, e := range []management.ProgressEventType{management.ProgressEventStart,
					management.ProgressEventSuccess, management.ProgressEventComplete} {
					if i > 0 {
						time.Sleep(gap)
					}
					handler.Handle(repairNumber, &e, "", p)
				}
			})
			return repairNumber, nil
		}
	}
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return counter
	}
}

// awaitRepairNo waits, at most 10 s, until handler, a *SegmentRunner, has stored repairNo, the
// number its TriggerRepair call returned. Java's test notifies from a new thread right away and
// so races runRepair's this.repairNo = coordinator.triggerRepair(...): a notification that wins
// fails handle's checkArgument(repairNo == this.repairNo) and is dropped, and a dropped SUCCESS
// leaves the segment waiting for its timeout (30 minutes here). A real proxy cannot notify that
// early: the HTTP proxy reads notifications in a later poll of the management API. The
// segment runner tests wait the same way (onTrigger's <-f.parent.triggered).
func awaitRepairNo(handler management.RepairStatusHandler, repairNo int) {
	sr, ok := handler.(*SegmentRunner)
	if !ok {
		return
	}
	deadline := time.Now().Add(10 * time.Second)
	for sr.repairNo.Load() != int64(repairNo) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}

// segmentsPendingCompactionsRun is Java's generateRepairRunForPendingCompactions: segment
// (0,100] RUNNING on coordinator "reaper", segment (100,200] NOT_STARTED, both replicated on
// 127.0.0.1 (dc1).
func segmentsPendingCompactionsRun(t *testing.T, ctx *AppContext, unit core.RepairUnit) core.RepairRun {
	t.Helper()
	replicas := map[string]string{"127.0.0.1": "dc1"}
	seg := func(start, end int64) core.Segment {
		s, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(start), big.NewInt(end))).
			WithReplicas(replicas).Build()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(context.Background(),
		core.NewRepairRunBuilder(unit.ClusterName, unit.ID).WithIntensity(0.5).WithSegmentCount(1).
			WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{
			core.NewRepairSegmentBuilder(seg(0, 100), unit.ID).WithState(core.SegmentStateRunning).
				WithStartTime(ctx.Clock.Now()).WithCoordinatorHost("reaper"),
			core.NewRepairSegmentBuilder(seg(100, 200), unit.ID),
		})
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// segmentsRunState returns the stored state of run id.
func segmentsRunState(t *testing.T, ctx *AppContext, id core.UUID) core.RepairRun {
	t.Helper()
	run, ok, err := ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun(%s) = %v, %v", id, ok, err)
	}
	return run
}

// segmentsSetRunning stores run as RUNNING, started now.
func segmentsSetRunning(t *testing.T, ctx *AppContext, run core.RepairRun) {
	t.Helper()
	running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(ctx.Clock.Now()).Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), running); err != nil {
		t.Fatal(err)
	}
}

// segmentsResumeFixture is the common part of testResumeRepair and
// testTooManyPendingCompactions: unit reaper/{reaper} on node 127.0.0.1, the
// pending-compactions run, a ring with pending compactions, succeeding repairs, and a
// RepairManager retrying every millisecond.
func segmentsResumeFixture(t *testing.T, pending int) (*AppContext, core.RepairRun) {
	t.Helper()
	resetSegmentRunners(t)
	shortSleeps(t)
	ctx := newTestContext(t)
	cluster := enginetest.AddCluster(t, ctx.Storage, "test_resume")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"),
		enginetest.UnitNodes("127.0.0.1"), enginetest.UnitTimeout(30))
	run := segmentsPendingCompactionsRun(t, ctx, unit)
	free, err := ctx.Storage.RepairSegmentDao().GetNextFreeSegments(context.Background(), run.ID)
	if err != nil || len(free) != 1 || free[0].State != core.SegmentStateNotStarted {
		t.Fatalf("free segments = %v, %v", free, err)
	}
	segmentsStubRing(t, ctx, pending, "127.0.0.1")
	segmentsRepairs(t, ctx, 0, nil, "127.0.0.1")
	newRepairManagerForTest(t, ctx, time.Millisecond)
	return ctx, run
}

func TestRepairRunner_testResumeRepair(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, run := segmentsResumeFixture(t, 0)
	bg := context.Background()

	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateNotStarted {
		t.Fatalf("state = %s, want NOT_STARTED", s)
	}
	if err := ctx.RepairManager.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}
	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateNotStarted {
		t.Fatalf("state = %s, want NOT_STARTED", s)
	}

	segmentsSetRunning(t, ctx, run)
	if err := ctx.RepairManager.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}

	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone },
		30*time.Second, "run %s DONE", run.ID)
	// Review Focus 5: endRepairRun removes the runner and no further retry stays armed. (DONE is
	// stored before endRepairRun returns, so wait for both.)
	m := ctx.RepairManager
	testutil.Eventually(t, func() bool { return m.pendingRetries() == 0 && len(m.repairRunnersSnapshot()) == 0 },
		5*time.Second, "runner removed and no retry armed after DONE")
	time.Sleep(50 * time.Millisecond) // 50 retry delays
	if n := m.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries after DONE = %d, want 0", n)
	}
}

func TestRepairRunner_testTooManyPendingCompactions(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, run := segmentsResumeFixture(t, 100)
	bg := context.Background()
	m := ctx.RepairManager

	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateNotStarted {
		t.Fatalf("state = %s, want NOT_STARTED", s)
	}
	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}
	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateNotStarted {
		t.Fatalf("state = %s, want NOT_STARTED", s)
	}

	segmentsSetRunning(t, ctx, run)
	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}
	// Make sure it's still in RUNNING state as segments can't be processed due to pending
	// compactions. Review Focus 1: the last event says why.
	want := fmt.Sprintf("postponed repair segment %s because of too many pending compactions (Optional[100] > 20) on host 127.0.0.1", run.ID)
	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).LastEvent == want }, 30*time.Second,
		"lastEvent %q", want)
	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateRunning {
		t.Fatalf("Repair run %s did not stay RUNNING: %s", run.ID, s)
	}
	if n := testFactory(t, ctx).Proxy("127.0.0.1").CallCount("TriggerRepair"); n != 0 {
		t.Errorf("TriggerRepair calls = %d, want 0", n)
	}
	testutil.Eventually(t, func() bool { return m.pendingRetries() > 0 }, 5*time.Second, "a retry armed")

	if _, err := m.PauseRepairRun(bg, segmentsRunState(t, ctx, run.ID)); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStatePaused },
		30*time.Second, "Repair run %s did not reach PAUSED state within timeout", run.ID)
	if _, err := m.AbortRepairRun(bg, segmentsRunState(t, ctx, run.ID)); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateAborted },
		30*time.Second, "Repair run %s did not reach ABORTED state within timeout", run.ID)
	testutil.Eventually(t, func() bool { return len(m.repairRunnersSnapshot()) == 0 }, 30*time.Second,
		"Repair runs are still active after the timeout")
}

func TestRepairRunner_testSubrangeIncrementalRepair(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	ctx := newTestContext(t)
	nodes := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}
	nodeMap := map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc1", "127.0.0.3": "dc1"}
	ks := strings.ToLower("testSubrangeIncrementalRepair")
	cluster := enginetest.AddCluster(t, ctx.Storage, "test_subrange_incremental")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, ks, enginetest.UnitTables(ks),
		enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(true),
		enginetest.UnitNodes(nodes...), enginetest.UnitTimeout(30))
	segs := make([]core.RepairSegmentBuilder, 0, 2)
	for _, r := range [][2]int64{{0, 100}, {100, 200}} {
		s, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(r[0]), big.NewInt(r[1]))).
			WithReplicas(nodeMap).Build()
		if err != nil {
			t.Fatal(err)
		}
		segs = append(segs, core.NewRepairSegmentBuilder(s, unit.ID))
	}
	bg := context.Background()
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).
		WithIntensity(0.5).WithSegmentCount(30).WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}), segs)
	if err != nil {
		t.Fatal(err)
	}
	if n := segmentsRunState(t, ctx, run.ID).SegmentCount; n <= 3 {
		t.Fatalf("segment count = %d, want > 3", n)
	}
	free, err := ctx.Storage.RepairSegmentDao().GetNextFreeSegments(bg, run.ID)
	if err != nil || len(free) == 0 || free[0].State != core.SegmentStateNotStarted {
		t.Fatalf("free segments = %v, %v", free, err)
	}
	segmentsStubRing(t, ctx, 0, nodes...)
	// triggerRepair is only configured for subrange incremental runs and will fail if full
	// repair is requested
	segmentsRepairs(t, ctx, 0, func(_ int, repairType core.RepairType) error {
		if repairType != core.RepairTypeSubrangeIncremental {
			return fmt.Errorf("unexpected repair type %s", repairType)
		}
		return nil
	}, nodes...)
	m := newRepairManagerForTest(t, ctx, time.Millisecond)

	if s := segmentsRunState(t, ctx, run.ID).RunState; s != core.RunStateNotStarted {
		t.Fatalf("state = %s, want NOT_STARTED", s)
	}
	segmentsSetRunning(t, ctx, run)
	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}

	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone },
		120*time.Second, "Repair run %s did not reach DONE state within timeout", run.ID)
}

// Java: RepairRunnerHangingTest.testHangingRepair. Java's 100 ms gaps between notifications
// are 10 ms here.
func TestRepairRunnerHanging_testHangingRepair(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	ctx := newTestContext(t)
	ks := strings.ToLower("testHangingRepair")
	cluster := enginetest.AddCluster(t, ctx.Storage, "test_hanging")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, ks, enginetest.UnitTables(ks),
		enginetest.UnitNodes("127.0.0.1"), enginetest.UnitTimeout(1))
	s, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(50))).
		WithReplicas(map[string]string{"127.0.0.1": "dc1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	bg := context.Background()
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).
		WithIntensity(0.5).WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}), []core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(s, unit.ID)})
	if err != nil {
		t.Fatal(err)
	}
	free, err := ctx.Storage.RepairSegmentDao().GetNextFreeSegments(bg, run.ID)
	if err != nil || len(free) != 1 || free[0].State != core.SegmentStateNotStarted {
		t.Fatalf("free segments = %v, %v", free, err)
	}
	segmentID := free[0].ID
	segmentsStubRing(t, ctx, 0, "127.0.0.1")
	attempts := segmentsRepairs(t, ctx, 10*time.Millisecond, func(no int, _ core.RepairType) error {
		seg, _, err := ctx.Storage.RepairSegmentDao().GetRepairSegment(bg, run.ID, segmentID)
		if err != nil || seg.State != core.SegmentStateStarted {
			t.Errorf("segment at trigger = %s, %v; want STARTED", seg.State, err)
		}
		if no > 2 {
			return &IllegalStateError{Message: fmt.Sprintf("Unexpected repair number: %d", no)}
		}
		return nil
	}, "127.0.0.1")
	m := newRepairManagerForTest(t, ctx, time.Millisecond)

	if _, err := m.StartRepairRun(bg, run); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone },
		2*time.Minute, "run %s DONE", run.ID)
	if n := testFactory(t, ctx).Proxy("127.0.0.1").CallCount("TriggerRepair"); n != attempts() {
		t.Errorf("TriggerRepair calls = %d, want %d", n, attempts())
	}
}

// Review Focus 4: Close while a segment runs returns, cancels the SegmentRunner (its segment
// goes back to NOT_STARTED) and leaves no goroutine behind.
func TestRepairManager_closeMidRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitNodes("127.0.0.1"))
	segmentsStubRing(t, f.ctx, 0, "127.0.0.1")
	triggered := make(chan struct{})
	var once sync.Once
	testFactory(t, f.ctx).Proxy("127.0.0.1").TriggerRepairFn = func(context.Context, string, core.RepairParallelism,
		[]string, core.RepairType, []string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		once.Do(func() { close(triggered) })
		return 1, nil // never notifies: the repair hangs
	}
	f.manager.retryDelay = time.Millisecond

	if _, err := f.manager.StartRepairRun(context.Background(), f.run); err != nil {
		t.Fatal(err)
	}
	select {
	case <-triggered:
	case <-time.After(30 * time.Second):
		t.Fatal("segment never triggered")
	}

	closed := make(chan struct{})
	go func() {
		f.manager.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil || len(segs) != 1 || segs[0].State != core.SegmentStateNotStarted {
		t.Errorf("segment after Close = %v, %v; want NOT_STARTED", segs, err)
	}
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries after Close = %d", n)
	}
}

// Ending a scheduled run sets the schedule's millisSinceLastRepairForSchedule gauge (RGO-31).
func TestRepairRunner_updateScheduleMetricsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.ctx.SchedulingManager = &repairRunnerSchedulingManager{}
	clock := testClock(t, f.ctx)
	sched := repairRunnerAddSchedule(t, f, clock.Now().Add(24*time.Hour))
	f.setRun(t, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithCause(scheduledRunCausePrefix + sched.ID.String() + ")")
	})
	f.setRunState(t, core.RunStateRunning)
	r := f.newRunner(t)
	f.manager.addRunner(r)

	if err := r.endRepairRun(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)

	name := "io.cassandrareaper.service.RepairScheduleService.millisSinceLastRepairForSchedule.test.reaper." + sched.ID.String()
	if v, ok := testMetrics(t, f.ctx).GaugeValue(name); !ok || v != 60000 {
		t.Errorf("%s = %v, %v; want 60000", name, v, ok)
	}
}

// eventTrace records, in order, the messages logged through slog and the events tests add (DAO
// and facade calls), so a test can assert the exact sequence of a method's side effects.
type eventTrace struct {
	mu     sync.Mutex
	events []string
}

// traceEvents sends the default logger to a new eventTrace until cleanup. Tests using it must
// not run in parallel.
func traceEvents(t *testing.T) *eventTrace {
	t.Helper()
	tr := &eventTrace{}
	loggingtest.Capture(t, tr)
	return tr
}

func (e *eventTrace) add(event string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, event)
}

func (e *eventTrace) Enabled(context.Context, slog.Level) bool { return true }
func (e *eventTrace) WithAttrs([]slog.Attr) slog.Handler       { return e }
func (e *eventTrace) WithGroup(string) slog.Handler            { return e }
func (e *eventTrace) Handle(_ context.Context, r slog.Record) error {
	e.add(r.Level.String() + " " + r.Message)
	return nil
}

// assert compares the recorded events with want, after replacing old, new pairs in the events.
func (e *eventTrace) assert(t *testing.T, want []string, oldnew ...string) {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	replacer := strings.NewReplacer(oldnew...)
	got := make([]string, len(e.events))
	for i, event := range e.events {
		got[i] = replacer.Replace(event)
	}
	if !slices.Equal(got, want) {
		t.Errorf("events:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// tracedSegmentDao records the calls startNextSegment makes and fails the one named by fail.
// afterFree, when set, runs once the free segments were read.
type tracedSegmentDao struct {
	storage.RepairSegmentDAO
	trace     *eventTrace
	fail      string
	afterFree func()
}

func (d *tracedSegmentDao) call(name string) error {
	d.trace.add("DAO " + name)
	if name == d.fail {
		return errSegmentFault
	}
	return nil
}

func (d *tracedSegmentDao) GetNextFreeSegments(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error) {
	if err := d.call("GetNextFreeSegments"); err != nil {
		return nil, err
	}
	segs, err := d.RepairSegmentDAO.GetNextFreeSegments(ctx, runID)
	if d.afterFree != nil {
		d.afterFree()
	}
	return segs, err
}

func (d *tracedSegmentDao) GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error) {
	if err := d.call("GetSegmentAmountForRepairRun"); err != nil {
		return 0, err
	}
	return d.RepairSegmentDAO.GetSegmentAmountForRepairRun(ctx, runID)
}

func (d *tracedSegmentDao) GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error) {
	if err := d.call("GetSegmentAmountForRepairRunWithState " + state.String()); err != nil {
		return 0, err
	}
	return d.RepairSegmentDAO.GetSegmentAmountForRepairRunWithState(ctx, runID, state)
}

func (d *tracedSegmentDao) install(t *testing.T, f *repairRunnerFixture) {
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return &tracedSegmentDao{RepairSegmentDAO: real, trace: d.trace, fail: d.fail, afterFree: d.afterFree}
	}})
}

// tracedReplicaService answers replica 127.0.0.<n> (dc1) to its nth call, or err. It keeps the
// segments asked for.
type tracedReplicaService struct {
	trace     *eventTrace
	err       error
	requested []core.Segment
}

func (s *tracedReplicaService) getDCsByNodeForRepairSegment(_ context.Context, _ core.Cluster, seg core.Segment,
	_ string, _ core.RepairUnit) (map[string]string, error) {
	s.trace.add("getDCsByNodeForRepairSegment")
	s.requested = append(s.requested, seg)
	if s.err != nil {
		return nil, s.err
	}
	return map[string]string{fmt.Sprintf("127.0.0.%d", len(s.requested)): "dc1"}, nil
}

// tracedRunner is a runner of f on service whose coordinator is 127.0.0.1 (dc1) for any
// endpoints. Only 127.0.0.<ready> has no pending compaction.
func (f *repairRunnerFixture) tracedRunner(t *testing.T, trace *eventTrace, service repairRunServiceForRunner, ready int) *RepairRunner {
	t.Helper()
	coordinator := enginetest.NewFakeProxy("127.0.0.1")
	coordinator.GetUntranslatedHostFn = func(context.Context) (string, error) { return "127.0.0.1", nil }
	coordinator.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	facade := testFacade(t, f.ctx)
	facade.ConnectEndpointsFn = func(_ context.Context, _ core.Cluster, endpoints []string) (management.CassandraManagementProxy, error) {
		trace.add(fmt.Sprintf("ConnectEndpoints %v", endpoints))
		return coordinator, nil
	}
	facade.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return []string{"127.0.0.1"}
	}
	facade.GetDatacenterFn = func(context.Context, core.Cluster, string) (string, error) { return "dc1", nil }
	facade.ListActiveCompactionsFn = func(_ context.Context, _ core.Cluster, n core.Node) (core.CompactionStats, error) {
		pending := 100
		if n.Hostname == fmt.Sprintf("127.0.0.%d", ready) {
			pending = 0
		}
		return core.CompactionStats{PendingCompactions: &pending}, nil
	}
	r, err := newRepairRunnerWithService(context.Background(), f.ctx, f.run.ID, facade, f.ctx.Storage.RepairRunDao(), service)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// The exact sequence of side effects when the first candidate is busy and the second one starts:
// the replicas accumulate over the candidates, and the third candidate is not looked at. ctx is
// cancelled as the segment is submitted: the bookkeeping after it still reads storage.
func TestRepairRunner_startNextSegmentSecondCandidateGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	f := newRepairRunnerFixture(t, "test", 3)
	f.setRunState(t, core.RunStateRunning)
	trace := traceEvents(t)
	service := &tracedReplicaService{trace: trace}
	r := f.tracedRunner(t, trace, service, 2)
	(&tracedSegmentDao{trace: trace}).install(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	submits := &segmentsSubmitRecorder{}
	f.manager.submitSegmentHook = func(sr *SegmentRunner) (<-chan struct{}, error) {
		trace.add("submitSegment")
		cancel()
		return submits.hook(sr)
	}
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.startNextSegment(ctx); err != nil {
		t.Fatal(err)
	}

	if len(service.requested) != 2 || submits.count() != 1 {
		t.Fatalf("candidates looked at = %d, segments submitted = %d; want 2, 1", len(service.requested), submits.count())
	}
	names := []string{f.run.ID.String(), "RUN"}
	for i, requested := range service.requested {
		for _, s := range segs {
			if s.TokenRange.BaseRange.Start.Cmp(requested.BaseRange.Start) == 0 {
				names = append(names, s.ID.String(), fmt.Sprintf("SEGMENT%d", i+1))
			}
		}
	}
	trace.assert(t, []string{
		"DEBUG Creating RepairRunner for run with ID RUN",
		"INFO Attempting to run new segment...",
		"DAO GetNextFreeSegments",
		"DEBUG Next repair segments: 3",
		"getDCsByNodeForRepairSegment",
		"DEBUG Potential replicas for segment SEGMENT1: [127.0.0.1]",
		"ConnectEndpoints [127.0.0.1]",
		"DEBUG Nodes involved in segment RUN: [127.0.0.1]",
		"DEBUG getMetricsForHost 127.0.0.1 / dc1 / dc1",
		"INFO postponed repair segment RUN because of too many pending compactions (Optional[100] > 20) on host 127.0.0.1",
		"DEBUG Not ready for segment SEGMENT1: [127.0.0.1]",
		"DEBUG Locked segments for run RUN: []",
		"getDCsByNodeForRepairSegment",
		"DEBUG Potential replicas for segment SEGMENT2: [127.0.0.2, 127.0.0.1]",
		"ConnectEndpoints [127.0.0.1 127.0.0.2]",
		"DEBUG Nodes involved in segment RUN: [127.0.0.2]",
		"DEBUG getMetricsForHost 127.0.0.2 / dc1 / dc1",
		"DEBUG Ok to repair segment 'SEGMENT2' on repair run with id 'RUN'",
		"DEBUG Ready for segment SEGMENT2: [127.0.0.2, 127.0.0.1]",
		"INFO Next segment to run : SEGMENT2",
		"DAO GetSegmentAmountForRepairRunWithState DONE",
		"DEBUG preparing to repair segment SEGMENT2 on run with id RUN",
		"DEBUG [getNodeDatacenterPair] node/datacenter association (127.0.0.1,dc1)",
		"DEBUG [filterPotentialCoordinatorsByDatacenters] coordinators filtered by dc []. Before : [127.0.0.1] / After : [127.0.0.1]",
		"submitSegment",
		"DAO GetSegmentAmountForRepairRun",
		"DAO GetSegmentAmountForRepairRunWithState DONE",
	}, names...)
	if n := f.manager.pendingRetries(); n != 1 {
		t.Errorf("pendingRetries = %d, want 1", n)
	}
}

// Non-subrange incremental candidates accumulate the nodes of their hosts too, and the segment
// is repaired with all of them.
func TestRepairRunner_startNextSegmentIncrementalAccumulatesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	segmentsNoIncrementalSleep(t)
	f, hostIDs := newIncrementalRepairRunnerFixture(t, true, true)
	trace := traceEvents(t)
	r := f.tracedRunner(t, trace, &tracedReplicaService{trace: trace}, 2)
	facade := testFacade(t, f.ctx)
	facade.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.8": hostIDs[0].String(), "127.0.0.9": hostIDs[1].String(),
			"127.0.0.7": core.NewTimeUUID().String()}, nil
	}
	submits := &segmentsSubmitRecorder{}
	f.manager.submitSegmentHook = submits.hook

	if err := r.startNextSegment(context.Background()); err != nil {
		t.Fatal(err)
	}

	calls := facade.Calls("ConnectEndpoints")
	if len(calls) != 2 || len(calls[0].Args[1].([]string)) != 1 {
		t.Fatalf("ConnectEndpoints calls = %v, want one host, then both", calls)
	}
	both := []string{"127.0.0.8", "127.0.0.9"}
	if got := calls[1].Args[1].([]string); !slices.Equal(got, both) {
		t.Errorf("second candidate connected to %v, want %v", got, both)
	}
	if submits.count() != 1 {
		t.Fatalf("segments submitted = %d, want 1", submits.count())
	}
	if got := submits.runners[0].potentialCoordinators; !slices.Equal(got, both) {
		t.Errorf("segment coordinators = %v, want %v", got, both)
	}
}

// newIncrementalRepairRunnerFixture is a RUNNING non-subrange incremental run with one segment
// per element of withHost, with a host ID where it is true.
func newIncrementalRepairRunnerFixture(t *testing.T, withHost ...bool) (*repairRunnerFixture, []core.UUID) {
	t.Helper()
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(false))
	hostIDs := make([]core.UUID, len(withHost))
	builders := make([]core.RepairSegmentBuilder, len(withHost))
	for i := range withHost {
		seg, err := core.NewSegmentBuilder().WithTokenRange(
			core.NewRingRange(big.NewInt(int64(100*i)), big.NewInt(int64(100*i+100)))).Build()
		if err != nil {
			t.Fatal(err)
		}
		builders[i] = core.NewRepairSegmentBuilder(seg, f.unit.ID)
		if withHost[i] {
			hostIDs[i] = core.NewTimeUUID()
			builders[i] = builders[i].WithHostID(hostIDs[i])
		}
	}
	run, err := f.ctx.Storage.RepairRunDao().AddRepairRun(context.Background(),
		core.NewRepairRunBuilder(f.cluster.Name, f.unit.ID).WithIntensity(0.5).WithSegmentCount(len(withHost)).
			WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"table1"}), builders)
	if err != nil {
		t.Fatal(err)
	}
	f.run = run
	f.setRunState(t, core.RunStateRunning)
	return f, hostIDs
}

// Every failure of startNextSegment ends it there: no later call and no retry of its own.
func TestRepairRunner_startNextSegmentFailuresGoExtra(t *testing.T) {
	// What startNextSegment does up to each failure.
	free := []string{
		"DEBUG Creating RepairRunner for run with ID RUN",
		"INFO Attempting to run new segment...",
		"DAO GetNextFreeSegments",
	}
	replicas := slices.Concat(free, []string{"DEBUG Next repair segments: 1", "getDCsByNodeForRepairSegment"})
	hostIDs := slices.Concat(replicas, []string{"GetEndpointToHostID"})
	connected := slices.Concat(replicas, []string{
		"DEBUG Potential replicas for segment SEGMENT: [127.0.0.1]",
		"ConnectEndpoints [127.0.0.1]",
		"DEBUG Nodes involved in segment RUN: [127.0.0.1]",
		"DEBUG getMetricsForHost 127.0.0.1 / dc1 / dc1",
	})
	started := []string{
		"DEBUG Ok to repair segment 'SEGMENT' on repair run with id 'RUN'",
		"DEBUG Ready for segment SEGMENT: [127.0.0.1]",
		"INFO Next segment to run : SEGMENT",
		"DAO GetSegmentAmountForRepairRunWithState DONE",
		"DEBUG preparing to repair segment SEGMENT on run with id RUN",
		"DEBUG [getNodeDatacenterPair] node/datacenter association (127.0.0.1,dc1)",
		"DEBUG [filterPotentialCoordinatorsByDatacenters] coordinators filtered by dc []. Before : [127.0.0.1] / After : [127.0.0.1]",
		"submitSegment",
	}
	busy := []string{
		"INFO postponed repair segment RUN because of too many pending compactions (Optional[100] > 20) on host 127.0.0.1",
		"DEBUG Not ready for segment SEGMENT: [127.0.0.1]",
		"DEBUG Locked segments for run RUN: []",
		"INFO All nodes are busy or have too many pending compactions for the remaining candidate segments.",
		"INFO All nodes are busy or have too many pending compactions for the remaining candidate segments.",
		"DAO GetSegmentAmountForRepairRunWithState DONE",
	}
	cases := []struct {
		name        string
		incremental bool
		ready       int // the node without pending compactions
		failDao     string
		replicasErr error
		hostIDsErr  error
		wantErr     string
		want        []string
	}{
		{name: "free segments", failDao: "GetNextFreeSegments", wantErr: errSegmentFault.Error(), want: free},
		{name: "replicas", replicasErr: errSegmentFault, wantErr: errSegmentFault.Error(), want: replicas},
		{name: "host IDs", incremental: true, hostIDsErr: errSegmentFault, wantErr: errSegmentFault.Error(), want: hostIDs},
		{name: "segment without host ID", incremental: true, wantErr: "No host ID for repair segment SEGMENT", want: hostIDs},
		{name: "start of the segment", ready: 1, failDao: "GetSegmentAmountForRepairRunWithState DONE",
			wantErr: errSegmentFault.Error(), want: slices.Concat(connected, started[:4])},
		{name: "segment count after a start", ready: 1, failDao: "GetSegmentAmountForRepairRun",
			wantErr: errSegmentFault.Error(), want: slices.Concat(connected, started, []string{"DAO GetSegmentAmountForRepairRun"})},
		{name: "done count", failDao: "GetSegmentAmountForRepairRunWithState DONE", wantErr: errSegmentFault.Error(), want: slices.Concat(connected, busy)},
		{name: "segment count without a start", failDao: "GetSegmentAmountForRepairRun",
			wantErr: errSegmentFault.Error(), want: slices.Concat(connected, busy, []string{"DAO GetSegmentAmountForRepairRun"})},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			var f *repairRunnerFixture
			if c.incremental {
				f, _ = newIncrementalRepairRunnerFixture(t, false)
			} else {
				f = newRepairRunnerFixture(t, "test", 1)
				f.setRunState(t, core.RunStateRunning)
			}
			segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
			if err != nil {
				t.Fatal(err)
			}
			trace := traceEvents(t)
			r := f.tracedRunner(t, trace, &tracedReplicaService{trace: trace, err: c.replicasErr}, c.ready)
			(&tracedSegmentDao{trace: trace, fail: c.failDao}).install(t, f)
			testFacade(t, f.ctx).GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
				trace.add("GetEndpointToHostID")
				return map[string]string{}, c.hostIDsErr
			}
			f.manager.submitSegmentHook = func(*SegmentRunner) (<-chan struct{}, error) {
				trace.add("submitSegment")
				return make(chan struct{}), nil
			}

			err = r.startNextSegment(context.Background())

			if err == nil || strings.ReplaceAll(err.Error(), segs[0].ID.String(), "SEGMENT") != c.wantErr {
				t.Errorf("startNextSegment = %v, want %q", err, c.wantErr)
			}
			trace.assert(t, c.want, f.run.ID.String(), "RUN", segs[0].ID.String(), "SEGMENT")
			if n := f.manager.pendingRetries(); n != 0 {
				t.Errorf("pendingRetries = %d, want 0", n)
			}
		})
	}
}

// When the run of a segment without replicas cannot be failed, startNextSegment stops there
// instead of connecting to the empty replica list.
func TestRepairRunner_startNextSegmentOutdatedSegmentFailureGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
	facade := testFacade(t, f.ctx)
	r, err := newRepairRunnerWithService(context.Background(), f.ctx, f.run.ID, facade,
		runnerFailingUpdateRunDao{f.ctx.Storage.RepairRunDao()}, repairRunnerEmptyReplicas{})
	if err != nil {
		t.Fatal(err)
	}

	if err := r.startNextSegment(context.Background()); !errors.Is(err, errSegmentFault) {
		t.Errorf("startNextSegment = %v, want the injected error", err)
	}
	if n := len(facade.Calls("ConnectEndpoints")); n != 0 {
		t.Errorf("ConnectEndpoints calls = %d, want 0", n)
	}
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries = %d, want 0", n)
	}
}

// The run is ended, and no retry armed, although ctx was cancelled once the segments were read.
func TestRepairRunner_startNextSegmentEndsRunWithCancelledContextGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil {
		t.Fatal(err)
	}
	repairRunnerMarkDone(t, f.ctx, segs...)
	trace := traceEvents(t)
	r := f.tracedRunner(t, trace, &tracedReplicaService{trace: trace}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	(&tracedSegmentDao{trace: trace, afterFree: cancel}).install(t, f)

	if err := r.startNextSegment(ctx); err != nil {
		t.Fatal(err)
	}

	if got := f.getRun(t).RunState; got != core.RunStateDone {
		t.Errorf("run state = %s, want DONE", got)
	}
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries = %d, want 0", n)
	}
	trace.assert(t, []string{
		"DEBUG Creating RepairRunner for run with ID RUN",
		"INFO Attempting to run new segment...",
		"DAO GetNextFreeSegments",
		"DEBUG Next repair segments: 0",
		"INFO All nodes are busy or have too many pending compactions for the remaining candidate segments.",
		"INFO All nodes are busy or have too many pending compactions for the remaining candidate segments.",
		"DAO GetSegmentAmountForRepairRunWithState DONE",
		"DAO GetSegmentAmountForRepairRun",
		"INFO Repair amount done 1.0",
		"INFO Repairs for repair run #RUN done",
		"DAO GetSegmentAmountForRepairRun",
		"DEBUG Repair run RUN segment count already correct (1), no update needed",
	}, f.run.ID.String(), "RUN")
}

// abortAfterRead aborts the run right after the runner reads it, as a user's abort landing
// between UpdateLastEvent's read and write.
type abortAfterRead struct {
	storage.RepairRunDAO
	fired bool
}

func (d *abortAfterRead) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	run, ok, err := d.RepairRunDAO.GetRepairRun(ctx, id)
	if ok && err == nil && !d.fired {
		d.fired = true
		aborted, berr := run.With().WithRunState(core.RunStateAborted).WithEndTime(time.Now()).Build(id)
		if berr != nil {
			panic(berr) // the test's own setup: fail loudly, never skip the abort
		}
		if written, uerr := d.RepairRunDAO.UpdateRepairRun(ctx, aborted); uerr != nil || !written {
			panic(fmt.Sprintf("abort not written: %v, %v", written, uerr))
		}
	}
	return run, ok, err
}

// Deviation (decision 2026-12-16): Java's updateLastEvent writes the whole run it read, so an
// abort landing between the read and the write was lost (Race repetition, CAS-05). The abort
// must survive.
func TestRepairRunner_updateLastEventKeepsConcurrentAbort(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, run := segmentsResumeFixture(t, 100)
	segmentsSetRunning(t, ctx, run)
	r, err := NewRepairRunner(context.Background(), ctx, run.ID, ctx.ClusterFacade, ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatal(err)
	}
	r.repairRunDao = &abortAfterRead{RepairRunDAO: ctx.Storage.RepairRunDao()}
	r.UpdateLastEvent("postponed")
	if got := segmentsRunState(t, ctx, run.ID); got.RunState != core.RunStateAborted {
		t.Errorf("state = %s, want ABORTED: the abort was overwritten", got.RunState)
	}
}

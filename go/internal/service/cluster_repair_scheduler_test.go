package service

// Java's ClusterRepairSchedulerTest mocks the JMX proxy behind ClusterFacade; here the context's
// FakeClusterFacade has no Real facade (every unstubbed call answers empty, as the Mockito mock
// does) and GetKeyspacesFn / GetTablesForKeyspaceFn are stubbed. Storage is a real SQLite store,
// "now" is the fake clock, so next activations are compared exactly.

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// autoSchedDelayBeforeSchedule is Java's DELAY_BEFORE_SCHEDULE.
const autoSchedDelayBeforeSchedule = 4 * time.Minute

// autoSchedFixture is Java's setup: a context with auto-scheduling enabled, first schedule 4 min
// from now, no spread period, and a ClusterRepairScheduler on it.
type autoSchedFixture struct {
	ctx       *AppContext
	facade    *enginetest.FakeClusterFacade
	cluster   core.Cluster
	scheduler *ClusterRepairScheduler
}

// autoSchedClusterName is RandomStringUtils.randomAlphabetic(12), lower-cased: Reaper stores
// clusters under their symbolic name, and Java's excluded-cluster check compares symbolic names
// (a mixed-case random name would make doesNotScheduleRepairWhenClusterExcluded reach the
// proxy in Java).
func autoSchedClusterName() string {
	b := make([]byte, 12)
	for i := range b {
		b[i] = byte('a' + rand.IntN(26))
	}
	return string(b)
}

func newAutoSchedFixture(t *testing.T) *autoSchedFixture {
	t.Helper()
	ctx := newTestContext(t)
	ctx.Config.AutoScheduling.Enabled = true
	ctx.Config.AutoScheduling.TimeBeforeFirstSchedule = autoSchedDelayBeforeSchedule
	ctx.Config.AutoScheduling.ScheduleSpreadPeriod = 0 // Java's test builder leaves it null
	ctx.Config.AutoScheduling.ExcludedKeyspaces = []string{}
	ctx.Config.AutoScheduling.ExcludedClusters = []string{}
	facade := testFacade(t, ctx)
	facade.Real = nil
	cluster, err := core.NewClusterBuilder().WithName(autoSchedClusterName()).
		WithSeedHosts([]string{"127.0.0.1"}).WithState(core.ClusterStateActive).Build()
	if err != nil {
		t.Fatal(err)
	}
	f := &autoSchedFixture{ctx: ctx, facade: facade, cluster: cluster}
	f.scheduler = autoSchedNewScheduler(t, ctx)
	return f
}

func autoSchedNewScheduler(t *testing.T, ctx *AppContext) *ClusterRepairScheduler {
	t.Helper()
	s, err := NewClusterRepairScheduler(context.Background(), ctx, ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// addCluster is context.storage.getClusterDao().addCluster(cluster).
func (f *autoSchedFixture) addCluster(t *testing.T) {
	t.Helper()
	if _, err := f.ctx.Storage.ClusterDao().AddCluster(context.Background(), f.cluster); err != nil {
		t.Fatal(err)
	}
}

// stub answers getKeyspaces with keyspaces and getTablesForKeyspace with tablesByKeyspace
// (an unknown keyspace has no table, as Mockito's default empty set).
func (f *autoSchedFixture) stub(keyspaces []string, tablesByKeyspace map[string][]string) {
	f.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) {
		return keyspaces, nil
	}
	f.facade.GetTablesForKeyspaceFn = func(_ context.Context, _ core.Cluster, ks string) ([]core.Table, error) {
		return tables("SizeTieredCompactionStrategy", tablesByKeyspace[ks]...), nil
	}
}

func (f *autoSchedFixture) now() time.Time { return f.ctx.Clock.Now() }

// timeOfFirstSchedule is Java's helper: now + DELAY_BEFORE_SCHEDULE.
func (f *autoSchedFixture) timeOfFirstSchedule() time.Time {
	return f.now().Add(autoSchedDelayBeforeSchedule)
}

// twoHoursAgo is Java's TWO_HOURS_AGO.
func (f *autoSchedFixture) twoHoursAgo() time.Time { return f.now().Add(-2 * time.Hour) }

// addOneRepairSchedule is addRepairSchedule(oneRepairSchedule(cluster, keyspace, creationTime)).
func (f *autoSchedFixture) addOneRepairSchedule(t *testing.T, keyspace string, creationTime time.Time) {
	t.Helper()
	unit, err := f.ctx.Storage.RepairUnitDao().AddRepairUnit(context.Background(),
		core.NewRepairUnitBuilder().WithClusterName(f.cluster.Name).WithKeyspaceName(keyspace).
			WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).
			WithRepairThreadCount(1).WithTimeout(30))
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
		core.NewRepairScheduleBuilder(unit.ID).
			WithCreationTime(creationTime).
			WithDaysBetween(1).
			WithNextActivation(f.now()).
			WithRepairParallelism(core.RepairParallelismDatacenterAware).
			WithIntensity(0.9).
			WithSegmentCountPerNode(3))
	if err != nil {
		t.Fatal(err)
	}
}

func (f *autoSchedFixture) scheduleRepairs(t *testing.T) {
	t.Helper()
	if err := f.scheduler.ScheduleRepairs(context.Background(), f.cluster); err != nil {
		t.Fatalf("ScheduleRepairs: %v", err)
	}
}

// assertAllCount is assertThat(getAllRepairSchedules()).hasSize(n).
func (f *autoSchedFixture) assertAllCount(t *testing.T, n int) {
	t.Helper()
	all, err := f.ctx.Storage.RepairScheduleDao().GetAllRepairSchedules(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != n {
		t.Fatalf("getAllRepairSchedules: %d schedules, want %d", len(all), n)
	}
}

// autoSchedAssertion is Java's ClusterRepairScheduleAssertion over
// getRepairSchedulesForCluster(cluster.getName()).
type autoSchedAssertion struct {
	t         *testing.T
	f         *autoSchedFixture
	schedules []core.RepairSchedule
}

func (f *autoSchedFixture) assertClusterSchedules(t *testing.T) *autoSchedAssertion {
	t.Helper()
	s, err := f.ctx.Storage.RepairScheduleDao().GetRepairSchedulesForCluster(context.Background(), f.cluster.Name)
	if err != nil {
		t.Fatal(err)
	}
	return &autoSchedAssertion{t: t, f: f, schedules: s}
}

// hasScheduleCount checks the real count (Java's version compares size with itself).
func (a *autoSchedAssertion) hasScheduleCount(n int) *autoSchedAssertion {
	a.t.Helper()
	if len(a.schedules) != n {
		a.t.Fatalf("cluster has %d schedules, want %d", len(a.schedules), n)
	}
	return a
}

func (a *autoSchedAssertion) forKeyspace(keyspace string) core.RepairSchedule {
	a.t.Helper()
	for _, s := range a.schedules {
		unit, err := a.f.ctx.Storage.RepairUnitDao().GetRepairUnit(context.Background(), s.RepairUnitID)
		if err != nil {
			a.t.Fatal(err)
		}
		if unit.KeyspaceName == keyspace {
			return s
		}
	}
	a.t.Fatalf("No repair schedule found for keyspace %s", keyspace)
	return core.RepairSchedule{}
}

func autoSchedAssertSameConfigItems(t *testing.T, s core.RepairSchedule, ctx *AppContext) {
	t.Helper()
	c := ctx.Config
	if s.DaysBetween != c.ScheduleDaysBetween || s.Intensity != c.RepairIntensity ||
		s.SegmentCountPerNode != c.SegmentCountPerNode || s.RepairParallelism != c.RepairParallelism {
		t.Fatalf("schedule %+v does not carry the config's days/intensity/segments/parallelism", s)
	}
}

func autoSchedAssertTime(t *testing.T, what string, got, want time.Time, tolerance time.Duration) {
	t.Helper()
	d := got.Sub(want)
	if d < -tolerance || d > tolerance {
		t.Fatalf("%s = %v, want %v (±%v)", what, got, want, tolerance)
	}
}

func TestClusterRepairScheduler_schedulesRepairForAllKeyspacesInAllClusters(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	// https://github.com/thelastpickle/cassandra-reaper/issues/298
	f.ctx.Config.AutoScheduling.ExcludedKeyspaces = nil
	f.addCluster(t)
	f.stub([]string{"keyspace1", "keyspace3"}, map[string][]string{
		"keyspace1": {"table1"}, "keyspace3": {"table1"}})

	f.scheduleRepairs(t)
	f.assertAllCount(t, 2)

	a := f.assertClusterSchedules(t).hasScheduleCount(2)
	for _, ks := range []string{"keyspace1", "keyspace3"} {
		s := a.forKeyspace(ks)
		autoSchedAssertSameConfigItems(t, s, f.ctx)
		if s.Owner != "auto-scheduling" {
			t.Fatalf("%s owner = %q", ks, s.Owner)
		}
		autoSchedAssertTime(t, ks+" next activation", s.NextActivation, f.timeOfFirstSchedule(), 0)
	}
}

func TestClusterRepairScheduler_removeSchedulesForKeyspaceThatNoLongerExists(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.addOneRepairSchedule(t, "keyspace1", f.twoHoursAgo())
	f.addOneRepairSchedule(t, "keyspace2", f.twoHoursAgo())
	f.stub([]string{"keyspace1"}, nil)

	f.scheduleRepairs(t)
	f.assertAllCount(t, 1)

	s := f.assertClusterSchedules(t).hasScheduleCount(1).forKeyspace("keyspace1")
	autoSchedAssertTime(t, "creation time", s.CreationTime, f.twoHoursAgo(), 10*time.Second)
}

func TestClusterRepairScheduler_addSchedulesForNewKeyspace(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.addOneRepairSchedule(t, "keyspace1", f.twoHoursAgo())
	f.stub([]string{"keyspace1", "keyspace2"}, map[string][]string{
		"keyspace1": {"table1"}, "keyspace2": {"table2"}})

	f.scheduleRepairs(t)
	f.assertAllCount(t, 2)

	a := f.assertClusterSchedules(t).hasScheduleCount(2)
	if got := a.forKeyspace("keyspace1").CreationTime; !got.Equal(f.twoHoursAgo()) {
		t.Fatalf("keyspace1 creation time = %v, want %v", got, f.twoHoursAgo())
	}
	// The schedule builder stamps the wall clock, as Java's DateTime.now().
	autoSchedAssertTime(t, "keyspace2 creation time", a.forKeyspace("keyspace2").CreationTime, time.Now(), 10*time.Second)
}

func TestClusterRepairScheduler_doesNotScheduleRepairForSystemKeyspaces(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.stub([]string{"system", "system_auth", "system_traces", "keyspace2"}, map[string][]string{
		"keyspace2": {"table1"}})

	f.scheduleRepairs(t)
	f.assertAllCount(t, 1)

	f.assertClusterSchedules(t).hasScheduleCount(1).forKeyspace("keyspace2")
}

func TestClusterRepairScheduler_doesNotScheduleRepairWhenKeyspaceHasNoTable(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.stub([]string{"keyspace1"}, nil)

	f.scheduleRepairs(t)
	f.assertAllCount(t, 0)
}

func TestClusterRepairScheduler_spreadsKeyspaceScheduling(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.ctx.Config.AutoScheduling.ScheduleSpreadPeriod = 6 * time.Hour
	f.addCluster(t)
	f.stub([]string{"keyspace1", "keyspace2", "keyspace3", "keyspace4"}, map[string][]string{
		"keyspace1": {"sometable"}, "keyspace2": {"sometable"}, "keyspace4": {"sometable"}})

	f.scheduleRepairs(t)

	a := f.assertClusterSchedules(t).hasScheduleCount(3)
	autoSchedAssertTime(t, "keyspace1", a.forKeyspace("keyspace1").NextActivation, f.timeOfFirstSchedule(), 0)
	autoSchedAssertTime(t, "keyspace2", a.forKeyspace("keyspace2").NextActivation, f.timeOfFirstSchedule().Add(6*time.Hour), 0)
	autoSchedAssertTime(t, "keyspace4", a.forKeyspace("keyspace4").NextActivation, f.timeOfFirstSchedule().Add(12*time.Hour), 0)
}

func TestClusterRepairScheduler_doesNotScheduleRepairWhenClusterExcluded(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.ctx.Config.AutoScheduling.ExcludedClusters = []string{f.cluster.Name}
	f.addCluster(t)

	f.scheduleRepairs(t)

	f.assertAllCount(t, 0)
}

func TestClusterRepairScheduler_scheduleRepairsWhenClusterNotExcluded(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.ctx.Config.AutoScheduling.ExcludedClusters = []string{f.cluster.Name + "-1", f.cluster.Name + "-2"}
	f.addCluster(t)
	f.addOneRepairSchedule(t, "keyspace1", f.twoHoursAgo())
	f.stub([]string{"keyspace1"}, nil)

	f.scheduleRepairs(t)
	f.assertAllCount(t, 1)

	s := f.assertClusterSchedules(t).hasScheduleCount(1).forKeyspace("keyspace1")
	autoSchedAssertTime(t, "creation time", s.CreationTime, f.twoHoursAgo(), 10*time.Second)
}

// Review focus 1: the prefix check lower-cases the name; excludedKeyspaces is case-sensitive.
func TestClusterRepairScheduler_systemPrefixGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.ctx.Config.AutoScheduling.ExcludedKeyspaces = []string{"ks_excluded"}
	f.addCluster(t)
	all := []string{"System_X", "SYSTEMX", "mysystem", "ks_excluded", "KS_EXCLUDED"}
	byKs := map[string][]string{}
	for _, ks := range all {
		byKs[ks] = []string{"t1"}
	}
	f.stub(all, byKs)

	f.scheduleRepairs(t)

	a := f.assertClusterSchedules(t).hasScheduleCount(2)
	a.forKeyspace("mysystem")
	a.forKeyspace("KS_EXCLUDED")
}

// Review focus 2: excluded clusters are compared by symbolic name.
func TestClusterRepairScheduler_excludedClusterSymbolicNameGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	c, err := core.NewClusterBuilder().WithName("mycluster").WithSeedHosts([]string{"127.0.0.1"}).
		WithState(core.ClusterStateActive).Build()
	if err != nil {
		t.Fatal(err)
	}
	f.cluster = c
	f.ctx.Config.AutoScheduling.ExcludedClusters = []string{"My Cluster"}
	f.addCluster(t)
	f.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) {
		t.Error("GetKeyspaces called for an excluded cluster")
		return nil, nil
	}

	f.scheduleRepairs(t)

	f.assertAllCount(t, 0)
}

// Review focus 3: no keyspace is Java's IllegalArgumentException, and nothing is stored.
func TestClusterRepairScheduler_noKeyspaceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.stub([]string{}, nil)

	err := f.scheduler.ScheduleRepairs(context.Background(), f.cluster)

	var iae *IllegalArgumentError
	if !errors.As(err, &iae) || iae.Message != "No keyspace found in cluster "+f.cluster.Name {
		t.Fatalf("err = %v, want IllegalArgumentError \"No keyspace found in cluster %s\"", err, f.cluster.Name)
	}
	f.assertAllCount(t, 0)
}

// Review focus 4: existing schedules are kept and a second pass creates nothing.
func TestClusterRepairScheduler_idempotentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.stub([]string{"keyspace1", "keyspace2"}, map[string][]string{
		"keyspace1": {"table1"}, "keyspace2": {"table2"}})

	f.scheduleRepairs(t)
	first := f.assertClusterSchedules(t).hasScheduleCount(2)
	ids := map[core.UUID]bool{}
	for _, s := range first.schedules {
		ids[s.ID] = true
	}

	f.scheduleRepairs(t)

	second := f.assertClusterSchedules(t).hasScheduleCount(2)
	for _, s := range second.schedules {
		if !ids[s.ID] {
			t.Fatalf("schedule %s was recreated", s.ID)
		}
	}
	f.assertAllCount(t, 2)
}

// The auto-scheduled unit takes the top-level repairThreadCount and
// autoScheduling.subrangeIncrementalRepair from the config. Subrange without incremental still
// stores an incremental unit, since the unit builder ORs the two flags.
//
// Java: ClusterRepairScheduler.createRepairSchedule
func TestClusterRepairScheduler_unitFromConfig(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		threads                    int
		subrange                   bool
		wantIncremental, wantRange bool
	}{
		{"defaults", 1, false, false, false},
		{"configured", 3, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAutoSchedFixture(t)
			f.ctx.Config.RepairThreadCount = tc.threads
			f.ctx.Config.AutoScheduling.Incremental = false
			f.ctx.Config.AutoScheduling.SubrangeIncrementalRepair = tc.subrange
			f.facade.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "4.1.0", nil }
			f.addCluster(t)
			f.stub([]string{"keyspace1"}, map[string][]string{"keyspace1": {"table1"}})

			f.scheduleRepairs(t)
			s := f.assertClusterSchedules(t).hasScheduleCount(1).forKeyspace("keyspace1")
			unit, err := f.ctx.Storage.RepairUnitDao().GetRepairUnit(context.Background(), s.RepairUnitID)
			if err != nil {
				t.Fatal(err)
			}
			if unit.RepairThreadCount != tc.threads || unit.SubrangeIncrementalRepair != tc.wantRange ||
				unit.IncrementalRepair != tc.wantIncremental {
				t.Errorf("unit = %+v, want threads %d, subrange %t, incremental %t",
					unit, tc.threads, tc.wantRange, tc.wantIncremental)
			}
		})
	}
}

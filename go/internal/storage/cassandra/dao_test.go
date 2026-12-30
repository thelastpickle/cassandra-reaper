package cassandra

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/storagetest"
)

// daoTables are the tables that daoSession creates.
var daoTables = []string{"cluster", "repair_unit_v1", "repair_run", "repair_run_by_cluster_v2", "repair_run_by_unit",
	"repair_schedule_v1", "repair_schedule_by_cluster_and_keyspace", "percent_repaired_by_schedule",
	"diagnostic_event_subscription", "leader", "running_reapers", "running_repairs",
	"node_operations"}

// daoSession opens a session on a new keyspace that holds daoTables, and their indexes, as Java's
// script creates them.
func daoSession(t *testing.T) *gocql.Session {
	t.Helper()
	cfg := nodeConfig(t)
	cfg.RequestTimeout = 30 * time.Second // a busy machine takes seconds to create a table
	session, err := NewSession(cfg, SessionOptions{SessionName: "main-test", Keyspace: cassandratest.Keyspace(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	created := 0
	for _, statement := range splitStatements(migrationScript(initScript)) {
		fields := strings.Fields(statement)
		if len(fields) > 7 && fields[1] == "INDEX" && slices.Contains(daoTables, fields[7]) {
			mustExec(t, session, statement)
			continue
		}
		if len(fields) < 6 || fields[0] != "CREATE" || fields[1] != "TABLE" {
			continue
		}
		for _, table := range daoTables {
			if name, _, _ := strings.Cut(fields[5], "("); name == table {
				mustExec(t, session, statement)
				created++
			}
		}
	}
	if created != len(daoTables) {
		t.Fatalf("the script created %d of %q", created, daoTables)
	}
	return session
}

func mustExec(t *testing.T, session *gocql.Session, statement string, values ...any) {
	t.Helper()
	if err := session.Query(statement, values...).Exec(); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func rowCount(t *testing.T, session *gocql.Session, from string) int {
	t.Helper()
	var n int
	if err := session.Query("SELECT count(*) FROM " + from).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// jsonRow is one row, by column, as SELECT JSON gives it.
type jsonRow map[string]any

func parseRow(t *testing.T, text string) jsonRow {
	t.Helper()
	var row jsonRow
	if err := json.Unmarshal([]byte(text), &row); err != nil {
		t.Fatal(err)
	}
	return row
}

func selectRow(t *testing.T, session *gocql.Session, from string, values ...any) jsonRow {
	t.Helper()
	var text string
	if err := session.Query("SELECT JSON * FROM "+from, values...).Scan(&text); err != nil {
		t.Fatalf("%s: %v", from, err)
	}
	return parseRow(t, text)
}

// javaRows are the rows of a testdata/java-dao file, by the text of column.
func javaRows(t *testing.T, file, column string) map[string]jsonRow {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "java-dao", file))
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]jsonRow{}
	for line := range strings.Lines(string(b)) {
		row := parseRow(t, line)
		rows[row[column].(string)] = row
	}
	return rows
}

// fakeSchedules is the schedule DAO of a cluster with one schedule.
type fakeSchedules struct {
	id    core.UUID
	calls []string
}

func (f *fakeSchedules) GetRepairSchedulesForCluster(_ context.Context, clusterName string) ([]core.RepairSchedule, error) {
	f.calls = append(f.calls, "get "+clusterName)
	return []core.RepairSchedule{{ID: f.id}}, nil
}

func (f *fakeSchedules) DeleteRepairSchedule(_ context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	f.calls = append(f.calls, "delete "+id.String())
	return core.RepairSchedule{}, true, nil
}

type daos struct {
	session   *gocql.Session
	clock     *testutil.FakeClock
	schedules *fakeSchedules
	units     *RepairUnitDAO
	clusters  *ClusterDAO
	locks     *ConcurrencyDAO
	segments  *RepairSegmentDAO
	runs      *RepairRunDAO
	stored    *RepairScheduleDAO // schedules are the fake that clusters uses
}

// javaDefaultTimeout is the hangingRepairTimeoutMins of the Java capture.
const javaDefaultTimeout = 45

func newDAOs(t *testing.T) daos {
	t.Helper()
	d := daos{session: daoSession(t), clock: testutil.NewFakeClock(time.Date(2026, 12, 30, 9, 30, 0, 0, time.UTC)),
		schedules: &fakeSchedules{id: core.NewTimeUUID()}}
	d.units = NewRepairUnitDAO(javaDefaultTimeout, d.session)
	d.clusters = NewClusterDAO(d.schedules, d.units, d.session, d.clock)
	d.locks = NewConcurrencyDAO(context.Background(), core.NewTimeUUID(), d.session)
	d.segments = NewRepairSegmentDAO(d.locks, d.session, d.clock)
	d.runs = NewRepairRunDAO(d.units, d.clusters, d.segments, d.session)
	d.stored = NewRepairScheduleDAO(d.units, d.session)
	return d
}

// newDAOBehaviour is a backend without DAOs that behaves as Java's Cassandra storage.
func newDAOBehaviour() storagetest.Backend {
	return storagetest.Backend{Now: time.Now, Behaviour: storagetest.Behaviour{MissingCluster: "no such cluster: ", MissingUnit: "No repair unit exists for ",
		WritesMissingRuns: true, KeepsState: true, DeletesBusyRuns: true, ReturnsDeletedAsStored: true,
		WritesMissingSchedules: true, DropsRunHistory: true,
		DropsNewCoordinator: true, UpdatesHostID: true, WritesMissingSegments: true}}
}

func (d daos) backend() storagetest.Backend {
	b := newDAOBehaviour()
	b.Clusters, b.Units, b.Runs, b.Schedules, b.Segments = d.clusters, d.units, d.runs, d.stored, d.segments
	b.Now, b.ExpireCaches = d.clock.Now, func() { d.clock.Advance(time.Minute) }
	b.LockNodes = func(t *testing.T, runID, segmentID core.UUID, nodes ...string) {
		t.Helper()
		mustLock(t, d.locks, runID, segmentID, nodes...)
	}
	return b
}

func TestSuite(t *testing.T) {
	b := newDAOs(t).backend()
	t.Run("cluster", func(t *testing.T) { storagetest.TestClusterDAO(t, b) })
	t.Run("repair unit", func(t *testing.T) { storagetest.TestRepairUnitDAO(t, b) })
	t.Run("repair run", func(t *testing.T) { storagetest.TestRepairRunDAO(t, b) })
	t.Run("repair segment", func(t *testing.T) { storagetest.TestRepairSegmentDAO(t, b) })
	t.Run("repair schedule", func(t *testing.T) { storagetest.TestRepairScheduleDAO(t, b) })
}

func buildCluster(t *testing.T, b core.ClusterBuilder) core.Cluster {
	t.Helper()
	c, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func javaCluster(name string) core.ClusterBuilder {
	return core.NewClusterBuilder().WithName(name).WithSeedHosts([]string{"10.0.0.2", "10.0.0.1"}).WithState(core.ClusterStateActive).
		WithPartitioner("org.apache.cassandra.dht.Murmur3Partitioner").WithLastContact(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC))
}

// Go writes the rows that Java wrote for the same clusters (DaoRows.java.txt).
func TestClusterDAO_rowsAsJava(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	java := javaRows(t, "cluster.jsonl", "name")
	java["nocontact"]["last_contact"] = "2026-12-30 09:30:00.000Z" // now
	for _, c := range []core.Cluster{
		buildCluster(t, javaCluster("full")),
		buildCluster(t, javaCluster("unknown").WithState(core.ClusterStateUnknown)),
		buildCluster(t, javaCluster("nocontact").WithLastContact(time.Time{})),
	} {
		if _, err := d.clusters.AddCluster(ctx, c); err != nil {
			t.Fatal(err)
		}
		if got := selectRow(t, d.session, "cluster WHERE name = ?", c.Name); !reflect.DeepEqual(got, java[c.Name]) {
			t.Errorf("%s:\ngot  %v\nJava %v", c.Name, got, java[c.Name])
		}
	}

	// Java's row with JMX settings: Go reads it, and an update keeps the settings.
	row := java["mycluster"]
	text, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, d.session, "INSERT INTO cluster JSON ?", string(text))
	c, err := d.clusters.GetCluster(ctx, "mycluster")
	if want := buildCluster(t, javaCluster("mycluster").WithState(core.ClusterStateUnreachable)); err != nil || !reflect.DeepEqual(c, want) {
		t.Fatalf("Java's row reads as %+v, %v; want %+v", c, err, want)
	}
	c.State, row["state"] = core.ClusterStateActive, "ACTIVE"
	if _, err := d.clusters.UpdateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	if got := selectRow(t, d.session, "cluster WHERE name = 'mycluster'"); !reflect.DeepEqual(got, row) {
		t.Errorf("after an update:\ngot  %v\nwant %v", got, row)
	}

	noPartitioner := buildCluster(t, core.NewClusterBuilder().WithName("nopart").WithSeedHosts([]string{"h"}))
	if ok, err := d.clusters.AddCluster(ctx, noPartitioner); ok || err == nil {
		t.Errorf("without a partitioner: %v, %v; want an error, as in Java", ok, err)
	}
}

// The verdicts are Java's (testdata/java-dao/behaviour.txt), but for the NULL last_contact.
func TestClusterDAO_oddRows(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	for _, c := range []struct {
		name, columns, values string
		want                  time.Time
		err                   string
	}{
		{"null columns", "", "", time.Time{}, ""},
		{"null state", ", last_contact", ", 1797206400000", time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), ""},
		{"before 1970", ", last_contact", ", -86400000", time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), ""},
		{"bad state", ", state", ", 'BOGUS'", time.Time{}, "BOGUS"},
	} {
		mustExec(t, d.session, "DELETE FROM cluster WHERE name = 'bare'")
		mustExec(t, d.session, "INSERT INTO cluster(name, seed_hosts"+c.columns+") VALUES ('bare', {'h'}"+c.values+")")
		d.clock.Advance(time.Minute)
		got, err := d.clusters.GetCluster(ctx, "bare")
		_, listErr := d.clusters.GetClusters(ctx)
		if c.err != "" {
			for _, err := range []error{err, listErr} {
				if err == nil || !strings.Contains(err.Error(), c.err) || !strings.Contains(err.Error(), "bare") {
					t.Errorf("%s: err = %v, want the cluster and %q", c.name, err, c.err)
				}
			}
			continue
		}
		want := core.Cluster{Name: "bare", SeedHosts: []string{"h"}, State: core.ClusterStateUnreachable, LastContact: c.want}
		if err != nil || listErr != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, %v, %v; want %+v", c.name, got, err, listErr, want)
		}
	}
	mustExec(t, d.session, "INSERT INTO cluster(name, state) VALUES ('noseeds', 'ACTIVE')")
	if _, err := d.clusters.GetCluster(ctx, "noseeds"); err == nil || !strings.Contains(err.Error(), "noseeds") {
		t.Errorf("no seed hosts: err = %v, want one that names the cluster", err)
	}
}

// Java caches the list for 10 seconds, whatever is written meanwhile.
func TestClusterDAO_listCache(t *testing.T) {
	d := newDAOs(t)
	list := func() int {
		t.Helper()
		clusters, err := d.clusters.GetClusters(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for i := range clusters {
			clusters[i].SeedHosts[0] = "changed by a caller"
		}
		return len(clusters)
	}
	if n := list(); n != 0 {
		t.Fatalf("%d clusters in a new keyspace", n)
	}
	if _, err := d.clusters.AddCluster(context.Background(), buildCluster(t, javaCluster("full"))); err != nil {
		t.Fatal(err)
	}
	d.clock.Advance(10 * time.Second)
	if n := list(); n != 0 {
		t.Errorf("%d clusters after 10 s, want the cached list", n)
	}
	d.clock.Advance(time.Millisecond)
	if n := list(); n != 1 {
		t.Errorf("%d clusters after more than 10 s, want 1", n)
	}
	clusters, err := d.clusters.GetClusters(context.Background())
	if err != nil || clusters[0].SeedHosts[0] != "10.0.0.1" {
		t.Errorf("a caller changed the cached list: %v, %v", clusters, err)
	}

	// A failed read is not cached.
	d.clock.Advance(time.Minute)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for range 2 {
		if got, err := d.clusters.GetClusters(cancelled); err == nil {
			t.Errorf("cancelled: %v, want an error", got)
		}
	}
	if n := list(); n != 1 {
		t.Errorf("%d clusters after a failed read, want 1", n)
	}
}

func TestClusterDAO_deleteDependents(t *testing.T) {
	d := newDAOs(t)
	for _, name := range []string{"full", "other"} {
		if _, err := d.clusters.AddCluster(context.Background(), buildCluster(t, javaCluster(name))); err != nil {
			t.Fatal(err)
		}
		mustExec(t, d.session, "INSERT INTO repair_run_by_cluster_v2(cluster_name, id, repair_run_state) VALUES (?, now(), 'DONE')", name)
		mustExec(t, d.session, "INSERT INTO diagnostic_event_subscription(id, cluster) VALUES (uuid(), ?)", name)
		mustExec(t, d.session, "INSERT INTO diagnostic_event_subscription(id, cluster) VALUES (uuid(), ?)", name)
	}
	if _, err := d.clusters.DeleteCluster(context.Background(), "full"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"get full", "delete " + d.schedules.id.String()}; !reflect.DeepEqual(d.schedules.calls, want) {
		t.Errorf("schedule calls %q, want %q", d.schedules.calls, want)
	}
	for table, want := range map[string]int{"cluster": 1, "repair_run_by_cluster_v2": 1, "diagnostic_event_subscription": 2} {
		if n := rowCount(t, d.session, table); n != want {
			t.Errorf("%d rows left in %s, want %d", n, table, want)
		}
	}
	for from, want := range map[string]int{
		"repair_run_by_cluster_v2 WHERE cluster_name = 'other'":                 1,
		"diagnostic_event_subscription WHERE cluster = 'other' ALLOW FILTERING": 2,
	} {
		if n := rowCount(t, d.session, from); n != want {
			t.Errorf("%d rows of the other cluster left, want %d: %s", n, want, from)
		}
	}
}

func javaUnit() core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().WithClusterName("full").WithKeyspaceName("ks").WithColumnFamilies([]string{"t1", "t2"}).
		WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).WithNodes([]string{"n1", "n2"}).
		WithDatacenters([]string{"dc1"}).WithBlacklistedTables([]string{"bt"}).WithRepairThreadCount(2).WithTimeout(30)
}

func TestRepairUnitDAO_rowsAsJava(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	java := javaRows(t, "repair_unit_v1.jsonl", "keyspace_name")
	for _, b := range []core.RepairUnitBuilder{
		javaUnit(),
		core.NewRepairUnitBuilder().WithClusterName("full").WithKeyspaceName("empty").WithIncrementalRepair(false).
			WithSubrangeIncrementalRepair(true).WithRepairThreadCount(0).WithTimeout(0),
	} {
		u, err := d.units.AddRepairUnit(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		want := java[b.KeyspaceName]
		want["id"] = u.ID.String()
		if got := selectRow(t, d.session, "repair_unit_v1 WHERE id = ?", gocql.UUID(u.ID)); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\ngot  %v\nJava %v", b.KeyspaceName, got, want)
		}
		// Another DAO reads it from the table.
		if got, err := NewRepairUnitDAO(0, d.session).GetRepairUnit(ctx, u.ID); err != nil || !reflect.DeepEqual(got, u) {
			t.Errorf("read back %+v, %v; want %+v", got, err, u)
		}
	}

	id := core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc9f")
	mustExec(t, d.session, "INSERT INTO repair_unit_v1(id, cluster_name, keyspace_name) VALUES (?, 'bare', 'ks')", gocql.UUID(id))
	want := core.RepairUnit{ID: id, ClusterName: "bare", KeyspaceName: "ks", Timeout: javaDefaultTimeout}
	if got, err := d.units.GetRepairUnit(ctx, id); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("NULL columns read as %+v, %v; want %+v", got, err, want)
	}
	if got, ok, err := d.units.FindRepairUnit(ctx, want.With()); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("found %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

func TestRepairUnitDAO_cache(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	added, err := d.units.AddRepairUnit(ctx, javaUnit())
	if err != nil {
		t.Fatal(err)
	}
	want, err := javaUnit().Build(added.ID)
	if err != nil {
		t.Fatal(err)
	}
	added.Nodes[0] = "changed by a caller"
	other := NewRepairUnitDAO(0, d.session) // another instance
	for range 2 {
		for _, dao := range []*RepairUnitDAO{d.units, other} {
			got, err := dao.GetRepairUnit(ctx, want.ID)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, %v; want %+v", got, err, want)
			}
			got.Nodes[0], got.ColumnFamilies[0], got.Datacenters[0], got.BlacklistedTables[0] = "x", "x", "x", "x"
		}
	}
	// As in Java, an instance that has read the unit does not see what another one writes.
	mustExec(t, d.session, "DELETE FROM repair_unit_v1 WHERE id = ?", gocql.UUID(want.ID))
	if got, err := other.GetRepairUnit(ctx, want.ID); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("not from the cache: %+v, %v", got, err)
	}

	// A failed write may have been applied: the next read asks the table.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := other.UpdateRepairUnit(cancelled, want); err == nil {
		t.Fatal("cancelled update succeeded")
	}
	if _, err := other.GetRepairUnit(ctx, want.ID); err == nil || err.Error() != "No repair unit exists for "+want.ID.String() {
		t.Errorf("after a failed write: %v", err)
	}
}

// failingSchedules fails the first or the second call of DeleteCluster.
type failingSchedules struct {
	fakeSchedules
	get, del error
}

func (f *failingSchedules) GetRepairSchedulesForCluster(ctx context.Context, name string) ([]core.RepairSchedule, error) {
	if f.get != nil {
		return nil, f.get
	}
	return f.fakeSchedules.GetRepairSchedulesForCluster(ctx, name)
}

func (f *failingSchedules) DeleteRepairSchedule(context.Context, core.UUID) (core.RepairSchedule, bool, error) {
	return core.RepairSchedule{}, false, f.del
}

// Each step's failure is returned with what failed, and the cluster stays, so that the delete can
// be tried again.
func TestDAO_errors(t *testing.T) {
	d := newDAOs(t)
	ctx := context.Background()
	c := buildCluster(t, javaCluster("full"))
	if _, err := d.clusters.AddCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	u, err := d.units.AddRepairUnit(ctx, javaUnit())
	if err != nil {
		t.Fatal(err)
	}
	want := func(name string, err error, text string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), text) || strings.Contains(err.Error(), "no such cluster") {
			t.Errorf("%s: err = %v, want %q", name, err, text)
		}
	}
	for text, s := range map[string]*failingSchedules{"get failed": {get: storage.NotFoundError{Msg: "get failed"}}, "delete failed": {del: storage.NotFoundError{Msg: "delete failed"}}} {
		_, err := NewClusterDAO(s, d.units, d.session, d.clock).DeleteCluster(ctx, "full")
		want("schedules", err, text)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = d.clusters.AddCluster(cancelled, c)
	want("AddCluster", err, "read cluster full")
	_, err = d.units.AddRepairUnit(cancelled, javaUnit())
	want("AddRepairUnit", err, "write repair unit")
	_, err = NewRepairUnitDAO(0, d.session).GetRepairUnit(cancelled, u.ID)
	want("GetRepairUnit", err, "read repair unit "+u.ID.String())
	_, _, err = d.units.FindRepairUnit(cancelled, javaUnit())
	want("FindRepairUnit", err, "read the repair units")

	// A unit without a cluster name cannot be built.
	mustExec(t, d.session, "INSERT INTO repair_unit_v1(id, keyspace_name) VALUES (50554d6e-29bb-11e5-b345-feff819cdc9f, 'ks')")
	_, err = NewRepairUnitDAO(0, d.session).GetRepairUnit(ctx, core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc9f"))
	want("broken unit", err, "50554d6e-29bb-11e5-b345-feff819cdc9f")
	_, _, err = d.units.FindRepairUnit(ctx, javaUnit().WithClusterName("none"))
	want("broken unit in a search", err, "50554d6e-29bb-11e5-b345-feff819cdc9f")

	// Without its table, each step of the delete fails; from the last step back.
	for _, step := range []struct{ table, text string }{
		{"repair_unit_v1", "read the repair units"},
		{"diagnostic_event_subscription", "delete the event subscriptions of cluster full"},
		{"repair_run_by_cluster_v2", "delete the runs of cluster full"},
	} {
		mustExec(t, d.session, "DROP TABLE "+step.table)
		_, err := d.clusters.DeleteCluster(ctx, "full")
		want(step.table, err, step.text)
	}
	if _, err := d.clusters.GetCluster(ctx, "full"); err != nil {
		t.Errorf("the cluster is gone after failed deletes: %v", err)
	}
	mustExec(t, d.session, "DROP TABLE cluster")
	_, err = d.clusters.GetCluster(ctx, "full")
	want("GetCluster", err, "read cluster full")
	_, err = d.clusters.GetClusters(ctx)
	want("GetClusters", err, "read the clusters")
}

// threeReplicas makes the keyspace of session ask for three replicas. The node is alone, so that it
// refuses every statement that needs a quorum, and names the level.
func threeReplicas(t *testing.T, session *gocql.Session) {
	t.Helper()
	iter := session.Query("SELECT id FROM repair_run LIMIT 1").Iter()
	keyspace := iter.Columns()[0].Keyspace
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, session, "ALTER KEYSPACE "+keyspace+" WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
}

// wantLevel checks that err is the refusal of a statement at level.
func wantLevel(t *testing.T, name string, err error, level gocql.Consistency) {
	t.Helper()
	var unavailable *gocql.RequestErrUnavailable
	if !errors.As(err, &unavailable) || unavailable.Consistency != level {
		t.Errorf("%s: err = %v, want a refusal at %s", name, err, level)
	}
}

package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

const murmur3 = "org.apache.cassandra.dht.Murmur3Partitioner"

// fakeStores records the deleteCluster dependency calls in order.
type fakeStores struct {
	log       []string
	schedules []core.RepairSchedule
	runs      []core.UUID
	onCall    func(call string)
}

func (f *fakeStores) record(call string) {
	f.log = append(f.log, call)
	if f.onCall != nil {
		f.onCall(call)
	}
}

func (f *fakeStores) GetRepairSchedulesForCluster(_ context.Context, clusterName string) ([]core.RepairSchedule, error) {
	f.record("GetRepairSchedulesForCluster " + clusterName)
	return f.schedules, nil
}

func (f *fakeStores) DeleteRepairSchedule(_ context.Context, id core.UUID) (core.RepairSchedule, bool, error) {
	f.record("DeleteRepairSchedule " + id.String())
	return core.RepairSchedule{ID: id}, true, nil
}

func (f *fakeStores) GetRepairRunIDsForCluster(_ context.Context, clusterName string, limit int) ([]core.UUID, error) {
	f.record(fmt.Sprintf("GetRepairRunIDsForCluster %s %d", clusterName, limit))
	return f.runs, nil
}

func (f *fakeStores) DeleteRepairRun(_ context.Context, id core.UUID) (core.RepairRun, bool, error) {
	f.record("DeleteRepairRun " + id.String())
	return core.RepairRun{ID: id}, true, nil
}

func newClusterDAOT(db *DB) (*SQLClusterDAO, *fakeStores) {
	f := &fakeStores{}
	return NewClusterDAO(db, NewRepairUnitDAO(db), f, f), f
}

func buildCluster(t *testing.T, name, partitioner string, state core.ClusterState, lastContact time.Time, seeds ...string) core.Cluster {
	t.Helper()
	b := core.NewClusterBuilder().WithName(name).WithSeedHosts(seeds).WithState(state).WithLastContact(lastContact)
	if partitioner != "" {
		b = b.WithPartitioner(partitioner)
	}
	c, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func activeCluster(t *testing.T, name string, seeds ...string) core.Cluster {
	t.Helper()
	// A real date: LocalDate.MIN does not round-trip (see TestClusterDAO_roundTrip).
	return buildCluster(t, name, murmur3, core.ClusterStateActive, time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), seeds...)
}

func mustAddCluster(t *testing.T, d *SQLClusterDAO, c core.Cluster) {
	t.Helper()
	ok, err := d.AddCluster(context.Background(), c)
	if err != nil || !ok {
		t.Fatalf("AddCluster(%s) = %v, %v", c.Name, ok, err)
	}
}

func mustGetCluster(t *testing.T, d *SQLClusterDAO, name string) core.Cluster {
	t.Helper()
	c, err := d.GetCluster(context.Background(), name)
	if err != nil {
		t.Fatalf("GetCluster(%s): %v", name, err)
	}
	return c
}

// seedJmx stands in for Java's withJmxCredentials: Go does not model JMX credentials.
func seedJmx(t *testing.T, db *DB, name string, user, pass any) {
	t.Helper()
	if _, err := db.SQL.Exec("UPDATE cluster SET jmx_username=?, jmx_password=? WHERE name=?", user, pass, name); err != nil {
		t.Fatal(err)
	}
}

type jmxCols struct {
	Properties, User, Pass sql.NullString
}

func readJmx(t *testing.T, db *DB, name string) jmxCols {
	t.Helper()
	var c jmxCols
	if err := db.SQL.QueryRow("SELECT properties, jmx_username, jmx_password FROM cluster WHERE name=?", name).
		Scan(&c.Properties, &c.User, &c.Pass); err != nil {
		t.Fatal(err)
	}
	return c
}

func wantJmx(t *testing.T, db *DB, name string, user, pass string) {
	t.Helper()
	got := readJmx(t, db, name)
	if !got.User.Valid || got.User.String != user || !got.Pass.Valid || got.Pass.String != pass {
		t.Errorf("jmx columns = %+v, want %q/%q", got, user, pass)
	}
}

func wantNoJmx(t *testing.T, db *DB, name string) {
	t.Helper()
	if got := readJmx(t, db, name); got.User.Valid || got.Pass.Valid {
		t.Errorf("jmx columns = %+v, want NULL", got)
	}
}

func TestMemoryClusterDao_testAddClusterWithJmxCredentials(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		c := activeCluster(t, "test_cluster", "127.0.0.1")
		mustAddCluster(t, d, c)
		seedJmx(t, db, "test_cluster", "jmx_user", "jmx_password")
		mustAddCluster(t, d, c)
		if got := mustGetCluster(t, d, "test_cluster"); !reflect.DeepEqual(got, c) {
			t.Errorf("got %+v, want %+v", got, c)
		}
		wantJmx(t, db, "test_cluster", "jmx_user", "jmx_password")
	})
}

func TestMemoryClusterDao_testAddClusterWithoutJmxCredentials(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		mustAddCluster(t, d, activeCluster(t, "test_cluster_no_creds", "127.0.0.1"))
		mustGetCluster(t, d, "test_cluster_no_creds")
		wantNoJmx(t, db, "test_cluster_no_creds")
	})
}

func TestMemoryClusterDao_testUpdateClusterJmxCredentials(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		c := activeCluster(t, "test_cluster_update", "127.0.0.1")
		mustAddCluster(t, d, c)
		seedJmx(t, db, "test_cluster_update", "new_user", "new_password")
		ok, err := d.UpdateCluster(context.Background(), c)
		if err != nil || !ok {
			t.Fatalf("UpdateCluster = %v, %v", ok, err)
		}
		mustGetCluster(t, d, "test_cluster_update")
		wantJmx(t, db, "test_cluster_update", "new_user", "new_password")
	})
}

func TestMemoryClusterDao_testJmxCredentialsWithSpecialCharacters(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		c := activeCluster(t, "test_cluster_special", "127.0.0.1")
		mustAddCluster(t, d, c)
		seedJmx(t, db, "test_cluster_special", "user@domain.com", "p@ssw0rd!#$%^&*()")
		mustAddCluster(t, d, c)
		mustGetCluster(t, d, "test_cluster_special")
		wantJmx(t, db, "test_cluster_special", "user@domain.com", "p@ssw0rd!#$%^&*()")
	})
}

func TestMemoryClusterDao_testGetAllClustersWithMixedCredentials(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		mustAddCluster(t, d, activeCluster(t, "cluster_with_creds", "127.0.0.1"))
		seedJmx(t, db, "cluster_with_creds", "user1", "pass1")
		mustAddCluster(t, d, activeCluster(t, "cluster_without_creds", "127.0.0.2"))
		all, err := d.GetClusters(context.Background())
		if err != nil || len(all) != 2 {
			t.Fatalf("GetClusters = %d, %v; want 2", len(all), err)
		}
		mustGetCluster(t, d, "cluster_with_creds")
		mustGetCluster(t, d, "cluster_without_creds")
		wantJmx(t, db, "cluster_with_creds", "user1", "pass1")
		wantNoJmx(t, db, "cluster_without_creds")
	})
}

func TestMemoryClusterDao_testDeleteClusterWithJmxCredentials(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d, _ := newClusterDAOT(db)
		c := activeCluster(t, "cluster_to_delete", "127.0.0.1")
		mustAddCluster(t, d, c)
		seedJmx(t, db, "cluster_to_delete", "user", "pass")
		mustGetCluster(t, d, "cluster_to_delete")
		deleted, err := d.DeleteCluster(ctx, "cluster_to_delete")
		if err != nil {
			t.Fatalf("DeleteCluster: %v", err)
		}
		if !reflect.DeepEqual(deleted, c) {
			t.Errorf("deleted = %+v, want %+v", deleted, c)
		}
		if _, err := d.GetCluster(ctx, "cluster_to_delete"); !errors.Is(err, ErrNotFound) {
			t.Errorf("after delete err = %v, want ErrNotFound", err)
		}
	})
}

func TestMemoryClusterDao_testCaseInsensitiveClusterNameRetrieval(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d, _ := newClusterDAOT(db)
		mustAddCluster(t, d, activeCluster(t, "Test_Cluster", "127.0.0.1"))
		mustGetCluster(t, d, "test_cluster")
		mustGetCluster(t, d, "TEST_CLUSTER")

		// Punctuation is dropped by ToSymbolicName on get and delete, as in Java.
		mustAddCluster(t, d, activeCluster(t, "My Cluster!", "127.0.0.1"))
		if got := mustGetCluster(t, d, "My Cluster!"); got.Name != "mycluster" {
			t.Errorf("name = %q, want mycluster", got.Name)
		}
		mustGetCluster(t, d, "MYCLUSTER")
		if _, err := d.DeleteCluster(ctx, "My Cluster!"); err != nil {
			t.Fatal(err)
		}
		if n := countRows(t, db, "SELECT count(*) FROM cluster WHERE name='mycluster'"); n != 0 {
			t.Errorf("mycluster rows = %d after delete", n)
		}
	})
}

func TestMemoryClusterDao_testEmptyJmxUsername(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		c := activeCluster(t, "cluster_empty_username", "127.0.0.1")
		mustAddCluster(t, d, c)
		seedJmx(t, db, "cluster_empty_username", "", "password")
		mustAddCluster(t, d, c)
		mustGetCluster(t, d, "cluster_empty_username")
		wantJmx(t, db, "cluster_empty_username", "", "password")
	})
}

func TestClusterDAO_roundTrip(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		day := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
		c := buildCluster(t, "rt", murmur3, core.ClusterStateActive, day, "10.0.0.2", "10.0.0.1")
		mustAddCluster(t, d, c)
		if got := mustGetCluster(t, d, "rt"); !reflect.DeepEqual(got, c) {
			t.Errorf("got %+v, want %+v", got, c)
		}
		var (
			partitioner, seeds, props, state, ns, user, pass sql.NullString
			lastContact                                      sql.NullInt64
		)
		if err := db.SQL.QueryRow("SELECT partitioner, seed_hosts, properties, state, last_contact, namespace, jmx_username, jmx_password FROM cluster WHERE name='rt'").
			Scan(&partitioner, &seeds, &props, &state, &lastContact, &ns, &user, &pass); err != nil {
			t.Fatal(err)
		}
		if partitioner.String != murmur3 || seeds.String != `["10.0.0.1","10.0.0.2"]` || state.String != "ACTIVE" ||
			lastContact.Int64 != 1797206400000 {
			t.Errorf("row = %v %v %v %v", partitioner, seeds, state, lastContact)
		}
		if !props.Valid || props.String != defaultClusterPropertiesJSON {
			t.Errorf("properties = %v, want %s", props, defaultClusterPropertiesJSON)
		}
		if ns.Valid || user.Valid || pass.Valid {
			t.Errorf("namespace/jmx = %v %v %v, want NULL", ns, user, pass)
		}

		// Zero LastContact is LocalDate.MIN. Java writes MIN.toEpochDay() * 86400000L, which
		// overflows to a positive long, and reads that back as a date in year 169108099. Go
		// writes and reads the same values, so MIN does not round-trip, exactly as in Java.
		np := buildCluster(t, "np", "", core.ClusterStateUnreachable, time.Time{}, "10.0.0.3")
		mustAddCluster(t, d, np)
		got := mustGetCluster(t, d, "np")
		javaRead := time.Unix(5336474011822303232/86400000*86400, 0).UTC()
		if got.Partitioner != "" || !got.LastContact.Equal(javaRead) || got.LastContact.Year() != 169108099 {
			t.Errorf("got %+v, want empty partitioner and LastContact %v", got, javaRead)
		}
		got.LastContact = time.Time{}
		if !reflect.DeepEqual(got, np) {
			t.Errorf("got %+v, want %+v", got, np)
		}
		if err := db.SQL.QueryRow("SELECT partitioner, last_contact FROM cluster WHERE name='np'").Scan(&partitioner, &lastContact); err != nil {
			t.Fatal(err)
		}
		if partitioner.Valid {
			t.Errorf("empty partitioner stored as %q, want NULL", partitioner.String)
		}
		if lastContact.Int64 != 5336474011822303232 {
			t.Errorf("LocalDate.MIN stored as %d, want Java's 5336474011822303232", lastContact.Int64)
		}

		// A NULL or non-positive last_contact reads as LocalDate.MIN (zero), as in Java.
		if _, err := db.SQL.Exec("UPDATE cluster SET last_contact = NULL WHERE name='np'"); err != nil {
			t.Fatal(err)
		}
		if got := mustGetCluster(t, d, "np"); !got.LastContact.IsZero() {
			t.Errorf("NULL last_contact read as %v, want zero", got.LastContact)
		}
	})
}

func TestClusterDAO_updatePreservesJavaJmxColumns(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		const props = `{"jmxPort":7100,"jmxCredentials":{"username":"u","password":"p"}}`
		if _, err := db.SQL.Exec(`INSERT INTO cluster (name, partitioner, seed_hosts, properties, state, last_contact, namespace, jmx_username, jmx_password)
			VALUES ('jc', ?, '["10.0.0.1"]', ?, 'ACTIVE', 0, NULL, 'u', 'p')`, murmur3, props); err != nil {
			t.Fatal(err)
		}
		d, _ := newClusterDAOT(db)
		c := mustGetCluster(t, d, "jc")
		c.State = core.ClusterStateUnreachable
		if ok, err := d.UpdateCluster(context.Background(), c); err != nil || !ok {
			t.Fatalf("UpdateCluster = %v, %v", ok, err)
		}
		got := readJmx(t, db, "jc")
		if got.Properties.String != props || got.User.String != "u" || got.Pass.String != "p" {
			t.Errorf("columns = %+v", got)
		}
		if s := mustGetCluster(t, d, "jc").State; s != core.ClusterStateUnreachable {
			t.Errorf("state = %v", s)
		}
	})
}

func TestClusterDAO_getClustersOrder(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d, _ := newClusterDAOT(db)
		a := activeCluster(t, "a", "10.0.0.1")
		mustAddCluster(t, d, a)
		mustAddCluster(t, d, activeCluster(t, "b", "10.0.0.1"))
		a.State = core.ClusterStateUnreachable
		if _, err := d.UpdateCluster(ctx, a); err != nil {
			t.Fatal(err)
		}
		all, err := d.GetClusters(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, c := range all {
			names = append(names, c.Name)
		}
		if !reflect.DeepEqual(names, []string{"b", "a"}) {
			t.Errorf("order = %v, want [b a]", names)
		}
	})
}

func TestClusterDAO_addClusterAssertions(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d, _ := newClusterDAOT(db)
		unknown := buildCluster(t, "u", "", core.ClusterStateUnknown, time.Time{}, "a")
		if err := d.AddClusterAssertions(ctx, unknown); err == nil || err.Error() != "Cluster should not be persisted with UNKNOWN state" {
			t.Errorf("UNKNOWN: err = %v", err)
		}
		mustAddCluster(t, d, activeCluster(t, "c", "b", "a"))
		err := d.AddClusterAssertions(ctx, activeCluster(t, "c", "c"))
		want := "Trying to add/update cluster using an existing name: c. No nodes overlap between a,b and c"
		if err == nil || err.Error() != want {
			t.Errorf("disjoint: err = %v, want %q", err, want)
		}
		if err := d.AddClusterAssertions(ctx, activeCluster(t, "c", "b", "z")); err != nil {
			t.Errorf("overlapping: %v", err)
		}
		if err := d.AddClusterAssertions(ctx, activeCluster(t, "new", "x")); err != nil {
			t.Errorf("new name: %v", err)
		}
	})
}

func TestClusterDAO_getMissing(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		_, err := d.GetCluster(context.Background(), "nope")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		if err.Error() != "No cluster found with name: nope" {
			t.Errorf("message = %q", err.Error())
		}
	})
}

func insertSubscription(t *testing.T, db *DB, cluster string) {
	t.Helper()
	if _, err := db.SQL.Exec("INSERT INTO diag_event_subscription (id, cluster) VALUES (?, ?)",
		uuidToBlob(core.NewTimeUUID()), cluster); err != nil {
		t.Fatal(err)
	}
}

func TestClusterDAO_deleteClusterOrder(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		d, f := newClusterDAOT(db)
		c := activeCluster(t, "Name", "10.0.0.1")
		mustAddCluster(t, d, c)
		mustAddUnit(t, NewRepairUnitDAO(db), unitBuilder().WithClusterName("name"))
		insertSubscription(t, db, "name")
		insertSubscription(t, db, "other")
		s1, s2, r1, r2 := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
		f.schedules = []core.RepairSchedule{{ID: s1}, {ID: s2}}
		f.runs = []core.UUID{r1, r2}
		// Subscriptions, units and the cluster are deleted only after the runs.
		f.onCall = func(string) {
			if n := countRows(t, db, "SELECT count(*) FROM diag_event_subscription"); n != 2 {
				t.Errorf("subscriptions deleted before runs: %d left", n)
			}
			if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 1 {
				t.Errorf("units deleted before runs: %d left", n)
			}
		}

		deleted, err := d.DeleteCluster(ctx, "Name")
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(deleted, c) {
			t.Errorf("deleted = %+v, want %+v", deleted, c)
		}
		want := []string{
			"GetRepairSchedulesForCluster name",
			"DeleteRepairSchedule " + s1.String(),
			"DeleteRepairSchedule " + s2.String(),
			"GetRepairRunIDsForCluster name 0",
			"DeleteRepairRun " + r1.String(),
			"DeleteRepairRun " + r2.String(),
		}
		if !reflect.DeepEqual(f.log, want) {
			t.Errorf("calls = %q\nwant    %q", f.log, want)
		}
		if n := countRows(t, db, "SELECT count(*) FROM diag_event_subscription WHERE cluster='name'"); n != 0 {
			t.Errorf("own subscriptions left: %d", n)
		}
		if n := countRows(t, db, "SELECT count(*) FROM diag_event_subscription WHERE cluster='other'"); n != 1 {
			t.Errorf("other subscriptions left: %d, want 1", n)
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 0 {
			t.Errorf("units left: %d", n)
		}
		if n := countRows(t, db, "SELECT count(*) FROM cluster"); n != 0 {
			t.Errorf("clusters left: %d", n)
		}
	})
}

func TestClusterDAO_deleteMissingCluster(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, f := newClusterDAOT(db)
		mustAddUnit(t, NewRepairUnitDAO(db), unitBuilder().WithClusterName("nope"))
		insertSubscription(t, db, "nope")
		_, err := d.DeleteCluster(context.Background(), "Nope")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		want := []string{"GetRepairSchedulesForCluster nope", "GetRepairRunIDsForCluster nope 0"}
		if !reflect.DeepEqual(f.log, want) {
			t.Errorf("calls = %q, want %q", f.log, want)
		}
		if n := countRows(t, db, "SELECT count(*) FROM diag_event_subscription"); n != 0 {
			t.Errorf("subscriptions left: %d", n)
		}
		if n := countRows(t, db, "SELECT count(*) FROM repair_unit"); n != 0 {
			t.Errorf("units left: %d", n)
		}
	})
}

// A run left behind makes the unit delete fail on the foreign key, as in Java; the error is
// returned and the cluster row stays.
func TestClusterDAO_deleteClusterRunLeftBehind(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		d, _ := newClusterDAOT(db)
		mustAddCluster(t, d, activeCluster(t, "c", "10.0.0.1"))
		u := mustAddUnit(t, NewRepairUnitDAO(db), unitBuilder().WithClusterName("c"))
		if _, err := db.SQL.Exec(`INSERT INTO repair_run (id, cluster_name, repair_unit_id, state, intensity, segment_count, repair_parallelism, adaptive_schedule)
			VALUES (?, 'c', ?, 'RUNNING', 0.5, 10, 'PARALLEL', 0)`, uuidToBlob(core.NewTimeUUID()), uuidToBlob(u.ID)); err != nil {
			t.Fatal(err)
		}
		if _, err := d.DeleteCluster(context.Background(), "c"); err == nil {
			t.Fatal("DeleteCluster succeeded with a run left behind")
		}
		if n := countRows(t, db, "SELECT count(*) FROM cluster"); n != 1 {
			t.Errorf("clusters = %d, want 1", n)
		}
	})
}

// The real run and schedule DAOs satisfy the interfaces DeleteCluster uses, and deleting a
// cluster removes its schedules, runs (with their segments), units and the cluster row.
func TestClusterDAO_realRunAndScheduleStores(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		units := NewRepairUnitDAO(db)
		runs := NewRepairRunDAO(db, units, NewRepairSegmentDAO(db, fakeLocks{}))
		schedules := NewRepairScheduleDAO(db, units)
		d := NewClusterDAO(db, units, schedules, runs)
		for _, name := range []string{"Gone", "kept"} {
			mustAddCluster(t, d, activeCluster(t, name, "10.0.0.1"))
			u := mustAddUnit(t, units, unitBuilder().WithClusterName(core.ToSymbolicName(name)))
			if _, err := schedules.AddRepairSchedule(ctx, javaSchedule(u.ID, "o")); err != nil {
				t.Fatal(err)
			}
			if _, err := runs.AddRepairRun(ctx, core.NewRepairRunBuilder(core.ToSymbolicName(name), u.ID).
				WithIntensity(0.5).WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).
				WithTables(nil), []core.RepairSegmentBuilder{segmentBuilder(t, u.ID, core.SegmentStateDone)}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := d.DeleteCluster(ctx, "Gone"); err != nil {
			t.Fatal(err)
		}
		for table, q := range map[string]string{
			"repair_schedule": "SELECT COUNT(*) FROM repair_schedule s JOIN repair_unit u ON s.repair_unit_id = u.id WHERE u.cluster_name = ?",
			"repair_run":      "SELECT COUNT(*) FROM repair_run WHERE cluster_name = ?",
			"repair_unit":     "SELECT COUNT(*) FROM repair_unit WHERE cluster_name = ?",
			"cluster":         "SELECT COUNT(*) FROM cluster WHERE name = ?",
		} {
			if n := countRows(t, db, q, "gone"); n != 0 {
				t.Errorf("%s: %d rows left for the deleted cluster", table, n)
			}
			if n := countRows(t, db, q, "kept"); n != 1 {
				t.Errorf("%s: %d rows for the other cluster, want 1", table, n)
			}
		}
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_schedule"); n != 1 {
			t.Errorf("repair_schedule: %d rows, want 1", n)
		}
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_segment"); n != 1 {
			t.Errorf("repair_segment: %d rows, want 1", n)
		}
	})
}

var (
	_ clusterRunStore      = (*SQLRepairRunDAO)(nil)
	_ clusterScheduleStore = (*SQLRepairScheduleDAO)(nil)
)

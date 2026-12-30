package cassandra

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// The ids of LockRows.java.txt.
var (
	instanceA = core.MustParseUUID("00000000-0000-4000-8000-00000000000a")
	instanceB = core.MustParseUUID("00000000-0000-4000-8000-00000000000b")
	lockLead  = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc01")
	lockRun   = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc02")
	lockSeg1  = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc11")
	lockSeg2  = core.MustParseUUID("50554d6e-29bb-11e5-b345-feff819cdc12")
)

// lockVerdicts are the lines of lock-behaviour.txt, by the name of the call.
func lockVerdicts(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "java-dao", "lock-behaviour.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return parseVerdicts(string(b))
}

// lifetime is a TTL as lock-behaviour.txt writes it: rounded up to 30 or 90 seconds.
func lifetime(ttl int) string {
	for _, full := range []int{30, 90} {
		if ttl > full-6 && ttl <= full {
			return fmt.Sprintf("TTL %d", full)
		}
	}
	return fmt.Sprintf("a TTL of %d", ttl)
}

// ownedRows are the rows that query selects: a name, the instance's host and id and more ids, then a TTL.
func ownedRows(t *testing.T, session *gocql.Session, query string) string {
	t.Helper()
	iter := session.Query(query).Iter()
	rows := []string{}
	for {
		m := map[string]any{}
		if !iter.MapScan(m) {
			break
		}
		var row []string
		for _, c := range iter.Columns() {
			switch v := m[c.Name].(type) {
			case int:
				row = append(row, lifetime(v))
			case string:
				if v == "a-host" || v == "b-host" {
					v = "HOST"
				}
				row = append(row, v)
			default:
				row = append(row, fmt.Sprint(v))
			}
		}
		rows = append(rows, "["+strings.Join(row, ", ")+"]")
	}
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}
	return "[" + strings.Join(rows, ", ") + "]"
}

func leadRows(t *testing.T, session *gocql.Session) string {
	t.Helper()
	return ownedRows(t, session, "SELECT leader_id, reaper_instance_host, reaper_instance_id, ttl(reaper_instance_id) FROM leader")
}

func lockRows(t *testing.T, session *gocql.Session, runID core.UUID) string {
	t.Helper()
	return ownedRows(t, session, "SELECT node, reaper_instance_host, reaper_instance_id, segment_id, ttl(segment_id) FROM running_repairs WHERE repair_id = "+runID.String())
}

// twoInstances are the DAOs of two instances on one keyspace.
func twoInstances(t *testing.T, session *gocql.Session) (a, b *ConcurrencyDAO) {
	t.Helper()
	a, b = NewConcurrencyDAO(context.Background(), instanceA, session), NewConcurrencyDAO(context.Background(), instanceB, session)
	a.address, b.address = "a-host", "b-host"
	return a, b
}

// Two instances get the answers, and leave the rows, of Java's (LockRows.java.txt). Where Java throws
// IllegalStateException a lock is not granted: false in Go.
func TestConcurrencyDAO_asJava(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	a, b := twoInstances(t, session)
	verdicts := lockVerdicts(t)
	check := func(name, got string, err error) {
		t.Helper()
		want, ok := verdicts[name]
		if !ok {
			t.Fatalf("Java has no %q", name)
		}
		if strings.HasPrefix(want, "java.lang.IllegalStateException") {
			want, got = "false", strings.SplitN(got, " ", 2)[0]
		}
		if err != nil || got != want {
			t.Errorf("%s:\ngot  %s, %v\nJava %s", name, got, err, want)
		}
	}
	lead := func(name string, rows bool, f func() (bool, error)) {
		t.Helper()
		ok, err := f()
		got := fmt.Sprint(ok)
		if rows {
			got += " " + leadRows(t, session)
		}
		check(name, got, err)
	}
	lead("a takes the lead", true, func() (bool, error) { return a.TakeLead(ctx, lockLead) })
	lead("a takes the lead again", false, func() (bool, error) { return a.TakeLead(ctx, lockLead) })
	lead("b takes the lead", false, func() (bool, error) { return b.TakeLead(ctx, lockLead) })
	lead("b renews the lead", false, func() (bool, error) { return b.RenewLead(ctx, lockLead) })
	lead("a renews the lead for 30 s", true, func() (bool, error) { return a.RenewLeadTTL(ctx, lockLead, 30*time.Second) })
	lead("a renews the lead", true, func() (bool, error) { return a.RenewLead(ctx, lockLead) })
	err := b.ReleaseLead(ctx, lockLead)
	check("b releases the lead", leadRows(t, session), err)
	leaders, err := a.GetLeaders(ctx)
	check("leaders", fmt.Sprint(leaders), err)
	err = a.ReleaseLead(ctx, lockLead)
	check("a releases the lead", leadRows(t, session), err)
	err = a.ReleaseLead(ctx, lockLead)
	check("a releases the lead again", leadRows(t, session), err)
	lead("a renews a lead that is gone", true, func() (bool, error) { return a.RenewLead(ctx, lockLead) })

	locks := func(name string, d *ConcurrencyDAO, f func(*ConcurrencyDAO, context.Context, core.UUID, core.UUID, []string) (bool, error),
		runID, segmentID core.UUID, rows bool, nodes ...string) {
		t.Helper()
		ok, err := f(d, ctx, runID, segmentID, nodes)
		got := fmt.Sprint(ok)
		if rows {
			got += " " + lockRows(t, session, runID)
		}
		check(name, got, err)
	}
	lock, renew, release := (*ConcurrencyDAO).LockRunningRepairsForNodes, (*ConcurrencyDAO).RenewRunningRepairsForNodes, (*ConcurrencyDAO).ReleaseRunningRepairsForNodes
	locks("a locks n1 n2", a, lock, lockRun, lockSeg1, true, "n1", "n2")
	locks("a locks n1 n2 again", a, lock, lockRun, lockSeg1, false, "n1", "n2")
	locks("a locks n2 n3 for another segment", a, lock, lockRun, lockSeg2, true, "n2", "n3")
	locks("b locks n2 n3", b, lock, lockRun, lockSeg2, true, "n2", "n3")
	locks("b locks n3", b, lock, lockRun, lockSeg2, true, "n3")
	locks("b locks n1 for another run", b, lock, lockLead, lockSeg2, true, "n1")
	locks("a renews n1 n2", a, renew, lockRun, lockSeg1, true, "n1", "n2")
	locks("a renews n1 for another segment", a, renew, lockRun, lockSeg2, true, "n1")
	locks("a renews n1 n3", a, renew, lockRun, lockSeg1, true, "n1", "n3")
	locks("a renews n1 n9", a, renew, lockRun, lockSeg1, true, "n1", "n9")
	spaced := func(v any) string { return strings.ReplaceAll(fmt.Sprint(v), " ", ", ") }
	nodes, err := a.GetLockedNodesForRun(ctx, lockRun)
	check("locked nodes", spaced(nodes), err)
	segments, err := a.GetLockedSegmentsForRun(ctx, lockRun)
	slices.SortFunc(segments, func(x, y core.UUID) int { return strings.Compare(x.String(), y.String()) })
	check("locked segments", spaced(segments), err)
	locks("b releases n1 n2", b, release, lockRun, lockSeg1, true, "n1", "n2")
	locks("a releases n1 n2", a, release, lockRun, lockSeg1, true, "n1", "n2")
	locks("a releases n1 n2 again", a, release, lockRun, lockSeg1, false, "n1", "n2")
	nodes, err = a.GetLockedNodesForRun(ctx, lockRun)
	check("locked nodes after the release", spaced(nodes), err)
	nodes, err = a.GetLockedNodesForRun(ctx, lockSeg1)
	check("locked nodes of no run", spaced(nodes), err)

	mustExec(t, session, "INSERT INTO running_repairs(repair_id, node) VALUES (?, 'n1')", gocql.UUID(lockSeg1))
	nodes, err = a.GetLockedNodesForRun(ctx, lockSeg1)
	segments, segErr := a.GetLockedSegmentsForRun(ctx, lockSeg1)
	ok, lockErr := b.LockRunningRepairsForNodes(ctx, lockSeg1, lockSeg2, []string{"n1"})
	check("a row without an instance", fmt.Sprintf("%v %v lock %v", nodes, segments, ok), errors.Join(err, segErr, lockErr))
	locks("lock no node", a, lock, lockRun, lockSeg1, false)
	locks("renew no node", a, renew, lockRun, lockSeg1, false)
	locks("release no node", a, release, lockRun, lockSeg1, false)

	reapers := func(name string) {
		t.Helper()
		ids, err := a.GetRunningReapers(ctx)
		slices.SortFunc(ids, func(x, y core.UUID) int { return strings.Compare(x.String(), y.String()) })
		n, countErr := a.CountRunningReapers(ctx)
		check(name, spaced(ids)+" "+fmt.Sprint(n), errors.Join(err, countErr))
	}
	reapers("reapers, none")
	for _, d := range []*ConcurrencyDAO{a, b, a} {
		if err := d.SaveHeartbeat(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reapers("reapers, two")
}

// A refused lock changes nothing, not even on the nodes that were free.
func TestConcurrencyDAO_allNodesOrNone(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	a, b := twoInstances(t, session)
	mustLock(t, a, lockRun, lockSeg1, "n2")
	before := lockRows(t, session, lockRun)
	if ok, err := b.LockRunningRepairsForNodes(ctx, lockRun, lockSeg2, []string{"n1", "n2", "n3"}); err != nil || ok {
		t.Errorf("locked = %v, %v; want false", ok, err)
	}
	if after := lockRows(t, session, lockRun); after != before {
		t.Errorf("locks %s, want %s", after, before)
	}
	for range 10 {
		runID := core.NewTimeUUID()
		var (
			wg   sync.WaitGroup
			won  [2]bool
			errs [2]error
		)
		start := make(chan struct{})
		for i, d := range []*ConcurrencyDAO{a, b} {
			wg.Go(func() {
				<-start
				won[i], errs[i] = d.LockRunningRepairsForNodes(ctx, runID, lockSeg1, [][]string{{"n1", "n2"}, {"n2", "n3"}}[i])
			})
		}
		close(start)
		wg.Wait()
		nodes, err := a.GetLockedNodesForRun(ctx, runID)
		if err = errors.Join(err, errs[0], errs[1]); err != nil {
			t.Fatal(err)
		}
		want := []string{"n1", "n2"}
		if won[1] {
			want = []string{"n2", "n3"}
		}
		if won[0] == won[1] || !reflect.DeepEqual(nodes, want) {
			t.Errorf("winners %v, locked %v", won, nodes)
		}
	}
}

func mustLock(t *testing.T, d *ConcurrencyDAO, runID, segmentID core.UUID, nodes ...string) {
	t.Helper()
	if ok, err := d.LockRunningRepairsForNodes(context.Background(), runID, segmentID, nodes); err != nil || !ok {
		t.Fatalf("LockRunningRepairsForNodes(%v) = %v, %v", nodes, ok, err)
	}
}

// The lead and the locks of an instance that died pass to another one, and it is no longer counted.
func TestConcurrencyDAO_expiry(t *testing.T) {
	session := daoSession(t)
	mustExec(t, session, "ALTER TABLE running_reapers WITH default_time_to_live = 2")
	ctx := context.Background()
	a, b := twoInstances(t, session)
	a.leadTTL = 2 * time.Second
	other := core.NewTimeUUID()
	if err := a.SaveHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	mustLock(t, a, lockRun, lockSeg1, "n1")
	if ok, err := a.TakeLead(ctx, lockLead); err != nil || !ok {
		t.Fatalf("TakeLead = %v, %v", ok, err)
	}
	if ok, err := a.TakeLeadTTL(ctx, other, 1500*time.Millisecond); err != nil || !ok { // rounded up
		t.Fatalf("TakeLeadTTL = %v, %v", ok, err)
	}
	for name, take := range map[string]func() (bool, error){
		"lead":              func() (bool, error) { return b.TakeLead(ctx, lockLead) },
		"lead with its TTL": func() (bool, error) { return b.TakeLead(ctx, other) },
		"lock":              func() (bool, error) { return b.LockRunningRepairsForNodes(ctx, lockRun, lockSeg2, []string{"n1"}) },
		"heartbeat":         func() (bool, error) { ids, err := b.GetRunningReapers(ctx); return len(ids) == 0, err },
	} {
		deadline := time.Now().Add(20 * time.Second)
		for {
			ok, err := take()
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: still held", name)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// A TTL of 0 would never end.
func TestConcurrencyDAO_noEndlessLead(t *testing.T) {
	d := NewConcurrencyDAO(context.Background(), instanceA, nil)
	for _, ttl := range []time.Duration{0, -time.Second} {
		if ok, err := d.TakeLeadTTL(context.Background(), lockLead, ttl); err == nil || ok {
			t.Errorf("TakeLeadTTL(%s) = %v, %v; want an error", ttl, ok, err)
		}
		if ok, err := d.RenewLeadTTL(context.Background(), lockLead, ttl); err == nil || ok {
			t.Errorf("RenewLeadTTL(%s) = %v, %v; want an error", ttl, ok, err)
		}
	}
}

func TestConcurrencyDAO_heartbeat(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	a, b := twoInstances(t, session)
	for _, d := range []*ConcurrencyDAO{a, b} {
		if err := d.SaveHeartbeat(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var (
		host string
		last time.Time
		ttl  int
	)
	if err := session.Query("SELECT reaper_instance_host, last_heartbeat, ttl(last_heartbeat) FROM running_reapers WHERE reaper_instance_id = ?", gocql.UUID(instanceA)).
		Scan(&host, &last, &ttl); err != nil {
		t.Fatal(err)
	}
	if host != "a-host" || time.Since(last).Abs() > time.Minute || ttl < 150 || ttl > 180 {
		t.Errorf("heartbeat of %s at %s, for %d s", host, last, ttl)
	}
	if err := a.DeleteHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := b.GetRunningReapers(ctx); err != nil || !reflect.DeepEqual(got, []core.UUID{instanceB}) {
		t.Errorf("GetRunningReapers = %v, %v; want b", got, err)
	}
}

func TestReaperAddress(t *testing.T) {
	log := captureLog(t)
	found := reaperAddress(context.Background(), func(context.Context) (string, error) { return "10.0.0.7", nil })
	if found != "10.0.0.7" || log.Len() != 0 {
		t.Errorf("address %s, logged %q", found, log.String())
	}
	missing := reaperAddress(context.Background(), func(context.Context) (string, error) { return "", errors.New("no such host") })
	if missing != "127.0.0.1" || !strings.Contains(log.String(), "WARN") || !strings.Contains(log.String(), "Cannot get instance address") {
		t.Errorf("address %s, logged %q", missing, log.String())
	}
	if d := NewConcurrencyDAO(context.Background(), instanceA, nil); d.address == "" {
		t.Error("an instance without an address")
	}
}

func TestConcurrencyDAO_logs(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	a, b := twoInstances(t, session)
	mustLock(t, a, lockRun, lockSeg1, "n1", "n2")
	if ok, err := a.TakeLead(ctx, lockLead); err != nil || !ok {
		t.Fatalf("TakeLead = %v, %v", ok, err)
	}
	log := captureLog(t)
	lead := lockLead.String()
	for _, c := range []struct {
		name  string
		call  func() error
		want  []string
		never string
	}{
		{"refused lock", func() error {
			_, err := b.LockRunningRepairsForNodes(ctx, lockRun, lockSeg2, []string{"n1", "n2"})
			return err
		}, []string{
			"Failed taking/renewing lock for repair " + lockRun.String() + " and segment " + lockSeg2.String(),
			"node n1 is locked by unknown/" + instanceA.String() + " for segment unknown", // as Java: Cassandra returns the condition only
			"node n2 is locked by unknown/" + instanceA.String() + " for segment unknown", // as Java: Cassandra returns the condition only
		}, "ERROR"},
		{"granted lock", func() error {
			_, err := b.LockRunningRepairsForNodes(ctx, lockRun, lockSeg2, []string{"n3"})
			return err
		}, nil, "Failed"},
		{"refused lead", func() error { _, err := b.TakeLead(ctx, lockLead); return err }, []string{"Could not take lead on segment " + lead}, "Took"},
		{"refused renewal", func() error { _, err := b.RenewLead(ctx, lockLead); return err }, []string{"ERROR", "Failed to renew lead on segment " + lead}, "Renewed"},
		{"renewal", func() error { _, err := a.RenewLead(ctx, lockLead); return err }, []string{"Renewed lead on segment " + lead}, "ERROR"},
		{"refused release", func() error { return b.ReleaseLead(ctx, lockLead) }, []string{"ERROR", "Could not release lead on segment " + lead}, "Released"},
		{"release", func() error { return a.ReleaseLead(ctx, lockLead) }, []string{
			"Trying to release lead on segment " + lead + " for instance " + instanceA.String(), "Released lead on segment " + lead}, "ERROR"},
		{"lead", func() error { _, err := b.TakeLead(ctx, lockLead); return err }, []string{"Took lead on segment " + lead}, "Could not"},
	} {
		log.Reset()
		if err := c.call(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		text := log.String()
		for _, want := range c.want {
			if !strings.Contains(text, want) {
				t.Errorf("%s: logged %q, want %q", c.name, text, want)
			}
		}
		if strings.Contains(text, c.never) {
			t.Errorf("%s: logged %q", c.name, text)
		}
	}
}

func TestConcurrencyDAO_errors(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	d, _ := twoInstances(t, session)
	threeReplicas(t, session)
	_, err := d.GetLockedNodesForRun(ctx, lockRun)
	wantLevel(t, "GetLockedNodesForRun", err, gocql.Quorum)
	_, err = d.LockRunningRepairsForNodes(ctx, lockRun, lockSeg1, []string{"n1"})
	wantLevel(t, "LockRunningRepairsForNodes", err, gocql.Quorum)
	if _, err := d.GetLeaders(ctx); err != nil {
		t.Errorf("GetLeaders at LOCAL_ONE: %v", err)
	}
	if err := d.SaveHeartbeat(ctx); err != nil {
		t.Errorf("SaveHeartbeat at LOCAL_ONE: %v", err)
	}

	for _, table := range []string{"leader", "running_reapers", "running_repairs"} {
		mustExec(t, session, "DROP TABLE "+table)
	}
	lead, run := lockLead.String(), lockRun.String()
	for _, c := range []struct {
		name string
		call func() error
		text string
	}{
		{"TakeLead", func() error { _, err := d.TakeLead(ctx, lockLead); return err }, "take the lead " + lead},
		{"RenewLead", func() error { _, err := d.RenewLead(ctx, lockLead); return err }, "renew the lead " + lead},
		{"ReleaseLead", func() error { return d.ReleaseLead(ctx, lockLead) }, "release the lead " + lead},
		{"GetLeaders", func() error { _, err := d.GetLeaders(ctx); return err }, "read the leaders"},
		{"SaveHeartbeat", func() error { return d.SaveHeartbeat(ctx) }, "save the heartbeat"},
		{"DeleteHeartbeat", func() error { return d.DeleteHeartbeat(ctx) }, "delete the heartbeat"},
		{"GetRunningReapers", func() error { _, err := d.GetRunningReapers(ctx); return err }, "read the running reapers"},
		{"CountRunningReapers", func() error { _, err := d.CountRunningReapers(ctx); return err }, "read the running reapers"},
		{"Lock", func() error {
			_, err := d.LockRunningRepairsForNodes(ctx, lockRun, lockSeg1, []string{"n1"})
			return err
		}, "of repair run " + run},
		{"GetLockedNodesForRun", func() error { _, err := d.GetLockedNodesForRun(ctx, lockRun); return err }, "read the locks of repair run " + run},
		{"GetLockedSegmentsForRun", func() error { _, err := d.GetLockedSegmentsForRun(ctx, lockRun); return err }, "read the locks of repair run " + run},
	} {
		if err := c.call(); err == nil || !strings.Contains(err.Error(), c.text) {
			t.Errorf("%s: err = %v, want %q", c.name, err, c.text)
		}
	}
}

package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

const notReady = "Storage is not ready yet, trying again to connect shortly..."

// cassandraEnviron is Docker mode on Cassandra storage, keyspace on the test node.
func cassandraEnviron(t *testing.T, keyspace string) []string {
	t.Helper()
	host, port, err := net.SplitHostPort(cassandratest.Addr(t))
	if err != nil {
		t.Fatal(err)
	}
	return append([]string{"REAPER_STORAGE_TYPE=cassandra", `REAPER_CASS_CONTACT_POINTS=[{"host": "` + host + `", "port": ` + port + `}]`,
		"REAPER_CASS_LOCAL_DC=dc1", "REAPER_CASS_KEYSPACE=" + keyspace}, validEnviron(t)...)
}

// A server on Cassandra storage creates the schema, and the next one finds what it stored; one is
// configured by a file, the other by the environment.
func TestServer_cassandraStorage(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	first := startServerFile(t, cassandraConfigFile(t, keyspace), nil)
	if log := first.out.String(); !strings.Contains(log, "initializing storage of type: cassandra") || !strings.Contains(log, "Migrated keyspace "+keyspace+" to version 34") ||
		strings.Contains(log, "SQLite") {
		t.Errorf("not started on Cassandra: %s", log)
	}
	if code, body, _ := do(t, "GET", first.admin+"/healthcheck", nil); code != 200 {
		t.Errorf("GET /healthcheck = %d %s, want 200", code, body)
	}
	if code, body, _ := do(t, "POST", first.app+"/cluster?seedHost="+seed, nil); code != 201 {
		t.Fatalf("POST /cluster = %d %s, want 201", code, body)
	}
	reapers := func() (n int) {
		t.Helper()
		if err := cassandratest.Session(t).Query("SELECT count(*) FROM " + keyspace + ".running_reapers").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	waitUntil(t, "the heartbeat", func() bool { return reapers() == 1 })
	if code := first.stop(t, 10*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if log := first.out.String(); !strings.Contains(log, "removing this instance from running reapers") || strings.Contains(log, "ERROR") {
		t.Errorf("not stopped cleanly: %s", log)
	}

	if n := reapers(); n != 0 {
		t.Errorf("%d running reapers after the stop, want 0", n)
	}

	second := startServer(t, cassandraEnviron(t, keyspace))
	if code, body, _ := do(t, "GET", second.app+"/cluster", nil); code != 200 || body != `["testcluster"]` {
		t.Errorf("GET /cluster after the restart = %d %s", code, body)
	}
}

// SIDECAR is distributed from the start, so its first beat stores the nodes' compactions; EACH only
// becomes so when it sees a second instance.
func TestServer_cassandraDistributed(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	stored := func(mode string) int {
		t.Helper()
		path := rewriteFile(t, cassandraConfigFile(t, keyspace), "datacenterAvailability: ALL", "datacenterAvailability: "+mode)
		s := startServerFile(t, path, nil)
		if code, body, _ := do(t, "PUT", s.app+"/cluster/testcluster?seedHost="+seed, nil); code != 201 && code != 204 {
			t.Fatalf("PUT /cluster = %d %s, want 201 or 204", code, body)
		}
		s.stop(t, 10*time.Second)
		s = startServerFile(t, path, nil) // the first beat finds the cluster
		s.stop(t, 10*time.Second)         // and is waited for
		var n int
		if err := cassandratest.Session(t).Query("SELECT count(*) FROM " + keyspace + ".node_operations").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := stored("EACH"); n != 0 {
		t.Errorf("EACH, alone: %d operations stored, want 0", n)
	}
	if n := stored("SIDECAR"); n == 0 {
		t.Error("SIDECAR: no operations stored")
	}
}

// A heartbeat that fails is logged, and the server goes on.
//
// Java: ReaperApplication.scheduleHeartbeat
func TestServer_cassandraHeartbeatFails(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	path := cassandraConfigFile(t, keyspace)
	if code := startServerFile(t, path, nil).stop(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if err := cassandratest.Session(t).Query("DROP TABLE " + keyspace + ".running_reapers").Exec(); err != nil {
		t.Fatal(err)
	}
	s := startServerFile(t, path, nil)
	waitForLog(t, s.out, "Couldn't heartbeat", 1)
	if code, body, _ := do(t, "GET", s.app+"/cluster", nil); code != 200 {
		t.Errorf("GET /cluster = %d %s, want 200", code, body)
	}
}

// A distributed instance resumes the runs again and again, and logs a failure; one that is alone
// only looks for segments that lost their lead.
//
// Java: ReaperApplication.scheduleRepairManager
func TestServer_cassandraResumesRuns(t *testing.T) {
	const failed, orphansFailed = "Couldn't resume running repair runs", "Couldn't abort the segments that lost their lead"
	start := func(keyspace, mode string, period time.Duration) *started {
		path := rewriteFile(t, cassandraConfigFile(t, keyspace), "datacenterAvailability: ALL", "datacenterAvailability: "+mode)
		return startServerDeps(t, path, nil, appDeps{resumePeriod: period})
	}
	// breakRuns makes resuming fail: with a cluster to look for runs of, and without their table.
	breakRuns := func(s *started, keyspace string) {
		if code, body, _ := do(t, "PUT", s.app+"/cluster/testcluster?seedHost="+seed, nil); code != 201 {
			t.Fatalf("PUT /cluster = %d %s, want 201", code, body)
		}
		if log := s.out.String(); strings.Contains(log, failed) || strings.Contains(log, orphansFailed) {
			t.Errorf("resuming fails: %s", s.out)
		}
		if err := cassandratest.Session(t).Query("DROP TABLE " + keyspace + ".repair_run_by_cluster_v2").Exec(); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("distributed", func(t *testing.T) {
		keyspace := cassandratest.Keyspace(t)
		sidecar := start(keyspace, "SIDECAR", 50*time.Millisecond) // distributed from the start
		each := start(keyspace, "EACH", 0)                         // Java's 10 s; distributed as it finds SIDECAR's heartbeat
		breakRuns(sidecar, keyspace)
		waitForLog(t, sidecar.out, failed, 5)
		if n := strings.Count(each.out.String(), failed); n > 1 {
			t.Errorf("resumed %d times within a moment, want once in 10 s", n)
		}
		waitForLog(t, each.out, failed, 1)
	})
	t.Run("alone", func(t *testing.T) {
		keyspace := cassandratest.Keyspace(t)
		each := start(keyspace, "EACH", 10*time.Millisecond)
		breakRuns(each, keyspace)
		time.Sleep(500 * time.Millisecond)
		if strings.Contains(each.out.String(), failed) {
			t.Error("an instance that is alone resumes the runs")
		}
		waitForLog(t, each.out, orphansFailed, 2) // it looks for them, though
	})
}

// waitUntil waits until cond holds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// waitForLog waits until the log holds text n times.
func waitForLog(t *testing.T, out *syncBuffer, text string, n int) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); strings.Count(out.String(), text) < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("log lacks %q %d times: %s", text, n, out)
		}
	}
}

// Java: ReaperApplication.tryInitializeStorage gives up after the 61st failure.
func TestServer_cassandraUnreachable(t *testing.T) {
	path := configFile(t, "cassandra:\n  type: basic\n  sessionKeyspaceName: reaper_db\n  contactPoints: [{host: 127.0.0.1, port: "+
		freePortText(t)+"}]\n  loadBalancingPolicy: {type: default, localDataCenter: dc1}\n")
	rewriteFile(t, path, "storageType: memory", "storageType: cassandra")
	var out, errOut syncBuffer
	if code := runServer(context.Background(), path, nil, &out, &errOut, appDeps{factory: fakeCluster(), storageRetry: time.Millisecond}); code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	log := out.String()
	if n := strings.Count(log, notReady); n != 61 {
		t.Errorf("%d failures logged, want 61", n)
	}
	if !strings.Contains(log, "cannot connect to Cassandra at 127.0.0.1:") || !strings.Contains(log, "Too many failures when trying to connect storage. Exiting :'(") {
		t.Errorf("log: %s", log)
	}

	// The wait is 10 s by default, and the end of ctx, on SIGTERM, ends it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var waiting syncBuffer
	done := make(chan int, 1)
	go func() {
		done <- runServer(ctx, path, nil, &waiting, &errOut, appDeps{factory: fakeCluster()})
	}()
	waitForLog(t, &waiting, notReady, 1)
	time.Sleep(500 * time.Millisecond)
	if n := strings.Count(waiting.String(), notReady); n != 1 {
		t.Errorf("%d attempts in half a second", n)
	}
	cancel()
	select {
	case code := <-done:
		if code != 1 {
			t.Errorf("exit code = %d, want 1", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting for the storage")
	}
}

func freePortText(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(l.Addr().String())
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

// Reaper starts once its keyspace is there, as Java's does.
func TestServer_cassandraKeyspaceComesLater(t *testing.T) {
	keyspace, session := cassandratest.Keyspace(t), cassandratest.Session(t)
	if err := session.Query("DROP KEYSPACE " + keyspace).Exec(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out, errOut syncBuffer
	ready, done := make(chan struct{}), make(chan int, 1)
	path := cassandraConfigFile(t, keyspace)
	go func() {
		done <- runServer(ctx, path, nil, &out, &errOut, appDeps{factory: fakeCluster(), storageRetry: 100 * time.Millisecond,
			ready: func(net.Addr, net.Addr) { close(ready) }})
	}()
	waitForLog(t, &out, "Invalid keyspace "+keyspace, 2)
	if err := session.Query("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}").Exec(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		t.Fatalf("not ready: %s", out.String())
	}
	cancel()
	if code := <-done; code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
}

// What another attempt cannot change is refused at once: a schema that is not Go's, TLS stores that
// cannot be read.
func TestServer_cassandraRefusedAtOnce(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	schemaAt33(t, keyspace)
	ssl := rewriteFile(t, cassandraConfigFile(t, keyspace), "cassandra:\n", "cassandra:\n  ssl: {type: jdk}\n")
	for _, c := range []struct {
		path, want string
		env        []string
	}{
		{cassandraConfigFile(t, keyspace), "is at schema version 33; upgrade it with Java Reaper first", nil},
		{ssl, "missing.jks", []string{"JAVA_OPTS=-Djavax.net.ssl.trustStore=/missing.jks -Djavax.net.ssl.trustStorePassword=x"}},
	} {
		var out, errOut syncBuffer
		code := runServer(context.Background(), c.path, c.env, &out, &errOut, appDeps{factory: fakeCluster(), storageRetry: time.Hour})
		if log := out.String(); code != 1 || !strings.Contains(log, c.want) || strings.Contains(log, notReady) {
			t.Errorf("exit code = %d, want 1, and %q: %s", code, c.want, log)
		}
	}
}

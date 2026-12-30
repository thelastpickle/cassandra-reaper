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
	if code := first.stop(t, 10*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if log := first.out.String(); !strings.Contains(log, "removing this instance from running reapers") || strings.Contains(log, "ERROR") {
		t.Errorf("not stopped cleanly: %s", log)
	}

	second := startServer(t, cassandraEnviron(t, keyspace))
	if code, body, _ := do(t, "GET", second.app+"/cluster", nil); code != 200 || body != `["testcluster"]` {
		t.Errorf("GET /cluster after the restart = %d %s", code, body)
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

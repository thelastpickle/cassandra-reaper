package cassandratest

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

var keyspaceName = regexp.MustCompile(`^reaper_test_[0-9a-f]{16}$`)

func keyspaces(t *testing.T) map[string]bool {
	t.Helper()
	iter := Session(t).Query(`SELECT keyspace_name FROM system_schema.keyspaces`).Iter()
	names := map[string]bool{}
	var name string
	for iter.Scan(&name) {
		names[name] = true
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("list keyspaces: %v", err)
	}
	return names
}

func TestKeyspace_twoTestsTwoKeyspaces(t *testing.T) {
	Addr(t)
	got := make(chan string, 2)
	t.Run("group", func(t *testing.T) {
		for _, name := range []string{"first", "second"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				got <- Keyspace(t)
			})
		}
	})
	close(got)
	var names []string
	for name := range got {
		names = append(names, name)
	}
	if len(names) != 2 {
		t.Fatalf("got %d keyspace names, want 2: %v", len(names), names)
	}
	if names[0] == names[1] {
		t.Errorf("both tests got keyspace %q", names[0])
	}
	existing := keyspaces(t)
	for _, name := range names {
		if !keyspaceName.MatchString(name) {
			t.Errorf("keyspace name %q does not match %s", name, keyspaceName)
		}
		if existing[name] {
			t.Errorf("keyspace %q still exists after its test's cleanup", name)
		}
	}
}

func TestKeyspace_existsDuringTest(t *testing.T) {
	name := Keyspace(t)
	var replication map[string]string
	err := Session(t).Query(
		`SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = ?`, name,
	).Scan(&replication)
	if err != nil {
		t.Fatalf("read keyspace %q: %v", name, err)
	}
	want := map[string]string{
		"class":              "org.apache.cassandra.locator.SimpleStrategy",
		"replication_factor": "1",
	}
	if len(replication) != len(want) {
		t.Fatalf("replication = %v, want %v", replication, want)
	}
	for k, v := range want {
		if replication[k] != v {
			t.Errorf("replication[%q] = %q, want %q", k, replication[k], v)
		}
	}
}

func TestSession_queries(t *testing.T) {
	var version string
	if err := Session(t).Query(`SELECT release_version FROM system.local`).Scan(&version); err != nil {
		t.Fatalf("release_version: %v", err)
	}
	if !strings.HasPrefix(version, "4.1.") {
		t.Errorf("release_version = %q, want 4.1.x", version)
	}
}

func TestSkipsWithoutEnv(t *testing.T) {
	t.Setenv(EnvVar, "")
	var skipped bool
	t.Run("node test", func(t *testing.T) {
		defer func() { skipped = t.Skipped() }()
		Addr(t)
		t.Error("Addr returned without a node")
	})
	if !skipped {
		t.Error("the subtest was not skipped")
	}
	if t.Failed() {
		t.Error("the parent failed")
	}
}

func TestSession_unreachableFails(t *testing.T) {
	start := time.Now()
	session, err := connect("127.0.0.1:1")
	if err == nil {
		session.Close()
		t.Fatal("connect to a closed port succeeded")
	}
	if took := time.Since(start); took > 15*time.Second {
		t.Errorf("connect took %v, want at most 15s", took)
	}
}

func TestHostPort(t *testing.T) {
	for _, tc := range []struct {
		addr string
		host string
		port int
		ok   bool
	}{
		{"127.0.0.1:9042", "127.0.0.1", 9042, true},
		{"cassandra:19042", "cassandra", 19042, true},
		{"127.0.0.1", "127.0.0.1", 9042, true},
		{"[::1]:9043", "::1", 9043, true},
		{"::1", "::1", 9042, true},
		{"[::1", "", 0, false},
		{"127.0.0.1:port", "", 0, false},
	} {
		host, port, err := hostPort(tc.addr)
		if (err == nil) != tc.ok || host != tc.host || port != tc.port {
			t.Errorf("hostPort(%q) = %q, %d, %v; want %q, %d, ok=%v",
				tc.addr, host, port, err, tc.host, tc.port, tc.ok)
		}
	}
}

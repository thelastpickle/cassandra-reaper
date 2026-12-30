// Package cassandratest hands tests a session on a real Cassandra node and a fresh keyspace on
// it. The node is named by the REAPER_TEST_CASSANDRA environment variable, as host:port of one
// contact point (port 9042 when left out); `make cassandra-up` starts one on 127.0.0.1:9042.
// Without the variable every test that asks for the node is skipped.
//
//	make cassandra-up
//	REAPER_TEST_CASSANDRA=127.0.0.1:9042 make test
package cassandratest

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// EnvVar names the Cassandra node the tests use, as host:port.
const EnvVar = "REAPER_TEST_CASSANDRA"

// TLSEnvVar names the same node's TLS port, as host:port: it requires a client certificate and
// shows one for wrong.example. Its stores are those of internal/management/tlsstore/testdata.
const TLSEnvVar = "REAPER_TEST_CASSANDRA_TLS"

const (
	defaultPort = 9042
	// DDL on a busy CI node is slow.
	queryTimeout   = 30 * time.Second
	connectTimeout = 10 * time.Second
)

// Addr returns the node's host:port from REAPER_TEST_CASSANDRA, and skips t when it is empty.
func Addr(t testing.TB) string {
	t.Helper()
	addr := os.Getenv(EnvVar)
	if addr == "" {
		t.Skip("no Cassandra: set REAPER_TEST_CASSANDRA")
	}
	return addr
}

// TLSAddr returns the TLS port's host:port from REAPER_TEST_CASSANDRA_TLS, and skips t when it is
// empty.
func TLSAddr(t testing.TB) string {
	t.Helper()
	addr := os.Getenv(TLSEnvVar)
	if addr == "" {
		t.Skip("no Cassandra with TLS: set REAPER_TEST_CASSANDRA_TLS")
	}
	return addr
}

// Session opens a new session on the node, with no keyspace, closed when t ends. A node that
// can't be reached fails t: a wrong REAPER_TEST_CASSANDRA must not skip the tests silently.
func Session(t testing.TB) *gocql.Session {
	t.Helper()
	addr := Addr(t)
	session, err := connect(addr)
	if err != nil {
		t.Fatalf("connect to Cassandra at %s: %v", addr, err)
	}
	t.Cleanup(session.Close)
	return session
}

// Keyspace creates a keyspace with a unique name (SimpleStrategy, replication factor 1), drops
// it when t ends and returns its name.
func Keyspace(t testing.TB) string {
	t.Helper()
	addr := Addr(t)
	admin, err := adminSession(addr)
	if err != nil {
		t.Fatalf("connect to Cassandra at %s: %v", addr, err)
	}
	name, err := newKeyspaceName()
	if err != nil {
		t.Fatalf("keyspace name: %v", err)
	}
	create := "CREATE KEYSPACE " + name +
		" WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
	if err := admin.Query(create).Exec(); err != nil {
		t.Fatalf("create keyspace %s: %v", name, err)
	}
	t.Cleanup(func() {
		if err := admin.Query("DROP KEYSPACE IF EXISTS " + name).Exec(); err != nil {
			t.Errorf("drop keyspace %s: %v", name, err)
		}
	})
	return name
}

// admin is the session that creates and drops keyspaces, shared by every test of the binary
// and never closed. A mutex rather than sync.Once, so that a failed connect is retried by the
// next test.
var admin struct {
	sync.Mutex
	session *gocql.Session
}

func adminSession(addr string) (*gocql.Session, error) {
	admin.Lock()
	defer admin.Unlock()
	if admin.session == nil {
		session, err := connect(addr)
		if err != nil {
			return nil, err
		}
		admin.session = session
	}
	return admin.session, nil
}

func connect(addr string) (*gocql.Session, error) {
	host, port, err := hostPort(addr)
	if err != nil {
		return nil, err
	}
	cluster := gocql.NewCluster(host)
	cluster.Port = port
	cluster.Consistency = gocql.One
	cluster.Timeout = queryTimeout
	cluster.ConnectTimeout = connectTimeout
	return cluster.CreateSession()
}

// hostPort splits host:port; a bare host gets port 9042.
func hostPort(addr string) (string, int, error) {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		// No port: retry with the default one, so that a malformed value still fails.
		host, portText, err = net.SplitHostPort(net.JoinHostPort(addr, strconv.Itoa(defaultPort)))
		if err != nil {
			return "", 0, fmt.Errorf("%s=%q: %w", EnvVar, addr, err)
		}
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return "", 0, fmt.Errorf("%s=%q: port %q is not a number", EnvVar, addr, portText)
	}
	return host, port, nil
}

// newKeyspaceName returns reaper_test_ and 16 random lower-case hex digits (Cassandra allows
// 48 letters, digits and underscores).
func newKeyspaceName() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "reaper_test_" + hex.EncodeToString(b[:]), nil
}

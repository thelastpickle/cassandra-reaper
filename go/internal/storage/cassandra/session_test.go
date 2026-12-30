package cassandra

import (
	"crypto/tls"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

const sentinel = "s3cr3t-sentinel"

// minimal is the smallest cassandra block config decoding yields, schema defaults included.
func minimal() config.Cassandra {
	return config.Cassandra{
		Type:                "basic",
		SessionKeyspaceName: "reaper_db",
		LocalDataCenter:     "dc1",
		Schema: config.SchemaOptions{
			AgreementTimeout:       10 * time.Second,
			AgreementInterval:      200 * time.Millisecond,
			AgreementWarnOnFailure: true,
		},
	}
}

func mustClusterConfig(t *testing.T, cfg config.Cassandra, opts SessionOptions) *gocql.ClusterConfig {
	t.Helper()
	cc, err := clusterConfig(cfg, opts)
	if err != nil {
		t.Fatalf("clusterConfig: %v", err)
	}
	return cc
}

func TestClusterConfig_javaDefaults(t *testing.T) {
	cc := mustClusterConfig(t, minimal(), SessionOptions{SessionName: "main-1"})
	checks := []struct {
		name      string
		got, want any
	}{
		{"Hosts", cc.Hosts, []string{"127.0.0.1:9042"}},
		{"Keyspace", cc.Keyspace, "reaper_db"},
		{"Timeout (basic.request.timeout)", cc.Timeout, 2 * time.Second},
		{"ConnectTimeout (advanced.connection.connect-timeout)", cc.ConnectTimeout, 5 * time.Second},
		{"Consistency (basic.request.consistency)", cc.Consistency, gocql.LocalOne},
		{"SerialConsistency (basic.request.serial-consistency)", cc.SerialConsistency, gocql.Serial},
		{"PageSize (basic.request.page-size)", cc.PageSize, 5000},
		{"DefaultIdempotence (basic.request.default-idempotence)", cc.DefaultIdempotence, false},
		{"DefaultTimestamp (AtomicTimestampGenerator)", cc.DefaultTimestamp, true},
		{"NumConns (advanced.connection.pool.local.size)", cc.NumConns, 1},
		{"ReconnectionPolicy (advanced.reconnection-policy)", cc.ReconnectionPolicy,
			&gocql.ExponentialReconnectionPolicy{MaxRetries: 3, InitialInterval: time.Second, MaxInterval: 60 * time.Second}},
		{"ReconnectInterval", cc.ReconnectInterval, 60 * time.Second},
		{"MaxWaitSchemaAgreement", cc.MaxWaitSchemaAgreement, 10 * time.Second},
		{"Authenticator", cc.Authenticator, nil},
		{"SslOpts", cc.SslOpts, (*gocql.SslOptions)(nil)},
		{"AddressTranslator", cc.AddressTranslator, nil},
		{"Compressor", cc.Compressor, nil},
		{"Logger", cc.Logger, gocql.StructuredLogger(driverLogger{})},
	}
	for _, c := range checks {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s = %#v, want %#v", c.name, c.got, c.want)
		}
	}
	rp, ok := cc.RetryPolicy.(*ReaperRetryPolicy)
	if !ok || rp.logPrefix != "main-1|default" {
		t.Errorf("RetryPolicy = %#v, want a ReaperRetryPolicy with prefix main-1|default", cc.RetryPolicy)
	}
}

func TestClusterConfig_requestOptions(t *testing.T) {
	cfg := minimal()
	yes := true
	cfg.RequestTimeout = 7 * time.Second
	cfg.RequestDefaultIdempotence = &yes
	cc := mustClusterConfig(t, cfg, SessionOptions{})
	if cc.Timeout != 7*time.Second || !cc.DefaultIdempotence {
		t.Errorf("Timeout, DefaultIdempotence = %v, %v; want 7s, true", cc.Timeout, cc.DefaultIdempotence)
	}
	no := false
	cfg.RequestDefaultIdempotence = &no
	if cc := mustClusterConfig(t, cfg, SessionOptions{}); cc.DefaultIdempotence {
		t.Error("DefaultIdempotence = true with requestDefaultIdempotence false")
	}
}

func TestClusterConfig_contactPoints(t *testing.T) {
	cfg := minimal()
	cfg.ContactPoints = []config.ContactPoint{
		{Host: "10.0.0.1", Port: 9042},
		{Host: "cassandra", Port: 19042},
		{Host: "::1", Port: 9043},
		{Host: "10.0.0.2", Port: 0}, // Java connects to port 0 too: no default
	}
	cc := mustClusterConfig(t, cfg, SessionOptions{})
	want := []string{"10.0.0.1:9042", "cassandra:19042", "[::1]:9043", "10.0.0.2:0"}
	if !slices.Equal(cc.Hosts, want) {
		t.Errorf("Hosts = %q, want %q", cc.Hosts, want)
	}
}

// policyShape describes a host selection policy through gocql's unexported fields: the
// policy type, its fallback's type and the fallback's local DC.
func policyShape(p gocql.HostSelectionPolicy) (string, string, string) {
	v := reflect.ValueOf(p)
	fallback := v.Elem().FieldByName("fallback")
	if !fallback.IsValid() || fallback.IsNil() {
		return v.Type().String(), "", ""
	}
	local := fallback.Elem().Elem().FieldByName("local")
	dc := ""
	if local.IsValid() {
		dc = local.String()
	}
	return v.Type().String(), fallback.Elem().Type().String(), dc
}

func TestClusterConfig_localDC(t *testing.T) {
	cc := mustClusterConfig(t, minimal(), SessionOptions{})
	typ, fallback, dc := policyShape(cc.PoolConfig.HostSelectionPolicy)
	if typ != "*gocql.tokenAwareHostPolicy" || fallback != "*gocql.dcAwareRR" || dc != "dc1" {
		t.Errorf("policy = %s(%s %q), want token aware over DC-aware round robin on dc1", typ, fallback, dc)
	}
	cfg := minimal()
	cfg.LocalDataCenter = ""
	cc = mustClusterConfig(t, cfg, SessionOptions{})
	typ, fallback, _ = policyShape(cc.PoolConfig.HostSelectionPolicy)
	if typ != "*gocql.tokenAwareHostPolicy" || fallback != "*gocql.roundRobinHostPolicy" {
		t.Errorf("policy without local DC = %s(%s), want token aware over round robin", typ, fallback)
	}
}

func TestClusterConfig_auth(t *testing.T) {
	cfg := minimal()
	cfg.Auth = &config.PlainTextAuth{Username: "reaper", Password: sentinel}
	cc := mustClusterConfig(t, cfg, SessionOptions{})
	want := gocql.PasswordAuthenticator{Username: "reaper", Password: sentinel}
	if !reflect.DeepEqual(cc.Authenticator, want) {
		t.Errorf("Authenticator = %#v, want %#v", cc.Authenticator, want)
	}
	if cc.Logger != (driverLogger{password: sentinel}) {
		t.Errorf("Logger = %#v, want one masking the password", cc.Logger)
	}
}

func TestClusterConfig_tls(t *testing.T) {
	cfg := minimal()
	cfg.SSL = true
	if _, err := clusterConfig(cfg, SessionOptions{}); err == nil ||
		err.Error() != "cassandra.ssl is set but no TLS configuration was given" {
		t.Errorf("err = %v, want the missing TLS configuration refused", err)
	}
	tc := &tls.Config{ServerName: "x"}
	cc := mustClusterConfig(t, cfg, SessionOptions{TLS: tc})
	if cc.SslOpts == nil || cc.SslOpts.Config != tc {
		t.Errorf("SslOpts = %#v, want the given tls.Config", cc.SslOpts)
	}
	cfg.SSL = false
	if cc := mustClusterConfig(t, cfg, SessionOptions{TLS: tc}); cc.SslOpts == nil {
		t.Error("SslOpts = nil with a TLS configuration given")
	}
}

// The keyspace is the one that Migrate initialises, as the Java driver reads the name.
func TestClusterConfig_keyspaceName(t *testing.T) {
	for name, want := range map[string]string{"reaper_db": "reaper_db", "Reaper_DB": "reaper_db", `"Reaper_DB"`: "Reaper_DB"} {
		cfg := minimal()
		cfg.SessionKeyspaceName = name
		if cc := mustClusterConfig(t, cfg, SessionOptions{}); cc.Keyspace != want {
			t.Errorf("%s: Keyspace = %q, want %q", name, cc.Keyspace, want)
		}
	}
}

func TestClusterConfig_keyspaceOverride(t *testing.T) {
	if cc := mustClusterConfig(t, minimal(), SessionOptions{Keyspace: "other"}); cc.Keyspace != "other" {
		t.Errorf("Keyspace = %q, want other", cc.Keyspace)
	}
	if cc := mustClusterConfig(t, minimal(), SessionOptions{Keyspace: "other", NoKeyspace: true}); cc.Keyspace != "" {
		t.Errorf("Keyspace = %q with NoKeyspace, want none", cc.Keyspace)
	}
}

func TestClusterConfig_addressTranslations(t *testing.T) {
	cfg := minimal()
	cfg.AddressTranslations = []config.AddressTranslation{{From: "1.1.1.1", To: "2.2.2.2"}}
	if cc := mustClusterConfig(t, cfg, SessionOptions{}); cc.AddressTranslator == nil {
		t.Error("AddressTranslator = nil with translations")
	}
	cfg.AddressTranslations = append(cfg.AddressTranslations, config.AddressTranslation{From: "1.1.1.1", To: "3.3.3.3"})
	if _, err := clusterConfig(cfg, SessionOptions{}); err == nil {
		t.Error("duplicate translations accepted")
	}
}

// nodeConfig is the minimal config pointed at the test node.
func nodeConfig(t *testing.T) config.Cassandra {
	t.Helper()
	addr := cassandratest.Addr(t)
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		host, portText = addr, "9042"
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("%s=%q: %v", cassandratest.EnvVar, addr, err)
	}
	cfg := minimal()
	cfg.ContactPoints = []config.ContactPoint{{Host: host, Port: port}}
	cfg.RequestTimeout = 30 * time.Second // the default of 2 s is too short for DDL on a busy machine
	return cfg
}

func TestNewSession_connects(t *testing.T) {
	cfg := nodeConfig(t)
	keyspace := cassandratest.Keyspace(t)
	session, err := NewSession(cfg, SessionOptions{SessionName: "main-test", Keyspace: keyspace})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer session.Close()
	var version string
	if err := session.Query(`SELECT release_version FROM system.local`).Scan(&version); err != nil {
		t.Fatalf("release_version: %v", err)
	}
	if version == "" {
		t.Error("empty release_version")
	}
	// The session is on the keyspace: an unqualified table lands there.
	if err := session.Query(`CREATE TABLE t (k int PRIMARY KEY)`).Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	var n int
	if err := session.Query(`SELECT count(*) FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 't'`,
		keyspace).Scan(&n); err != nil || n != 1 {
		t.Errorf("table t in %s: n=%d err=%v", keyspace, n, err)
	}
}

func TestNewSession_noKeyspace(t *testing.T) {
	cfg := nodeConfig(t)
	cfg.SessionKeyspaceName = "reaper_test_does_not_exist"
	session, err := NewSession(cfg, SessionOptions{NoKeyspace: true})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer session.Close()
	var name string
	if err := session.Query(`SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'system'`).Scan(&name); err != nil {
		t.Errorf("query without a keyspace: %v", err)
	}
}

func TestNewSession_unreachableFailsFast(t *testing.T) {
	cfg := minimal()
	cfg.ContactPoints = []config.ContactPoint{{Host: "127.0.0.1", Port: 1}}
	cfg.RequestTimeout = 500 * time.Millisecond
	start := time.Now()
	session, err := NewSession(cfg, SessionOptions{})
	if err == nil {
		session.Close()
		t.Fatal("NewSession on a closed port succeeded")
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("NewSession took %v, want under 10s", took)
	}
	if !strings.HasPrefix(err.Error(), "cannot connect to Cassandra at 127.0.0.1:1: ") {
		t.Errorf("err = %q", err)
	}
}

func TestNewSession_errorHasNoPassword(t *testing.T) {
	buf := captureLog(t)
	cfg := minimal()
	cfg.ContactPoints = []config.ContactPoint{{Host: "127.0.0.1", Port: 1}}
	cfg.Auth = &config.PlainTextAuth{Username: "reaper", Password: sentinel}
	session, err := NewSession(cfg, SessionOptions{})
	if err == nil {
		session.Close()
		t.Fatal("NewSession on a closed port succeeded")
	}
	if strings.Contains(err.Error(), sentinel) {
		t.Errorf("the error holds the password: %q", err)
	}
	if strings.Contains(buf.String(), sentinel) {
		t.Errorf("the log holds the password:\n%s", buf)
	}
}

func TestNewSession_authAgainstOpenNode(t *testing.T) {
	cfg := nodeConfig(t)
	cfg.Auth = &config.PlainTextAuth{Username: "reaper", Password: sentinel}
	buf := captureLog(t)
	session, err := NewSession(cfg, SessionOptions{NoKeyspace: true})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	session.Close()
	if buf.Len() == 0 {
		t.Error("the driver logged nothing: is its logger wired?")
	}
	if strings.Contains(buf.String(), sentinel) {
		t.Errorf("the log holds the password:\n%s", buf)
	}
}

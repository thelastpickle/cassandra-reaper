package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

// cassandraConfigFile writes a configuration file on Cassandra storage, keyspace on the test node.
func cassandraConfigFile(t *testing.T, keyspace string) string {
	t.Helper()
	addr := cassandratest.Addr(t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		host, port = addr, "9042"
	}
	path := configFile(t, "cassandra:\n  type: basic\n  sessionKeyspaceName: "+keyspace+"\n"+
		"  contactPoints: [{host: "+host+", port: "+port+"}]\n"+
		"  loadBalancingPolicy: {type: default, localDataCenter: dc1}\n"+
		// Without it a request has 2 s, too short for DDL on a busy CI node.
		"  requestOptionsFactory: {requestTimeout: 30s}\n")
	return rewriteFile(t, path, "storageType: memory", "storageType: cassandra")
}

// schemaVersion reads keyspace's schema version as Java's migration library does.
func schemaVersion(t *testing.T, keyspace string) int {
	t.Helper()
	var v int
	if err := cassandratest.Session(t).Query("SELECT version FROM " + keyspace +
		".schema_migration WHERE applied_successful = True ORDER BY version DESC LIMIT 1").Scan(&v); err != nil {
		t.Fatalf("read the schema version: %v", err)
	}
	return v
}

// Java: ReaperDbMigrationCommand with Cassandra storage initialises the keyspace and exits 0;
// a keyspace Go refuses fails the command.
func TestRun_schemaMigrationCassandra(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	path := cassandraConfigFile(t, keyspace)
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration", path}, nil, &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q; log %s", code, errOut.String(), out.String())
	}
	if v := schemaVersion(t, keyspace); v != 34 {
		t.Errorf("schema version = %d, want 34", v)
	}
	if !strings.Contains(out.String(), "Migrated keyspace "+keyspace+" to version 34") {
		t.Errorf("log lacks the migration: %s", out.String())
	}

	// Again: already at 34, nothing to do.
	out.Reset()
	if code := run(context.Background(), []string{"schema-migration", path}, nil, &out, &errOut); code != 0 {
		t.Fatalf("second run: exit code = %d, want 0; stderr %q; log %s", code, errOut.String(), out.String())
	}
	if !strings.Contains(out.String(), "Keyspace "+keyspace+" already at schema version 34") {
		t.Errorf("second run: log lacks the version line: %s", out.String())
	}

	// REAPER_SKIP_SCHEMA_MIGRATION is read as Java's Boolean.parseBoolean: only "true", any case.
	for value, skipped := range map[string]bool{"TRUE": true, "yes": false} {
		out.Reset()
		env := []string{"REAPER_SKIP_SCHEMA_MIGRATION=" + value}
		if code := run(context.Background(), []string{"schema-migration", path}, env, &out, &errOut); code != 0 {
			t.Fatalf("skip %q: exit code = %d, want 0; log %s", value, code, out.String())
		}
		if got := strings.Contains(out.String(), "Skipping schema migration as requested."); got != skipped {
			t.Errorf("skip %q: skipped = %v, want %v; log %s", value, got, skipped, out.String())
		}
	}
}

// Docker mode reads the same settings from REAPER_CASS_*. The password shows up nowhere.
func TestRun_schemaMigrationCassandraDocker(t *testing.T) {
	host, port, err := net.SplitHostPort(cassandratest.Addr(t))
	if err != nil {
		t.Fatal(err)
	}
	keyspace := cassandratest.Keyspace(t)
	env := []string{"REAPER_STORAGE_TYPE=cassandra", "REAPER_HTTP_MANAGEMENT_ENABLE=true",
		`REAPER_CASS_CONTACT_POINTS=[{"host": "` + host + `", "port": ` + port + `}]`, "REAPER_CASS_LOCAL_DC=dc1",
		"REAPER_CASS_KEYSPACE=" + keyspace, "REAPER_CASS_AUTH_ENABLED=true", "REAPER_CASS_AUTH_PASSWORD=s3cr3t"}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration"}, env, &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q; log %s", code, errOut.String(), out.String())
	}
	if v := schemaVersion(t, keyspace); v != 34 {
		t.Errorf("schema version = %d, want 34", v)
	}
	if strings.Contains(out.String()+errOut.String(), "s3cr3t") {
		t.Errorf("the password is logged: %s%s", out.String(), errOut.String())
	}
}

// With cassandra.ssl both of the migration's sessions use the stores that JAVA_OPTS names, in file
// mode and in Docker mode.
func TestRun_schemaMigrationCassandraTLS(t *testing.T) {
	host, port, err := net.SplitHostPort(cassandratest.TLSAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	stores := filepath.Join("..", "..", "internal", "management", "tlsstore", "testdata")
	const p = "-Djavax.net.ssl."
	key := p + "keyStore=" + filepath.Join(stores, "keystore.jks") + " " + p + "keyStorePassword=changeit "
	trust := p + "trustStore=" + filepath.Join(stores, "truststore.p12") + " " + p + "trustStorePassword="

	keyspace := cassandratest.Keyspace(t)
	path := rewriteFile(t, cassandraConfigFile(t, keyspace), "cassandra:\n", "cassandra:\n  ssl: {type: jdk}\n")
	path = rewriteFile(t, path, "contactPoints: [", "contactPoints: [{host: "+host+", port: "+port+"}] #")
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration", path}, []string{"JAVA_OPTS=" + key + trust + "changeit"}, &out, &errOut); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr %q; log %s", code, errOut.String(), out.String())
	}
	if v := schemaVersion(t, keyspace); v != 34 {
		t.Errorf("schema version = %d, want 34", v)
	}

	docker := []string{"REAPER_STORAGE_TYPE=cassandra", "REAPER_HTTP_MANAGEMENT_ENABLE=true",
		`REAPER_CASS_CONTACT_POINTS=[{"host": "` + host + `", "port": ` + port + `}]`, "REAPER_CASS_LOCAL_DC=dc1",
		"REAPER_CASS_KEYSPACE=" + keyspace, "REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED=true"}
	for _, c := range []struct {
		password, log string
		code          int
	}{
		{"changeit", "Keyspace " + keyspace + " already at schema version 34", 0},
		{"s3cr3t", "truststore.p12", 1},
	} {
		out.Reset()
		errOut.Reset()
		env := append(docker[:len(docker):len(docker)], "JAVA_OPTS="+key+trust+c.password)
		code := run(context.Background(), []string{"schema-migration"}, env, &out, &errOut)
		if all := out.String() + errOut.String(); code != c.code || !strings.Contains(all, c.log) || strings.Contains(all, "s3cr3t") {
			t.Errorf("Docker mode, password %q: exit code = %d, want %d, and %q without the password: %s", c.password, code, c.code, c.log, all)
		}
	}
}

// schemaAt33 makes keyspace look like that of an older Java Reaper.
func schemaAt33(t *testing.T, keyspace string) {
	t.Helper()
	s := cassandratest.Session(t)
	for _, q := range []string{
		"CREATE TABLE " + keyspace + ".schema_migration (applied_successful boolean, version int, script_name varchar, " +
			"script text, executed_at timestamp, PRIMARY KEY (applied_successful, version))",
		"INSERT INTO " + keyspace + ".schema_migration (applied_successful, version, script_name, script, executed_at) " +
			"VALUES (true, 33, 'x.cql', '', toTimestamp(now()))",
	} {
		if err := s.Query(q).Exec(); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestRun_schemaMigrationCassandraRefused(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	schemaAt33(t, keyspace)
	path := cassandraConfigFile(t, keyspace)
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"schema-migration", path}, nil, &out, &errOut); code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr %q; log %s", code, errOut.String(), out.String())
	}
	want := "keyspace " + keyspace + " is at schema version 33; upgrade it with Java Reaper first, then start Go Reaper"
	if !strings.Contains(out.String(), want) {
		t.Errorf("log lacks %q: %s", want, out.String())
	}
}

// rewriteFile replaces the first old with new in the file at path, and returns path.
func rewriteFile(t *testing.T, path, old, new string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(old)) {
		t.Fatalf("%s has no %q", path, old)
	}
	if err := os.WriteFile(path, bytes.Replace(b, []byte(old), []byte(new), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSkipSchemaMigration(t *testing.T) {
	for _, tc := range []struct {
		environ []string
		want    bool
	}{
		{nil, false},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION=true"}, true},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION=True"}, true},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION=1"}, false},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION= true"}, false},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION="}, false},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATIONS=true"}, false},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION=true", "REAPER_SKIP_SCHEMA_MIGRATION=false"}, true},
		{[]string{"REAPER_SKIP_SCHEMA_MIGRATION=no", "REAPER_SKIP_SCHEMA_MIGRATION=true"}, false},
	} {
		if got := skipSchemaMigration(tc.environ); got != tc.want {
			t.Errorf("%q: %v, want %v", tc.environ, got, tc.want)
		}
	}
}

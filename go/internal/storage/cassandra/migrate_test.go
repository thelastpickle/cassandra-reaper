package cassandra

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

// Ported from CassandraStorageFacadeTest.

func TestCassandraStorageFacade_testMigrationRepository(t *testing.T) {
	repository := newMigrationRepository()
	if got := repository.getLatestVersion(); got != LatestSchemaVersion || got <= 0 {
		t.Errorf("getLatestVersion() = %d, want %d", got, LatestSchemaVersion)
	}
	all := repository.getMigrationsSinceVersion(0)
	if len(all) != 1 || all[0].scriptName != "034_init_reaper_db.cql" || all[0].version != 34 {
		t.Fatalf("getMigrationsSinceVersion(0) = %+v, want the one 034 script", all)
	}
	if all[0].script != migrationScript(initScript) {
		t.Error("the script is not the embedded file as the library loads it")
	}
	if rest := repository.getMigrationsSinceVersion(34); len(rest) != 0 {
		t.Errorf("getMigrationsSinceVersion(34) = %d scripts, want none", len(rest))
	}
}

// schemaOf decodes a cassandra block's schemaOptions as Go reads the config file.
func schemaOf(t *testing.T, schemaOptions string) config.SchemaOptions {
	t.Helper()
	src := "storageType: cassandra\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\n" +
		"repairIntensity: 0.9\nrepairParallelism: PARALLEL\nrepairRunThreadCount: 15\n" +
		"httpManagement: {enabled: true}\n" +
		"cassandra:\n  type: basic\n  sessionKeyspaceName: reaper_db\n  contactPoints: [{host: 127.0.0.1, port: 9042}]\n" +
		"  loadBalancingPolicy: {type: default, localDataCenter: dc1}\n"
	if schemaOptions != "" {
		src += "  schemaOptions: " + schemaOptions + "\n"
	}
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	cfg, _, err := config.FromYAML(root)
	if err != nil {
		t.Fatalf("FromYAML: %v", err)
	}
	if cfg.Cassandra == nil {
		t.Fatal("no cassandra block decoded")
	}
	return cfg.Cassandra.Schema
}

// assertEffectiveDurations checks what the driver gets: the agreement checker's timeout and
// interval, and gocql's own wait (MaxWaitSchemaAgreement).
func assertEffectiveDurations(t *testing.T, schema config.SchemaOptions, timeout, interval time.Duration) {
	t.Helper()
	c := newAgreementChecker(nil, schema, "migration-test")
	if c.timeout != timeout || c.interval != interval {
		t.Errorf("checker timeout, interval = %v, %v; want %v, %v", c.timeout, c.interval, timeout, interval)
	}
	cfg := minimal()
	cfg.Schema = schema
	if got := mustClusterConfig(t, cfg, SessionOptions{}).MaxWaitSchemaAgreement; got != timeout {
		t.Errorf("MaxWaitSchemaAgreement = %v, want %v", got, timeout)
	}
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsAppliesSecondsAndMilliseconds(t *testing.T) {
	// 10s / 2000ms: Docker defaults. 60s / 2000ms: packaged yaml values.
	assertEffectiveDurations(t, schemaOf(t, "{agreementTimeoutSeconds: 10, agreementIntervalMilliseconds: 2000}"),
		10*time.Second, 2000*time.Millisecond)
	assertEffectiveDurations(t, schemaOf(t, "{agreementTimeoutSeconds: 60, agreementIntervalMilliseconds: 2000}"),
		60*time.Second, 2000*time.Millisecond)
}

// Java: a null schemaOptions adds no driver option, so the driver's defaults (10 s, 200 ms) apply.
func TestCassandraStorageFacade_testOverrideSchemaOptionsNullSchemaOptions(t *testing.T) {
	assertEffectiveDurations(t, schemaOf(t, "null"), 10*time.Second, 200*time.Millisecond)
	assertEffectiveDurations(t, schemaOf(t, ""), 10*time.Second, 200*time.Millisecond)
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsDoesNotOverwriteExistingExplicitOption(t *testing.T) {
	t.Skip("dropped: cassandraOptions is refused by Go (CAS-03)")
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsDoesNotOverwriteExistingExplicitInterval(t *testing.T) {
	t.Skip("dropped: cassandraOptions is refused by Go (CAS-03)")
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsOnlyTimeoutSet(t *testing.T) {
	assertEffectiveDurations(t, schemaOf(t, "{agreementTimeoutSeconds: 30, agreementIntervalMilliseconds: null}"),
		30*time.Second, 200*time.Millisecond)
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsOnlyIntervalSet(t *testing.T) {
	assertEffectiveDurations(t, schemaOf(t, "{agreementTimeoutSeconds: null, agreementIntervalMilliseconds: 1500}"),
		10*time.Second, 1500*time.Millisecond)
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsWithLibraryDefaults(t *testing.T) {
	// A bare `schemaOptions:` key in the yaml yields a SchemaOptionsFactory with its defaults.
	assertEffectiveDurations(t, schemaOf(t, "{}"), 10*time.Second, 200*time.Millisecond)
}

func TestCassandraStorageFacade_testOverrideSchemaOptionsNothingToAddLeavesOptionsUntouched(t *testing.T) {
	assertEffectiveDurations(t, schemaOf(t, "{agreementTimeoutSeconds: null, agreementIntervalMilliseconds: null}"),
		10*time.Second, 200*time.Millisecond)
}

// Go's own tests.

func TestSchemaVersionError(t *testing.T) {
	for _, tc := range []struct {
		found int
		want  string
	}{
		{33, "keyspace reaper_db is at schema version 33; upgrade it with Java Reaper first, then start Go Reaper"},
		{15, "keyspace reaper_db is at schema version 15; upgrade it with Java Reaper first, then start Go Reaper"},
		{35, "keyspace reaper_db is at schema version 35, newer than version 34 that this Go Reaper knows; " +
			"start the Java Reaper release that migrated it, or a Go Reaper that knows version 35"},
		// Migrate never builds one at the version it knows; it is not "newer" then.
		{34, "keyspace reaper_db is at schema version 34; upgrade it with Java Reaper first, then start Go Reaper"},
	} {
		err := &SchemaVersionError{Keyspace: "reaper_db", Found: tc.found, Want: 34}
		if err.Error() != tc.want {
			t.Errorf("found %d: %q, want %q", tc.found, err.Error(), tc.want)
		}
	}
}

func TestNanoTimeFormat(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		want string
	}{
		{0, "0 ns"},
		{999 * time.Nanosecond, "999 ns"},
		{1500 * time.Nanosecond, "1 us"},
		{200 * time.Millisecond, "200 ms"},
		{10*time.Second + 3*time.Millisecond, "10.3 s"},
		{10*time.Second + 250*time.Millisecond, "10.250 s"},
		{90 * time.Second, "1 mn 30 s"},
		{2*time.Hour + 5*time.Minute, "2 h 5 mn"},
		// Each unit starts at its own value (NanoTime.format compares with >=).
		{time.Microsecond, "1 us"},
		{time.Millisecond, "1 ms"},
		{time.Second, "1.0 s"},
		{time.Minute, "1 mn 0 s"},
		{time.Hour, "1 h 0 mn"},
	} {
		if got := nanoTimeFormat(tc.d); got != tc.want {
			t.Errorf("nanoTimeFormat(%v) = %q, want %q", tc.d, got, tc.want)
		}
	}
}

func TestInternalName(t *testing.T) {
	for in, want := range map[string]string{
		"reaper_db":     "reaper_db",
		"Reaper_DB":     "reaper_db",
		`"Reaper_DB"`:   "Reaper_DB",
		`"a""b"`:        `a"b`,
		`"`:             `"`,
		"Missing_KS":    "missing_ks",
		`"reaper_db"`:   "reaper_db",
		`Reaper"x`:      `reaper"x`,
		`"Reaper"x`:     `"reaper"x`,
		`"Reaper"x"`:    `Reaper"x`,
		"REAPER_TEST_1": "reaper_test_1",
		`""`:            "", // Strings.isDoubleQuoted: length > 1
	} {
		if got := internalName(in); got != want {
			t.Errorf("internalName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCheckNodeVersions(t *testing.T) {
	const tooOld = " is too old for Reaper's schema: every node of the storage cluster must run Cassandra 4.0 or later"
	for _, tc := range []struct {
		name     string
		versions []nodeVersion
		want     string // "" for no error
	}{
		{"no host", nil, "cannot read the Cassandra version of the storage cluster"},
		{"only unknown versions", []nodeVersion{{}, {}}, "cannot read the Cassandra version of the storage cluster"},
		{"4.0.0", []nodeVersion{{4, 0, 0}}, ""},
		{"unknown left out", []nodeVersion{{}, {4, 1, 0}}, ""},
		{"lowest major", []nodeVersion{{4, 1, 0}, {3, 11, 4}, {5, 0, 0}}, "Cassandra 3.11.4" + tooOld},
		{"lowest minor", []nodeVersion{{3, 11, 4}, {3, 0, 5}, {3, 11, 0}}, "Cassandra 3.0.5" + tooOld},
		{"lowest patch", []nodeVersion{{3, 11, 4}, {3, 11, 0}}, "Cassandra 3.11.0" + tooOld},
		{"0.0.1 is known", []nodeVersion{{0, 0, 1}, {4, 1, 0}}, "Cassandra 0.0.1" + tooOld},
		{"0.1.0 is known", []nodeVersion{{0, 1, 0}, {4, 1, 0}}, "Cassandra 0.1.0" + tooOld},
	} {
		err := checkNodeVersions(tc.versions)
		if got := fmt.Sprint(err); (tc.want == "" && err != nil) || (tc.want != "" && got != tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestMigrateOptions_leadWait(t *testing.T) {
	if got := (MigrateOptions{}).leadWait(); got != 10*time.Second {
		t.Errorf("default leadWait = %v, want Java's 10s", got)
	}
	if got := (MigrateOptions{LeadWait: 200 * time.Millisecond}).leadWait(); got != 200*time.Millisecond {
		t.Errorf("leadWait = %v, want 200ms", got)
	}
}

func TestInstanceAddress(t *testing.T) {
	ctx := context.Background()
	if got := instanceAddress(ctx, "10.0.0.5", func(context.Context) (string, error) {
		t.Error("the local address was looked up although a hostname is set")
		return "192.0.2.1", nil
	}); got != "10.0.0.5" {
		t.Errorf("instanceAddress(10.0.0.5) = %q", got)
	}
	if got := instanceAddress(ctx, "", func(context.Context) (string, error) { return "192.0.2.1", nil }); got != "192.0.2.1" {
		t.Errorf("instanceAddress() = %q, want the local address 192.0.2.1", got)
	}
	logs := recordLogs(t)
	if got := instanceAddress(ctx, "", func(context.Context) (string, error) { return "", errors.New("boom") }); got != "unknown" {
		t.Errorf("instanceAddress() on a lookup error = %q, want unknown", got)
	}
	if !hasRecord(logs, databaseLogger, "Could not find the local host address. Using default value.") {
		t.Errorf("no warning: %+v", logs.Records())
	}
}

func TestHostAddress(t *testing.T) {
	addrs := func(ips ...string) []net.IPAddr {
		var out []net.IPAddr
		for _, ip := range ips {
			out = append(out, net.IPAddr{IP: net.ParseIP(ip)})
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		addrs   []net.IPAddr
		err     error
		want    string
		wantErr string
	}{
		{"IPv4 first", addrs("::1", "127.0.0.1", "192.0.2.1"), nil, "127.0.0.1", ""},
		{"IPv6 only", addrs("::1", "fe80::1"), nil, "::1", ""},
		{"lookup error", nil, errors.New("no such host"), "", "no such host"},
		{"no address", nil, nil, "", "no address for h"},
	} {
		got, err := hostAddress(context.Background(), "h", func(_ context.Context, name string) ([]net.IPAddr, error) {
			if name != "h" {
				t.Errorf("%s: looked up %q", tc.name, name)
			}
			return tc.addrs, tc.err
		})
		if got != tc.want || fmt.Sprint(err) != cmp.Or(tc.wantErr, "<nil>") {
			t.Errorf("%s: hostAddress = %q, %v; want %q, %q", tc.name, got, err, tc.want, tc.wantErr)
		}
	}
}

// The local host's address is an address, or an error.
func TestLocalHostAddress(t *testing.T) {
	addr, err := localHostAddress(context.Background())
	if err != nil {
		if addr != "" {
			t.Errorf("localHostAddress = %q with error %v", addr, err)
		}
		return
	}
	if net.ParseIP(addr) == nil {
		t.Errorf("localHostAddress = %q, want an IP address", addr)
	}
}

// Java's driver: a schema agreement timeout of 0 skips the check, which always fails.
func TestAgreementChecker_zeroTimeoutFails(t *testing.T) {
	logs := recordLogs(t)
	c := newAgreementChecker(nil, config.SchemaOptions{AgreementTimeout: 0, AgreementInterval: time.Millisecond, AgreementWarnOnFailure: true}, "s")
	ok, err := c.run(context.Background())
	if ok || err != nil {
		t.Errorf("run = %v, %v; want false, nil", ok, err)
	}
	// The driver completes at once, before its timeout check: no "not reached after" warning.
	for _, r := range logs.Records() {
		if strings.Contains(r.Message, "not reached") {
			t.Errorf("logged %q", r.Message)
		}
	}
}

// Node tests.

// migrateConfig is the test node's cassandra block on keyspace.
func migrateConfig(t *testing.T, keyspace string) config.Cassandra {
	t.Helper()
	cfg := nodeConfig(t)
	cfg.SessionKeyspaceName = keyspace
	return cfg
}

// checkSession opens the session Migrate's caller opens: Java's "migration-" session, no keyspace.
func checkSession(t *testing.T, cfg config.Cassandra) *gocql.Session {
	t.Helper()
	session, err := NewSession(cfg, SessionOptions{SessionName: "migration-test", NoKeyspace: true})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(session.Close)
	return session
}

// testMigrate runs Migrate with a short lead wait, the session and options tests use.
func testMigrate(t *testing.T, cfg config.Cassandra, opts MigrateOptions) error {
	t.Helper()
	if opts.LeadWait == 0 {
		opts.LeadWait = 200 * time.Millisecond
	}
	if opts.Hostname == "" {
		opts.Hostname = "127.0.0.9"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	return Migrate(ctx, checkSession(t, cfg), cfg, cfg.SessionKeyspaceName, opts)
}

// recordLogs captures every log record of the test.
func recordLogs(t *testing.T) *loggingtest.Recorder {
	t.Helper()
	r := loggingtest.NewRecorder()
	loggingtest.Capture(t, r)
	return r
}

// hasRecord reports whether a record of logger has message.
func hasRecord(r *loggingtest.Recorder, logger, message string) bool {
	return slices.ContainsFunc(r.Records(), func(rec loggingtest.Record) bool {
		return rec.Logger() == logger && rec.Message == message
	})
}

// describe returns the keyspace's DESCRIBE statements, its name replaced with reaper_db.
func describe(t *testing.T, keyspace string) []string {
	t.Helper()
	iter := cassandratest.Session(t).Query("DESCRIBE KEYSPACE " + keyspace).Iter()
	var statements []string
	var ks, typ, name, statement string
	for iter.Scan(&ks, &typ, &name, &statement) {
		statements = append(statements, strings.ReplaceAll(statement, keyspace, "reaper_db"))
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("DESCRIBE KEYSPACE %s: %v", keyspace, err)
	}
	return statements
}

// javaDescribe returns the statements of a captured DESCRIBE KEYSPACE (cqlsh prints them
// separated by blank lines).
func javaDescribe(t *testing.T, file string) []string {
	t.Helper()
	data, err := os.ReadFile("testdata/java-schema/" + file)
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	var statements []string
	for _, s := range strings.Split(string(data), "\n\n") {
		if s = strings.Trim(s, "\n"); s != "" {
			statements = append(statements, s)
		}
	}
	return statements
}

// assertJavaSchema fails t unless keyspace's schema is the one Java's init gives.
func assertJavaSchema(t *testing.T, keyspace string) {
	t.Helper()
	want := javaDescribe(t, "describe-keyspace.cql")
	got := describe(t, keyspace)
	if len(got) != len(want) {
		t.Fatalf("DESCRIBE has %d statements, Java's %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("statement %d differs from Java's:\ngot:\n%s\nwant:\n%s", i, got[i], want[i])
		}
	}
}

type schemaMigrationRow struct {
	javaSchemaMigrationRow
	ExecutedAt time.Time
}

// schemaMigrationRows reads keyspace's schema_migration rows.
func schemaMigrationRows(t *testing.T, keyspace string) []schemaMigrationRow {
	t.Helper()
	iter := cassandratest.Session(t).Query(
		"SELECT applied_successful, version, script_name, script, executed_at FROM " + keyspace + ".schema_migration").Iter()
	var rows []schemaMigrationRow
	var r schemaMigrationRow
	for iter.Scan(&r.AppliedSuccessful, &r.Version, &r.ScriptName, &r.Script, &r.ExecutedAt) {
		rows = append(rows, r)
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("read schema_migration: %v", err)
	}
	return rows
}

// leaderRows counts keyspace's schema_migration_leader rows.
func leaderRows(t *testing.T, keyspace string) int {
	t.Helper()
	var n int
	if err := cassandratest.Session(t).Query("SELECT count(*) FROM " + keyspace + ".schema_migration_leader").Scan(&n); err != nil {
		t.Fatalf("read schema_migration_leader: %v", err)
	}
	return n
}

// assertJavaRows fails t unless keyspace's migration rows are Java's.
func assertJavaRows(t *testing.T, keyspace string) {
	t.Helper()
	want := javaSchemaMigrationRows(t)
	got := schemaMigrationRows(t, keyspace)
	if len(got) != len(want) {
		t.Fatalf("%d schema_migration rows, Java wrote %d", len(got), len(want))
	}
	for i := range want {
		if got[i].javaSchemaMigrationRow != want[i] {
			t.Errorf("row %d = {%v %d %q script of %d bytes}, Java's {%v %d %q script of %d bytes}", i,
				got[i].AppliedSuccessful, got[i].Version, got[i].ScriptName, len(got[i].Script),
				want[i].AppliedSuccessful, want[i].Version, want[i].ScriptName, len(want[i].Script))
		}
		if got[i].ExecutedAt.IsZero() {
			t.Errorf("row %d has no executed_at", i)
		}
	}
	// Java releases its lead: the captured leader table is empty.
	if data, err := os.ReadFile("testdata/java-schema/schema_migration_leader.jsonl"); err != nil || len(data) != 0 {
		t.Fatalf("leader capture: %d bytes, %v; want an empty file", len(data), err)
	}
	if n := leaderRows(t, keyspace); n != 0 {
		t.Errorf("%d schema_migration_leader rows, Java leaves none", n)
	}
}

// testDatabase opens the migration library's Database on keyspace, as Migrate does.
func testDatabase(t *testing.T, keyspace string) *migrationDatabase {
	t.Helper()
	cfg := migrateConfig(t, keyspace)
	db, err := newMigrationDatabase(context.Background(), checkSession(t, cfg), keyspace, false, cfg.Schema,
		"migration-test", MigrateOptions{Hostname: "127.0.0.9", LeadWait: 200 * time.Millisecond})
	if err != nil {
		t.Fatalf("newMigrationDatabase: %v", err)
	}
	return db
}

// Placed before the Migrate tests: without the leader table, they would wait for it until their
// timeout.
func TestMigrationDatabase_createsBothTables(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	testDatabase(t, keyspace)
	if rows := schemaMigrationRows(t, keyspace); len(rows) != 0 {
		t.Errorf("%d schema_migration rows, want none", len(rows))
	}
	if n := leaderRows(t, keyspace); n != 0 {
		t.Errorf("%d schema_migration_leader rows, want none", n)
	}
}

// Java: takeLeadOnMigrations takes no lead once the keyspace is at the repository's version, and
// removeLeadOnMigrations releases the one it took.
func TestMigrationDatabase_lead(t *testing.T) {
	keyspace := atVersion(t, 34)
	db := testDatabase(t, keyspace)
	ctx := context.Background()
	logs := recordLogs(t)
	if took, err := db.takeLeadOnMigrations(ctx, 34); took || err != nil {
		t.Fatalf("takeLeadOnMigrations(34) at version 34 = %v, %v; want false, nil", took, err)
	}
	if n := leaderRows(t, keyspace); n != 0 {
		t.Fatalf("%d leader rows at version 34, want none", n)
	}
	if took, err := db.takeLeadOnMigrations(ctx, 35); !took || err != nil {
		t.Fatalf("takeLeadOnMigrations(35) at version 34 = %v, %v; want true, nil", took, err)
	}
	if n := leaderRows(t, keyspace); n != 1 {
		t.Fatalf("%d leader rows after taking the lead, want 1", n)
	}
	if err := db.removeLeadOnMigrations(ctx); err != nil {
		t.Fatalf("removeLeadOnMigrations: %v", err)
	}
	if db.tookLead {
		t.Error("the lead is still marked as taken")
	}
	if n := leaderRows(t, keyspace); n != 0 {
		t.Errorf("%d leader rows after releasing the lead, want none", n)
	}
	if !hasRecord(logs, databaseLogger, "Released lead on schema migrations") {
		t.Errorf("no 'Released lead' record: %+v", logs.Records())
	}
}

// Java: MigrationTask.migrate on a keyspace at the repository's version logs and returns.
func TestMigrationTask_upToDate(t *testing.T) {
	keyspace := atVersion(t, 34)
	logs := recordLogs(t)
	task := migrationTask{database: testDatabase(t, keyspace), repository: newMigrationRepository()}
	if err := task.migrate(context.Background()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if !hasRecord(logs, migrationTaskLogger, "Keyspace "+keyspace+" is already up to date at version 34") {
		t.Errorf("no 'already up to date' record: %+v", logs.Records())
	}
	if rows := schemaMigrationRows(t, keyspace); len(rows) != 1 {
		t.Errorf("%d schema_migration rows, want the one inserted", len(rows))
	}
}

// A cancelled context ends the agreement check with its error, as Java's interrupt.
func TestAgreementChecker_cancelled(t *testing.T) {
	session := checkSession(t, nodeConfig(t))
	c := newAgreementChecker(session, config.SchemaOptions{AgreementTimeout: 10 * time.Second, AgreementInterval: time.Second}, "s")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ok, err := c.run(ctx); ok || !errors.Is(err, context.Canceled) {
		t.Errorf("run = %v, %v; want false, context.Canceled", ok, err)
	}
}

// An empty keyspace, named in mixed case as Java accepts it (case-folded), gets Java's schema and
// rows; it then opens as is, also with REAPER_SKIP_SCHEMA_MIGRATION.
func TestMigrate_emptyKeyspace(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	configured := strings.ToUpper(keyspace[:1]) + keyspace[1:7] + strings.ToUpper(keyspace[7:])
	cfg := migrateConfig(t, configured)

	t.Run("init", func(t *testing.T) {
		logs := recordLogs(t)
		if err := testMigrate(t, cfg, MigrateOptions{}); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		for _, want := range []struct{ logger, message string }{
			{migrationManagerLogger, "Starting db migration from 0 to 34…"},
			{databaseLogger, "Changing keyspace of the session to '" + configured + "'"},
			{migrationTaskLogger, "Migrated keyspace " + configured + " to version 34"},
			{migrationManagerLogger, "Migrated keyspace " + configured + " to version 34"},
		} {
			if !hasRecord(logs, want.logger, want.message) {
				t.Errorf("no %s record %q", want.logger, want.message)
			}
		}
	})
	if t.Failed() {
		return
	}
	t.Run("schema equals Java's", func(t *testing.T) { assertJavaSchema(t, keyspace) })
	t.Run("rows equal Java's", func(t *testing.T) { assertJavaRows(t, keyspace) })

	t.Run("second run opens it", func(t *testing.T) {
		before := schemaMigrationRows(t, keyspace)
		logs := recordLogs(t)
		if err := testMigrate(t, cfg, MigrateOptions{}); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if !hasRecord(logs, migrationManagerLogger, "Keyspace "+keyspace+" already at schema version 34") {
			t.Errorf("no 'already at schema version 34' record: %+v", logs.Records())
		}
		if hasRecord(logs, migrationManagerLogger, "Starting db migration from 0 to 34…") {
			t.Error("the second run migrated again")
		}
		if after := schemaMigrationRows(t, keyspace); !slices.Equal(after, before) {
			t.Errorf("rows changed: %+v → %+v", before, after)
		}
	})

	t.Run("skip opens it", func(t *testing.T) {
		logs := recordLogs(t)
		if err := testMigrate(t, cfg, MigrateOptions{SkipMigration: true}); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if !hasRecord(logs, storageFacadeLogger, "Skipping schema migration as requested.") {
			t.Errorf("no skip record: %+v", logs.Records())
		}
	})
}

// atVersion makes a fresh keyspace whose schema_migration says version.
func atVersion(t *testing.T, version int) string {
	t.Helper()
	keyspace := cassandratest.Keyspace(t)
	s := cassandratest.Session(t)
	for _, q := range []string{
		"CREATE TABLE " + keyspace + ".schema_migration (applied_successful boolean, version int, script_name varchar, " +
			"script text, executed_at timestamp, PRIMARY KEY (applied_successful, version))",
		"CREATE TABLE " + keyspace + ".schema_migration_leader (keyspace_name text, leader uuid, took_lead_at timestamp, " +
			"leader_hostname text, PRIMARY KEY (keyspace_name))",
	} {
		if err := s.Query(q).Exec(); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := s.Query("INSERT INTO "+keyspace+".schema_migration (applied_successful, version, script_name, script, executed_at) "+
		"VALUES (true, ?, 'x.cql', '', toTimestamp(now()))", version).Exec(); err != nil {
		t.Fatalf("insert version %d: %v", version, err)
	}
	return keyspace
}

func TestMigrate_otherVersionsRefused(t *testing.T) {
	for _, tc := range []struct {
		version int
		want    string
	}{
		{33, "is at schema version 33; upgrade it with Java Reaper first, then start Go Reaper"},
		{35, "is at schema version 35, newer than version 34 that this Go Reaper knows; " +
			"start the Java Reaper release that migrated it, or a Go Reaper that knows version 35"},
	} {
		keyspace := atVersion(t, tc.version)
		for _, skip := range []bool{false, true} {
			err := testMigrate(t, migrateConfig(t, keyspace), MigrateOptions{SkipMigration: skip})
			var versionErr *SchemaVersionError
			if !errors.As(err, &versionErr) {
				t.Fatalf("version %d, skip %v: err = %v, want a SchemaVersionError", tc.version, skip, err)
			}
			if *versionErr != (SchemaVersionError{Keyspace: keyspace, Found: tc.version, Want: 34}) {
				t.Errorf("version %d: %+v", tc.version, *versionErr)
			}
			if want := "keyspace " + keyspace + " " + tc.want; err.Error() != want {
				t.Errorf("version %d: %q, want %q", tc.version, err, want)
			}
		}
		if rows := schemaMigrationRows(t, keyspace); len(rows) != 1 {
			t.Errorf("version %d: %d rows after the refusal, want the one inserted", tc.version, len(rows))
		}
	}
}

// Java's driver refuses the keyspace when it opens the main session (testdata/java-schema/missing-keyspace.log).
func TestMigrate_missingKeyspace(t *testing.T) {
	for configured, want := range map[string]string{
		"reaper_java_missing": "Invalid keyspace reaper_java_missing",
		"Missing_KS":          "Invalid keyspace missing_ks",
	} {
		for _, skip := range []bool{false, true} {
			err := testMigrate(t, migrateConfig(t, configured), MigrateOptions{SkipMigration: skip})
			if err == nil || err.Error() != want {
				t.Errorf("%s, skip %v: err = %v, want %q", configured, skip, err, want)
			}
		}
	}
	data, err := os.ReadFile("testdata/java-schema/missing-keyspace.log")
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	for _, want := range []string{"Invalid keyspace reaper_java_missing", "Invalid keyspace missing_ks"} {
		if !strings.Contains(string(data), "InvalidKeyspaceException: "+want+"\n") {
			t.Errorf("the capture has no %q", want)
		}
	}
}

func TestMigrate_skipOnEmptyKeyspaceRefused(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	err := testMigrate(t, migrateConfig(t, keyspace), MigrateOptions{SkipMigration: true})
	want := "keyspace " + keyspace + " has no Reaper schema and REAPER_SKIP_SCHEMA_MIGRATION is set: " +
		"unset it so that Reaper initialises the keyspace"
	if err == nil || err.Error() != want {
		t.Errorf("err = %v, want %q", err, want)
	}
	if n := len(describe(t, keyspace)); n != 1 {
		t.Errorf("the keyspace has %d DESCRIBE statements, want only its own (nothing created)", n)
	}
}

// Two instances starting at once on an empty keyspace: one applies the script, the other waits
// for the lead and finds version 34.
func TestMigrate_concurrentAppliesOnce(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	cfg := migrateConfig(t, keyspace)
	logs := recordLogs(t)
	var wg sync.WaitGroup
	errs := make([]error, 2)
	sessions := []*gocql.Session{checkSession(t, cfg), checkSession(t, cfg)}
	for i := range errs {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			errs[i] = Migrate(ctx, sessions[i], cfg, keyspace, MigrateOptions{LeadWait: 200 * time.Millisecond, Hostname: "127.0.0.9"})
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("Migrate %d: %v", i, err)
		}
	}
	assertJavaRows(t, keyspace)
	applied := 0
	for _, r := range logs.Records() {
		if r.Logger() == migrationTaskLogger && r.Message == "Migrated keyspace "+keyspace+" to version 34" {
			applied++
		}
	}
	if applied != 1 {
		t.Errorf("the script was applied %d times, want once", applied)
	}
}

// A crashed instance left its lead (with the TTL) and a partly created keyspace: the next one
// waits for the lead to expire, then applies the whole script, whose IF NOT EXISTS keep the
// tables already there.
func TestMigrate_afterCrashedMigration(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	s := cassandratest.Session(t)
	statements := splitStatements(migrationScript(initScript))
	for _, q := range append([]string{
		"CREATE TABLE " + keyspace + ".schema_migration_leader (keyspace_name text, leader uuid, took_lead_at timestamp, " +
			"leader_hostname text, PRIMARY KEY (keyspace_name))",
	}, statements[:3]...) {
		q = strings.Replace(q, "IF NOT EXISTS ", "IF NOT EXISTS "+keyspace+".", 1)
		if err := s.Query(q).Exec(); err != nil {
			t.Fatalf("%.60s: %v", q, err)
		}
	}
	if err := s.Query("INSERT INTO "+keyspace+".schema_migration_leader (keyspace_name, leader, took_lead_at, leader_hostname) "+
		"VALUES (?, uuid(), toTimestamp(now()), '10.0.0.1') USING TTL 2", keyspace).Exec(); err != nil {
		t.Fatalf("insert the stale lead: %v", err)
	}
	logs := recordLogs(t)
	start := time.Now()
	if err := testMigrate(t, migrateConfig(t, keyspace), MigrateOptions{}); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if took := time.Since(start); took < time.Second {
		t.Errorf("Migrate took %v: it did not wait for the stale lead", took)
	}
	if !hasRecord(logs, databaseLogger, "Schema migration is locked by another instance. Waiting for it to be released...") {
		t.Error("no 'locked by another instance' record")
	}
	assertJavaSchema(t, keyspace)
	assertJavaRows(t, keyspace)
}

// The session that applies the script is opened from the cassandra block: its connection error
// names the contact points, never the password.
func TestMigrate_errorHasNoPassword(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	cfg := migrateConfig(t, keyspace)
	check := checkSession(t, cfg)
	logs := recordLogs(t)
	cfg.Auth = &config.PlainTextAuth{Username: "reaper", Password: sentinel}
	cfg.ContactPoints = []config.ContactPoint{{Host: "127.0.0.1", Port: 1}}
	err := Migrate(context.Background(), check, cfg, keyspace, MigrateOptions{Hostname: "127.0.0.9"})
	if err == nil || !strings.HasPrefix(err.Error(), "cannot connect to Cassandra at 127.0.0.1:1") {
		t.Fatalf("err = %v, want the connection error", err)
	}
	if strings.Contains(err.Error(), sentinel) {
		t.Errorf("the error holds the password: %v", err)
	}
	for _, r := range logs.Records() {
		if strings.Contains(r.Message, sentinel) {
			t.Errorf("a log record holds the password: %q", r.Message)
		}
	}
}

// With agreementTimeoutSeconds 0 the Java driver never reports agreement, and the migration
// library fails the script after its first statement, recording it as unsuccessful.
func TestMigrate_noSchemaAgreementFails(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	cfg := migrateConfig(t, keyspace)
	cfg.Schema.AgreementTimeout = 0
	err := testMigrate(t, cfg, MigrateOptions{})
	if !errors.Is(err, errNoSchemaAgreement) {
		t.Fatalf("err = %v, want the library's schema agreement error", err)
	}
	if want := "Error during migration of script 034_init_reaper_db.cql while executing 'CREATE TABLE IF NOT EXISTS cluster ("; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("err = %q, want it to start with %q", err, want)
	}
	rows := schemaMigrationRows(t, keyspace)
	if len(rows) != 1 || rows[0].AppliedSuccessful || rows[0].Version != 34 || rows[0].ScriptName != initScriptName {
		t.Errorf("rows = %+v, want one unsuccessful 034 row", rows)
	}
	if n := leaderRows(t, keyspace); n != 0 {
		t.Errorf("%d leader rows: the lead was not released", n)
	}
}

// A negative timeout (CAS-03 passes it through, as Java) has passed before the first check: the
// driver reports no agreement, at WARN with warnOnFailure and at DEBUG without.
func TestAgreementChecker_timeoutPassed(t *testing.T) {
	for _, warn := range []bool{true, false} {
		logs := recordLogs(t)
		c := newAgreementChecker(nil, config.SchemaOptions{AgreementTimeout: -time.Second, AgreementWarnOnFailure: warn}, "migration-x")
		ok, err := c.run(context.Background())
		if ok || err != nil {
			t.Errorf("warn %v: run = %v, %v; want false, nil", warn, ok, err)
		}
		want := slog.LevelDebug
		if warn {
			want = slog.LevelWarn
		}
		found := false
		for _, r := range logs.Records() {
			if strings.HasPrefix(r.Message, "[migration-x] Schema agreement not reached after ") {
				found = true
				if r.Level != want || r.Logger() != agreementCheckerLogger {
					t.Errorf("warn %v: %q at %v from %q, want %v from %s", warn, r.Message, r.Level, r.Logger(), want, agreementCheckerLogger)
				}
			}
		}
		if !found {
			t.Errorf("warn %v: no 'not reached' record: %+v", warn, logs.Records())
		}
	}
}

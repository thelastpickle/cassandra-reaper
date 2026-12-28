package cassandra

// Java member (cassandra-migration 2.6.1_v4)          | Go member                              | Notes
// Database                                           | migrationDatabase                      | One per session, as Java builds one per CqlSession.
// Database(CqlSession, String keyspaceName)           | newMigrationDatabase                   | Logs "Changing keyspace…" only for a session opened on the keyspace (Go cannot USE: gocql refuses USE statements; the session is opened on the keyspace instead).
// Database.createKeyspaceIfRequired                   | dropped: never runs                    | Java's main session already failed with "Invalid keyspace"; Migrate refuses a missing keyspace first.
// Database.useKeyspace                                | dropped: see newMigrationDatabase      | Every statement but the script's names the keyspace.
// Database.ensureSchemaTables / createSchemaTables    | migrationDatabase.ensureSchemaTables   | Existence read from system_schema.tables (Java: the driver's metadata).
// Database.getVersion                                 | migrationDatabase.getVersion           | QUORUM, as migrationConsistencyLevel.
// Database.takeLeadOnMigrations                       | migrationDatabase.takeLeadOnMigrations | Same loop. InvalidQueryException is *gocql.RequestErrInvalid. Waits honour ctx.
// Database.waitForTakeLead (TAKE_LEAD_WAIT_TIME)      | migrationDatabase.waitForTakeLead      | MigrateOptions.LeadWait, 10 s when 0. A cancelled ctx is Java's interrupt: an error.
// Database.removeLeadOnMigrations                     | migrationDatabase.removeLeadOnMigrations |
// Database.execute                                    | migrationDatabase.execute              | Same MigrationException texts, wrapped.
// Database.executeMigrationStatement                  | migrationDatabase.executeMigrationStatement | isSchemaInAgreement is agreementChecker.run after each statement; Java's driver checks only after a SCHEMA_CHANGE response, gocql does not say which response came, so Go checks after every statement of the script (all DDL).
// Database.logMigration                               | migrationDatabase.logMigration         |
// Database.instanceId / instanceAddress               | migrationDatabase.instanceID / instanceAddress | InetAddress.getLocalHost().getHostAddress() is localHostAddress.
// Database.close                                      | dropped: the caller closes the session |
// Database.setConsistencyLevel / setExecutionProfileName | dropped: Reaper never calls them    |
// MigrationTask(database, repository, true)           | migrationTask                          | withConsensus is always true in Reaper.
// MigrationTask.migrate                               | migrationTask.migrate                  |
// MigrationRepository("db/cassandra")                 | migrationRepository                    | The one embedded script; MigrationManager.migrate's per-version repository always yields it too.
// DbMigration                                         | dbMigration                            |
// MigrationException                                  | fmt.Errorf wrapping the cause          |
// driver 4.17 SchemaAgreementChecker                  | agreementChecker                       | Same loop on the schemaOptions durations: timeout 0 fails at once, elapsed > timeout fails with "[<session>] Schema agreement not reached after <NanoTime.format>" (WARN, or DEBUG without warnOnFailure). Both queries go to one node, as Java's control connection; down and unknown peers are left out.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Logger names of the migration library's classes and of the Java driver's agreement checker.
const (
	databaseLogger            = "org.cognitor.cassandra.migration.Database"
	migrationTaskLogger       = "org.cognitor.cassandra.migration.MigrationTask"
	migrationRepositoryLogger = "org.cognitor.cassandra.migration.MigrationRepository"
	agreementCheckerLogger    = "com.datastax.oss.driver.internal.core.metadata.SchemaAgreementChecker"
)

// Database's constants.
const (
	schemaCF       = "schema_migration"
	schemaLeaderCF = "schema_migration_leader"
	leadTTL        = 300 // seconds
	takeLeadWait   = 10 * time.Second

	insertMigration = "insert into %s" +
		"(applied_successful, version, script_name, script, executed_at) values(?, ?, ?, ?, ?)"
	createMigrationCF = "CREATE TABLE IF NOT EXISTS %s" +
		" (applied_successful boolean, version int, script_name varchar, script text," +
		" executed_at timestamp, PRIMARY KEY (applied_successful, version))"
	createLeaderCF = "CREATE TABLE IF NOT EXISTS %s" +
		" (keyspace_name text, leader uuid, took_lead_at timestamp, leader_hostname text, PRIMARY KEY (keyspace_name))"
	takeLeadQuery = "INSERT INTO %s (keyspace_name, leader, took_lead_at, leader_hostname) VALUES (?, ?, toTimestamp(now()), ?) IF NOT EXISTS USING TTL %d"
	releaseLead   = "DELETE FROM %s where keyspace_name = ? IF leader = ?"
	versionQuery  = "select version from %s where applied_successful = True " +
		"order by version desc limit 1"
	migrationErrorMsg = "Error during migration of script %s while executing '%s'"
)

// dbMigration is one script of the repository.
type dbMigration struct {
	scriptName string
	version    int
	script     string // as MigrationRepository loads it
}

// migrationRepository is MigrationRepository("db/cassandra"): Java master ships one script.
type migrationRepository struct{ scripts []dbMigration }

// newMigrationRepository returns the repository of the embedded script.
func newMigrationRepository() migrationRepository {
	logging.For(migrationRepositoryLogger).Info("Found 1 migration scripts")
	return migrationRepository{scripts: []dbMigration{
		{scriptName: initScriptName, version: LatestSchemaVersion, script: migrationScript(initScript)},
	}}
}

// getLatestVersion is the version of the last script.
//
// Java: MigrationRepository.getLatestVersion
func (r migrationRepository) getLatestVersion() int {
	if len(r.scripts) == 0 {
		return 0
	}
	return r.scripts[len(r.scripts)-1].version
}

// getMigrationsSinceVersion returns the scripts above version.
//
// Java: MigrationRepository.getMigrationsSinceVersion
func (r migrationRepository) getMigrationsSinceVersion(version int) []dbMigration {
	var out []dbMigration
	for _, s := range r.scripts {
		if s.version > version {
			out = append(out, s)
		}
	}
	return out
}

// migrationDatabase is the library's Database on one session.
type migrationDatabase struct {
	session         *gocql.Session
	keyspaceName    string // as configured, for the library's log lines
	table           string // keyspace-qualified schema_migration
	leaderTable     string // keyspace-qualified schema_migration_leader
	ks              string // the keyspace's internal name
	instanceID      gocql.UUID
	instanceAddress string
	leadWait        time.Duration
	agreement       agreementChecker
	tookLead        bool
}

// newMigrationDatabase builds the Database for session and makes sure the migration tables
// exist. onKeyspace says the session was opened on the keyspace (Java's "USE").
//
// Java: Database(CqlSession, MigrationConfiguration)
func newMigrationDatabase(ctx context.Context, session *gocql.Session, keyspace string, onKeyspace bool,
	schema config.SchemaOptions, sessionName string, opts MigrateOptions) (*migrationDatabase, error) {
	ks := internalName(keyspace)
	instanceID, err := gocql.RandomUUID()
	if err != nil {
		return nil, err
	}
	db := &migrationDatabase{
		session:      session,
		keyspaceName: keyspace,
		table:        quoteName(ks) + "." + schemaCF,
		leaderTable:  quoteName(ks) + "." + schemaLeaderCF,
		ks:           ks,
		instanceID:   instanceID,
		leadWait:     opts.leadWait(),
		agreement:    newAgreementChecker(session, schema, sessionName),
	}
	if onKeyspace {
		logging.For(databaseLogger).Info(fmt.Sprintf("Changing keyspace of the session to '%s'", keyspace))
	}
	if err := db.ensureSchemaTables(ctx); err != nil {
		return nil, err
	}
	db.instanceAddress = instanceAddress(ctx, opts.Hostname, localHostAddress)
	return db, nil
}

// leadWait is LeadWait, or Java's TAKE_LEAD_WAIT_TIME when 0.
func (o MigrateOptions) leadWait() time.Duration {
	if o.LeadWait == 0 {
		return takeLeadWait
	}
	return o.LeadWait
}

// instanceAddress is the leader_hostname: hostname when set, else the local host's address from
// local, "unknown" when it fails.
//
// Java: Database(CqlSession, MigrationConfiguration) (instanceAddress)
func instanceAddress(ctx context.Context, hostname string, local func(context.Context) (string, error)) string {
	if hostname != "" {
		return hostname
	}
	addr, err := local(ctx)
	if err != nil {
		logging.For(databaseLogger).Warn("Could not find the local host address. Using default value.")
		return "unknown"
	}
	return addr
}

// ensureSchemaTables creates the migration tables unless both exist.
//
// Java: Database.ensureSchemaTables, Database.createSchemaTables
func (db *migrationDatabase) ensureSchemaTables(ctx context.Context) error {
	n, err := db.countSchemaTables(ctx)
	if err != nil {
		return err
	}
	if n == 2 {
		return nil
	}
	if err := db.executeStatement(ctx, fmt.Sprintf(createMigrationCF, db.table)); err != nil {
		return err
	}
	return db.executeStatement(ctx, fmt.Sprintf(createLeaderCF, db.leaderTable))
}

// countSchemaTables returns how many of the two migration tables exist.
func (db *migrationDatabase) countSchemaTables(ctx context.Context) (int, error) {
	var n int
	err := db.session.Query(
		"SELECT count(*) FROM system_schema.tables WHERE keyspace_name = ? AND table_name IN (?, ?)",
		db.ks, schemaCF, schemaLeaderCF).Consistency(gocql.One).ScanContext(ctx, &n)
	return n, err
}

// executeStatement runs statement at QUORUM.
//
// Java: Database.executeStatement(String)
func (db *migrationDatabase) executeStatement(ctx context.Context, statement string, values ...any) error {
	return db.session.Query(statement, values...).Consistency(gocql.Quorum).ExecContext(ctx)
}

// getVersion returns the highest successful version, 0 when none.
//
// Java: Database.getVersion
func (db *migrationDatabase) getVersion(ctx context.Context) (int, error) {
	return readSchemaVersion(ctx, db.session, db.table)
}

// readSchemaVersion runs Database.VERSION_QUERY on table.
func readSchemaVersion(ctx context.Context, session *gocql.Session, table string) (int, error) {
	var version int
	err := session.Query(fmt.Sprintf(versionQuery, table)).Consistency(gocql.Quorum).ScanContext(ctx, &version)
	if errors.Is(err, gocql.ErrNotFound) {
		return 0, nil
	}
	return version, err
}

// takeLeadOnMigrations takes the migration lead with a lightweight transaction, waiting while
// another instance holds it, until the keyspace reaches repositoryLatestVersion.
//
// Java: Database.takeLeadOnMigrations
func (db *migrationDatabase) takeLeadOnMigrations(ctx context.Context, repositoryLatestVersion int) (bool, error) {
	log := logging.For(databaseLogger)
	for {
		version, err := db.getVersion(ctx)
		if err != nil {
			return false, err
		}
		if repositoryLatestVersion <= version {
			return false, nil
		}
		log.Debug("Trying to take lead on schema migrations")
		applied, err := db.session.Query(fmt.Sprintf(takeLeadQuery, db.leaderTable, leadTTL),
			db.ks, db.instanceID, db.instanceAddress).
			Consistency(gocql.Quorum).MapScanCASContext(ctx, map[string]any{})
		var invalid *gocql.RequestErrInvalid
		switch {
		case errors.As(err, &invalid):
			// A little redundant but necessary
			log.Info("All required tables do not exist yet, waiting for them to be created...")
		case err != nil:
			return false, err
		case applied:
			log.Debug("Took lead on schema migrations")
			db.tookLead = true
			return true, nil
		default:
			log.Info("Schema migration is locked by another instance. Waiting for it to be released...")
		}
		if err := db.waitForTakeLead(ctx); err != nil {
			return false, err
		}
	}
}

// waitForTakeLead sleeps between two attempts to take the lead.
//
// Java: Database.waitForTakeLead
func (db *migrationDatabase) waitForTakeLead(ctx context.Context) error {
	t := time.NewTimer(db.leadWait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// removeLeadOnMigrations releases the lead if this instance took it.
//
// Java: Database.removeLeadOnMigrations
func (db *migrationDatabase) removeLeadOnMigrations(ctx context.Context) error {
	if !db.tookLead {
		return nil
	}
	log := logging.For(databaseLogger)
	log.Debug("Trying to release lead on schema migrations")
	applied, err := db.session.Query(fmt.Sprintf(releaseLead, db.leaderTable), db.ks, db.instanceID).
		Consistency(gocql.Quorum).MapScanCASContext(ctx, map[string]any{})
	if err != nil {
		return err
	}
	if applied {
		log.Debug("Released lead on schema migrations")
		db.tookLead = false
		return nil
	}
	// Another instance took the lead on migrations?
	// Otherwise, TTL will do the trick
	log.Warn("Could not release lead on schema migrations")
	return nil
}

// execute runs every statement of migration, then records it in schema_migration; on a failure
// it records it as unsuccessful and returns the library's error.
//
// Java: Database.execute
func (db *migrationDatabase) execute(ctx context.Context, migration dbMigration) error {
	log := logging.For(databaseLogger)
	log.Debug(fmt.Sprintf("About to execute migration %s to version %d", migration.scriptName, migration.version))
	lastStatement := ""
	for _, statement := range splitStatements(migration.script) {
		statement = javaTrim(statement)
		lastStatement = statement
		if err := db.executeMigrationStatement(ctx, statement, migration); err != nil {
			err = errors.Join(err, db.logMigration(ctx, migration, false)) // Join drops a nil
			return fmt.Errorf(migrationErrorMsg+": %w", migration.scriptName, lastStatement, err)
		}
	}
	if err := db.logMigration(ctx, migration, true); err != nil {
		// Java logs the failure row inside the same catch.
		err = errors.Join(err, db.logMigration(ctx, migration, false))
		return fmt.Errorf(migrationErrorMsg+": %w", migration.scriptName, lastStatement, err)
	}
	log.Debug(fmt.Sprintf("Successfully applied migration %s to version %d", migration.scriptName, migration.version))
	return nil
}

// errNoSchemaAgreement is the library's MigrationException when the driver reports no agreement.
var errNoSchemaAgreement = errors.New("Schema agreement could not be reached. " + //lint:ignore ST1005 the migration library's text
	"You might consider increasing 'maxSchemaAgreementWaitSeconds'.")

// executeMigrationStatement runs one statement of a script and fails without schema agreement.
//
// Java: Database.executeMigrationStatement
func (db *migrationDatabase) executeMigrationStatement(ctx context.Context, statement string, migration dbMigration) error {
	if statement == "" {
		return nil
	}
	if err := db.executeStatement(ctx, statement); err != nil {
		return err
	}
	inAgreement, err := db.agreement.run(ctx)
	if err != nil {
		return err
	}
	if !inAgreement {
		return fmt.Errorf("%w (script %s)", errNoSchemaAgreement, migration.scriptName)
	}
	return nil
}

// logMigration writes the schema_migration row of migration.
//
// Java: Database.logMigration
func (db *migrationDatabase) logMigration(ctx context.Context, migration dbMigration, wasSuccessful bool) error {
	return db.executeStatement(ctx, fmt.Sprintf(insertMigration, db.table),
		wasSuccessful, migration.version, migration.scriptName, migration.script, time.Now())
}

// migrationTask is MigrationTask with consensus, Reaper's only use.
type migrationTask struct {
	database   *migrationDatabase
	repository migrationRepository
}

// migrate applies the repository's scripts above the keyspace's version, under the lead.
//
// Java: MigrationTask.migrate
func (t migrationTask) migrate(ctx context.Context) (err error) {
	log := logging.For(migrationTaskLogger)
	upToDate, version, err := t.databaseIsUpToDate(ctx)
	if err != nil {
		return err
	}
	if upToDate {
		log.Info(fmt.Sprintf("Keyspace %s is already up to date at version %d", t.database.keyspaceName, version))
		return nil
	}
	defer func() {
		// The lead is released with a fresh context, so that a cancelled run still releases it.
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		err = errors.Join(err, t.database.removeLeadOnMigrations(releaseCtx)) // nil when both are
	}()
	tookLead, err := t.database.takeLeadOnMigrations(ctx, t.repository.getLatestVersion())
	if !tookLead { // err is nil when it took the lead
		return err
	}
	upToDate, version, err = t.databaseIsUpToDate(ctx)
	if err != nil {
		return err
	}
	if upToDate {
		return nil
	}
	for _, migration := range t.repository.getMigrationsSinceVersion(version) {
		if err := t.database.execute(ctx, migration); err != nil {
			return err
		}
	}
	version, err = t.database.getVersion(ctx)
	if err != nil {
		return err
	}
	log.Info(fmt.Sprintf("Migrated keyspace %s to version %d", t.database.keyspaceName, version))
	return nil
}

// databaseIsUpToDate reports whether the keyspace is at the repository's latest version, and
// the version read.
//
// Java: MigrationTask.databaseIsUpToDate
func (t migrationTask) databaseIsUpToDate(ctx context.Context) (bool, int, error) {
	version, err := t.database.getVersion(ctx)
	if err != nil {
		return false, 0, err
	}
	return version >= t.repository.getLatestVersion(), version, nil
}

// agreementChecker is the Java driver's SchemaAgreementChecker on the schemaOptions values.
type agreementChecker struct {
	session   *gocql.Session
	timeout   time.Duration // advanced.control-connection.schema-agreement.timeout
	interval  time.Duration // advanced.control-connection.schema-agreement.interval
	warn      bool          // advanced.control-connection.schema-agreement.warn-on-failure
	logPrefix string        // the session name
}

// newAgreementChecker takes the durations as CassandraStorageFacade.overrideSchemaOptions passes
// them to the driver: timeout in seconds, interval in milliseconds (decoded as durations).
func newAgreementChecker(session *gocql.Session, schema config.SchemaOptions, sessionName string) agreementChecker {
	return agreementChecker{
		session:   session,
		timeout:   schema.AgreementTimeout,
		interval:  schema.AgreementInterval,
		warn:      schema.AgreementWarnOnFailure,
		logPrefix: sessionName,
	}
}

// run waits until every live node reports the same schema version. It returns false when the
// timeout passes first or a check fails, as the driver's result; an error only when ctx ends.
//
// Java: SchemaAgreementChecker.run, sendQueries, completeOrReschedule
func (c agreementChecker) run(ctx context.Context) (bool, error) {
	log := logging.For(agreementCheckerLogger)
	log.Debug(fmt.Sprintf("[%s] Checking schema agreement", c.logPrefix))
	if c.timeout == 0 {
		return false, nil
	}
	start := time.Now()
	deadline := start.Add(c.timeout)
	for {
		if now := time.Now(); now.After(deadline) { // Java: elapsed > timeout
			message := fmt.Sprintf("[%s] Schema agreement not reached after %s", c.logPrefix, nanoTimeFormat(now.Sub(start)))
			level := slog.LevelDebug
			if c.warn {
				level = slog.LevelWarn
			}
			log.Log(ctx, level, message)
			return false, nil
		}
		versions, err := c.schemaVersions(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			log.Debug(fmt.Sprintf("[%s] Error while checking schema agreement, completing now (false)", c.logPrefix),
				slog.String("error", err.Error()))
			return false, nil
		}
		if len(versions) == 1 {
			log.Debug(fmt.Sprintf("[%s] Schema agreement reached (%s), completing", c.logPrefix, versions[0]))
			return true, nil
		}
		log.Debug(fmt.Sprintf("[%s] Schema agreement not reached yet (%v), rescheduling in %s",
			c.logPrefix, versions, nanoTimeFormat(c.interval)))
		t := time.NewTimer(max(c.interval, 0))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return false, ctx.Err()
		}
	}
}

// schemaVersions reads system.local and system.peers on one live node and returns the distinct
// schema versions of the local node and of every live peer the driver knows.
func (c agreementChecker) schemaVersions(ctx context.Context) ([]string, error) {
	live := map[string]bool{} // host ID → up
	var node string
	for _, h := range c.session.GetHosts() {
		live[h.HostID()] = h.IsUp()
		if h.IsUp() {
			node = h.HostID() // any live node will do: the last one
		}
	}
	if node == "" {
		return nil, errors.New("no live node")
	}
	seen := map[string]bool{}
	var versions []string
	add := func(v string) {
		if !seen[v] {
			seen[v] = true
			versions = append(versions, v)
		}
	}
	var local gocql.UUID
	err := c.session.Query("SELECT schema_version FROM system.local WHERE key='local'").
		SetHostID(node).Consistency(gocql.One).ScanContext(ctx, &local)
	if err != nil {
		return nil, err
	}
	add(local.String())
	iter := c.session.Query("SELECT host_id, schema_version FROM system.peers").
		SetHostID(node).Consistency(gocql.One).IterContext(ctx)
	var hostID, version gocql.UUID
	for iter.Scan(&hostID, &version) {
		up, known := live[hostID.String()]
		if !known || !up {
			continue // Java: unknown or down peers are excluded
		}
		add(version.String())
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return versions, nil
}

// nanoTimeFormat formats a duration as the Java driver's NanoTime.format.
func nanoTimeFormat(d time.Duration) string {
	ns := d.Nanoseconds()
	const (
		hour   = int64(time.Hour)
		minute = int64(time.Minute)
		second = int64(time.Second)
		milli  = int64(time.Millisecond)
		micro  = int64(time.Microsecond)
	)
	switch {
	case ns >= hour:
		return fmt.Sprintf("%d h %d mn", ns/hour, ns%hour/minute)
	case ns >= minute:
		return fmt.Sprintf("%d mn %d s", ns/minute, ns%minute/second)
	case ns >= second:
		return fmt.Sprintf("%d.%d s", ns/second, ns%second/milli)
	case ns >= milli:
		return fmt.Sprintf("%d ms", ns/milli)
	case ns >= micro:
		return fmt.Sprintf("%d us", ns/micro)
	default:
		return fmt.Sprintf("%d ns", ns)
	}
}

// localHostAddress is InetAddress.getLocalHost().getHostAddress(): the host name resolved, an
// IPv4 address first as Java prefers by default.
func localHostAddress(ctx context.Context) (string, error) {
	name, err := os.Hostname()
	if err != nil {
		return "", err
	}
	return hostAddress(ctx, name, net.DefaultResolver.LookupIPAddr)
}

// hostAddress resolves name with lookup and returns its first IPv4 address, else its first one.
func hostAddress(ctx context.Context, name string, lookup func(context.Context, string) ([]net.IPAddr, error)) (string, error) {
	addrs, err := lookup(ctx, name)
	if err != nil {
		return "", err
	}
	for _, a := range addrs {
		if a.IP.To4() != nil {
			return a.IP.String(), nil
		}
	}
	if len(addrs) > 0 {
		return addrs[0].IP.String(), nil
	}
	return "", fmt.Errorf("no address for %s", name)
}

// internalName is the keyspace's name inside Cassandra, as the Java driver's
// CqlIdentifier.fromCql reads a configured name: a double-quoted name is taken as written
// (unquoted), any other is lower-cased.
func internalName(cql string) string {
	if len(cql) >= 2 && strings.HasPrefix(cql, `"`) && strings.HasSuffix(cql, `"`) {
		return strings.ReplaceAll(cql[1:len(cql)-1], `""`, `"`)
	}
	return strings.ToLower(cql)
}

// quoteName double-quotes an internal name for CQL.
func quoteName(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

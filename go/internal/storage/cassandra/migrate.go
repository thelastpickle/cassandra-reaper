package cassandra

// Java member                                              | Go member                    | Notes
// MigrationRepository("db/cassandra").getLatestVersion()  | LatestSchemaVersion          | Master ships 034_init_reaper_db.cql only.
// CassandraStorageFacade(...): version from node metadata | checkCassandraVersion        | Minimum over the hosts gocql knows. Deviation (spec decision "Cassandra 4.0+"): below 4.0 is refused (Java's precondition is 2.1+; the schema's additional_write_policy needs 4.0). Hosts whose version gocql could not read are left out.
// CassandraStorageFacade(...): REAPER_SKIP_SCHEMA_MIGRATION | MigrateOptions.SkipMigration | The caller reads the variable as Boolean.parseBoolean does (only "true", any case). Deviation: Java skips the whole manager; Go still refuses a keyspace that is missing or not at version 34, since that check protects Java's data.
// main session build: InvalidKeyspaceException            | Migrate (keyspace check)     | "Invalid keyspace <name>", the name as the driver resolves it (captured).
// MigrationManager.initializeAndUpgradeSchema             | Migrate                      |
// MigrationManager.initializeCassandraSchema              | Migrate                      | Same order: migration tables ensured, version read, then 34 → open, 0 → init. Deviation (spec): 1..33 and above 34 → SchemaVersionError (Java migrates the first and opens the second).
// MigrationManager: "You need to upgrade from Reaper 1.2.2" | SchemaVersionError          | Covered by the below-34 refusal.
// MigrationManager: "Keyspace %s already at schema version %d" | Migrate                  | Deviation: Java formats cassandra.getKeyspace(), an Optional, so it logs "Keyspace Optional[reaper_db] already…" (captured); Go logs the name alone.
// MigrationManager: running_reapers warning (15 <= version) | dropped: Go refuses versions below 34 |
// MigrationManager.migrate (one MigrationTask per version 16..34) | Migrate → migrationTask.migrate | Each of Java's iterations picks the same first script, 034; the first applies it, the others find version 34. Go runs one task and logs "Migrated keyspace %s to version 34" once (Java logs it for 16..34).
// MigrationManager.migrate: Class.forName("…cassandra.MigrationNNN") | dropped: never finds a class | Names the wrong package (the classes live in …cassandra.migrations).
// Migration016, Migration021, Migration024, Migration025, Migration034 | dropped: no code migrations | Spec decision; on Cassandra 4.0+ they leave the schema unchanged (testdata/java-schema: DESCRIBE equal).
// Config.enableConcurrentMigrations                       | dropped: Java never reads it | CAS-03.
// migration session "migration" + Uuids.random()         | Migrate (script session)     | Opened on the keyspace only to apply the script; the caller's session serves the checks.

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// LatestSchemaVersion is the schema version of Java master's keyspace, the only one Go opens.
const LatestSchemaVersion = 34

// Logger names of the Java classes ported here.
const (
	migrationManagerLogger = "io.cassandrareaper.storage.cassandra.MigrationManager"
	storageFacadeLogger    = "io.cassandrareaper.storage.cassandra.CassandraStorageFacade"
)

// MigrateOptions are what Migrate needs beyond the cassandra block.
type MigrateOptions struct {
	// Hostname is the leader_hostname written while this instance holds the migration lead
	// (Java: the local host's address); "" resolves the local host's address.
	Hostname string
	// LeadWait is the wait between two attempts to take the lead; 0 means Java's 10 s.
	LeadWait time.Duration
	// SkipMigration is REAPER_SKIP_SCHEMA_MIGRATION, read by the caller.
	SkipMigration bool
	// TLS is the client TLS configuration of the session that applies the script.
	TLS *tls.Config
}

// SchemaVersionError refuses a keyspace that is not at LatestSchemaVersion.
type SchemaVersionError struct {
	Keyspace string
	Found    int
	Want     int
}

func (e *SchemaVersionError) Error() string {
	if e.Found > e.Want {
		return fmt.Sprintf("keyspace %s is at schema version %d, newer than version %d that this Go Reaper knows; "+
			"start the Java Reaper release that migrated it, or a Go Reaper that knows version %d",
			e.Keyspace, e.Found, e.Want, e.Found)
	}
	return fmt.Sprintf("keyspace %s is at schema version %d; upgrade it with Java Reaper first, then start Go Reaper",
		e.Keyspace, e.Found)
}

// MigrateKeyspace is Migrate of the block's keyspace, on a session of its own.
//
// Java: CassandraStorageFacade.<ctor> (MigrationManager.initializeAndUpgradeSchema)
func MigrateKeyspace(ctx context.Context, cfg config.Cassandra, opts MigrateOptions) error {
	session, err := NewSession(cfg, SessionOptions{SessionName: "migration-" + randomUUID(), NoKeyspace: true, TLS: opts.TLS})
	if err != nil {
		return err
	}
	defer session.Close()
	return Migrate(ctx, session, cfg, cfg.SessionKeyspaceName, opts)
}

// Migrate opens keyspace only at LatestSchemaVersion: it initialises an empty keyspace with
// Java's script and the rows Java's migration library writes, and refuses a missing keyspace,
// any other version, and a storage cluster below Cassandra 4.0. session may be opened with or
// without a keyspace (Java's "migration-" session has none); cfg is the cassandra block, for the
// session that applies the script.
//
// Java: MigrationManager.initializeCassandraSchema
func Migrate(ctx context.Context, session *gocql.Session, cfg config.Cassandra, keyspace string, opts MigrateOptions) error {
	if err := checkCassandraVersion(session); err != nil {
		return err
	}
	ks := internalName(keyspace)
	if err := checkKeyspaceExists(ctx, session, ks); err != nil {
		return err
	}
	if opts.SkipMigration {
		logging.For(storageFacadeLogger).Info("Skipping schema migration as requested.")
		return checkSkippedVersion(ctx, session, ks)
	}

	sessionName := "migration-" + randomUUID()
	database, err := newMigrationDatabase(ctx, session, keyspace, false, cfg.Schema, sessionName, opts)
	if err != nil {
		return err
	}
	currentVersion, err := database.getVersion(ctx)
	if err != nil {
		return err
	}
	repository := newMigrationRepository()
	log := logging.For(migrationManagerLogger)
	switch {
	case currentVersion == repository.getLatestVersion():
		log.Info(fmt.Sprintf("Keyspace %s already at schema version %d", ks, currentVersion))
		return nil
	case currentVersion != 0:
		return &SchemaVersionError{Keyspace: ks, Found: currentVersion, Want: LatestSchemaVersion}
	}

	log.Warn(fmt.Sprintf("Starting db migration from %d to %d…", currentVersion, repository.getLatestVersion()))
	if err := applyScript(ctx, cfg, keyspace, opts, repository); err != nil {
		return err
	}
	log.Info(fmt.Sprintf("Migrated keyspace %s to version %d", keyspace, repository.getLatestVersion()))
	return nil
}

// applyScript runs the migration task on a session opened on the keyspace, as each iteration of
// Java's MigrationManager.migrate does on its own "migration" session.
//
// Java: MigrationManager.migrate
func applyScript(ctx context.Context, cfg config.Cassandra, keyspace string, opts MigrateOptions,
	repository migrationRepository) error {
	sessionName := "migration" + randomUUID()
	session, err := NewSession(cfg, SessionOptions{SessionName: sessionName, Keyspace: internalName(keyspace), TLS: opts.TLS})
	if err != nil {
		return err
	}
	defer session.Close()
	database, err := newMigrationDatabase(ctx, session, keyspace, true, cfg.Schema, sessionName, opts)
	if err != nil {
		return err
	}
	return migrationTask{database: database, repository: repository}.migrate(ctx)
}

// checkCassandraVersion refuses a storage cluster with a node below Cassandra 4.0.
//
// Java: CassandraStorageFacade(...) (version), MigrationManager.initializeCassandraSchema (precondition)
func checkCassandraVersion(session *gocql.Session) error {
	var versions []nodeVersion
	for _, h := range session.GetHosts() {
		v := h.Version()
		versions = append(versions, nodeVersion{v.Major, v.Minor, v.Patch})
	}
	return checkNodeVersions(versions)
}

// nodeVersion is a node's Cassandra version as gocql reads it; zero when gocql could not.
type nodeVersion struct{ major, minor, patch int }

// compareNodeVersions orders versions by major, minor, then patch.
func compareNodeVersions(a, b nodeVersion) int {
	return cmp.Or(cmp.Compare(a.major, b.major), cmp.Compare(a.minor, b.minor), cmp.Compare(a.patch, b.patch))
}

// checkNodeVersions refuses versions whose lowest known one is below 4.0; unknown (zero) versions
// are left out.
func checkNodeVersions(versions []nodeVersion) error {
	known := slices.DeleteFunc(slices.Clone(versions), func(v nodeVersion) bool { return v == nodeVersion{} })
	if len(known) == 0 {
		return errors.New("cannot read the Cassandra version of the storage cluster")
	}
	lowest := slices.MinFunc(known, compareNodeVersions)
	if lowest.major < 4 {
		return fmt.Errorf("Cassandra %d.%d.%d is too old for Reaper's schema: "+ //lint:ignore ST1005 starts with a product name
			"every node of the storage cluster must run Cassandra 4.0 or later", lowest.major, lowest.minor, lowest.patch)
	}
	return nil
}

// checkKeyspaceExists returns the Java driver's error for a keyspace that does not exist.
func checkKeyspaceExists(ctx context.Context, session *gocql.Session, ks string) error {
	var name string
	err := session.Query("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?", ks).
		Consistency(gocql.One).ScanContext(ctx, &name)
	if errors.Is(err, gocql.ErrNotFound) {
		return errors.New("Invalid keyspace " + ks) // the Java driver's InvalidKeyspaceException text
	}
	return err
}

// checkSkippedVersion is the check Go keeps when the migration is skipped: the keyspace must be
// at LatestSchemaVersion.
func checkSkippedVersion(ctx context.Context, session *gocql.Session, ks string) error {
	var tables int
	if err := session.Query("SELECT count(*) FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
		ks, schemaCF).Consistency(gocql.One).ScanContext(ctx, &tables); err != nil {
		return err
	}
	version := 0
	if tables > 0 {
		var err error
		if version, err = readSchemaVersion(ctx, session, quoteName(ks)+"."+schemaCF); err != nil {
			return err
		}
	}
	switch {
	case version == 0:
		return fmt.Errorf("keyspace %s has no Reaper schema and REAPER_SKIP_SCHEMA_MIGRATION is set: "+
			"unset it so that Reaper initialises the keyspace", ks)
	case version != LatestSchemaVersion:
		return &SchemaVersionError{Keyspace: ks, Found: version, Want: LatestSchemaVersion}
	}
	return nil
}

// randomUUID is Uuids.random() as text. crypto/rand never fails since Go 1.24, so neither does
// MustRandomUUID.
func randomUUID() string {
	return gocql.MustRandomUUID().String()
}

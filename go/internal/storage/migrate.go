package storage

// Java member                               | Go member                   | Notes
// SqliteMigrationManager.LATEST_VERSION     | LatestVersion               | Guarded by a test against the Java source and the embedded files.
// SqliteMigrationManager.initializeSchema   | Migrate                     | Same branches and log lines. Each statement runs in autocommit, no transaction, as in Java.
// SqliteMigrationManager.getCurrentVersion  | currentVersion              | sqlite_master lookup replaces JDBC getMetaData().getTables; NULL MAX(version) reads as 0 like getInt.
// SqliteMigrationManager.runMigration       | runMigration                | Statement split is splitStatements. Version row inserted with time.Now().UnixMilli().
// (inline split + comment strip)            | splitStatements             | Java trim() strips chars <= ' '; strings.TrimSpace also strips Unicode spaces, which the migration files never contain.
// SqliteMigrationManager.loadMigrationSql   | loadMigrationSQL            | Reads the embedded copy; lines joined with "\n" like BufferedReader.lines(), dropping \r and the final line break.
// /db/sqlite/*.sql resources                | migrationsFS                | Embedded byte-for-byte copy, guarded by TestMigrations_matchJavaCopy.

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// sqliteMigrationManagerLogger is the Java logger name of the code ported from SqliteMigrationManager.
const sqliteMigrationManagerLogger = "io.cassandrareaper.storage.sqlite.SqliteMigrationManager"

// LatestVersion is the newest schema version, Java's SqliteMigrationManager.LATEST_VERSION.
const LatestVersion = 1

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migrate initializes or upgrades the schema to LatestVersion. It is also what the
// schema-migration subcommand runs. A database at or above LatestVersion is left untouched.
//
// Java: SqliteMigrationManager.initializeSchema
func Migrate(ctx context.Context, db *sql.DB) error {
	// Enable foreign key support in SQLite
	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		return err
	}

	current, err := currentVersion(ctx, db)
	if err != nil {
		return err
	}

	log := logging.For(sqliteMigrationManagerLogger)
	switch {
	case current == 0:
		log.Info(fmt.Sprintf("Initializing new SQLite schema version %d", LatestVersion))
		if err := runMigration(ctx, db, 1); err != nil {
			return err
		}
		log.Info("SQLite schema initialization complete")
	case current < LatestVersion:
		log.Info(fmt.Sprintf("Upgrading SQLite schema from version %d to %d", current, LatestVersion))
		for v := current + 1; v <= LatestVersion; v++ {
			if err := runMigration(ctx, db, v); err != nil {
				return err
			}
		}
		log.Info("SQLite schema upgrade complete")
	default:
		log.Debug(fmt.Sprintf("SQLite schema is up to date (version %d)", current))
	}
	return nil
}

// currentVersion returns MAX(version) from schema_version, or 0 when the table is missing or empty.
//
// Java: SqliteMigrationManager.getCurrentVersion
func currentVersion(ctx context.Context, db *sql.DB) (int, error) {
	var tables int
	if err := db.QueryRowContext(ctx,
		"SELECT count(*) FROM sqlite_master WHERE type='table' AND name='schema_version'").Scan(&tables); err != nil {
		return 0, err
	}
	if tables == 0 {
		return 0, nil // Schema not yet initialized
	}
	var v sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT MAX(version) as version FROM schema_version").Scan(&v); err != nil {
		return 0, err
	}
	return int(v.Int64), nil
}

// runMigration executes one migration file statement by statement, then records its version.
//
// Java: SqliteMigrationManager.runMigration
func runMigration(ctx context.Context, db *sql.DB, version int) error {
	migrationFile := fmt.Sprintf("/db/sqlite/%03d_init_schema.sql", version)
	log := logging.For(sqliteMigrationManagerLogger)
	log.Info(fmt.Sprintf("Running migration: %s", migrationFile))

	text, ok := loadMigrationSQL(version)
	if !ok {
		return errors.New("Migration file not found: " + migrationFile)
	}

	statements := splitStatements(text)
	for _, stmt := range statements {
		log.Debug(fmt.Sprintf("Executing SQL statement: %s", stmt[:min(60, len(stmt))]))
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			log.Error(fmt.Sprintf("Failed to execute SQL statement: %s", stmt), "error", err)
			return err
		}
	}
	log.Debug(fmt.Sprintf("Executed %d SQL statements successfully", len(statements)))

	// Record the migration version
	if _, err := db.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO schema_version (version, applied_at) VALUES (%d, %d)",
			version, time.Now().UnixMilli())); err != nil {
		return err
	}

	log.Info(fmt.Sprintf("Migration %d completed successfully", version))
	return nil
}

// loadMigrationSQL returns the embedded migration text with lines joined by "\n", the way
// Java's BufferedReader.lines() joined with "\n" does. ok is false when the file is missing.
//
// Java: SqliteMigrationManager.loadMigrationSql
func loadMigrationSQL(version int) (string, bool) {
	raw, err := fs.ReadFile(migrationsFS, fmt.Sprintf("migrations/%03d_init_schema.sql", version))
	if err != nil {
		return "", false
	}
	lines := strings.Split(string(raw), "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1] // lines() yields no element after a final line break
	}
	for i, l := range lines {
		lines[i] = strings.TrimSuffix(l, "\r")
	}
	return strings.Join(lines, "\n"), true
}

// splitStatements splits on ';' and drops comment-only and blank lines from each chunk, keeping
// non-empty chunks. Inline comments stay. Like Java, a ';' inside a string or comment would split
// too; the migration files never contain one.
//
// Java: SqliteMigrationManager.runMigration (statement split)
func splitStatements(text string) []string {
	var out []string
	for _, chunk := range strings.Split(text, ";") {
		var b strings.Builder
		for _, line := range strings.Split(chunk, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed != "" && !strings.HasPrefix(trimmed, "--") {
				b.WriteString(line)
				b.WriteString("\n")
			}
		}
		if s := strings.TrimSpace(b.String()); s != "" {
			out = append(out, s)
		}
	}
	return out
}

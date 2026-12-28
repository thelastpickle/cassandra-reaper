package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	_ "modernc.org/sqlite" // registers the "sqlite" driver

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// memoryDSN is a private in-memory database. foreign_keys is also set in the DSN so any
// connection the pool opens has it, not only the one Migrate ran on.
const memoryDSN = "file::memory:?cache=private&_pragma=foreign_keys(1)"

// DB is an open, migrated reaper.db.
type DB struct {
	SQL  *sql.DB // single connection, foreign_keys on
	Path string  // absolute path of reaper.db; "" when in-memory

	// mu is Java's synchronized (connection). The single connection already serializes
	// statements; mu keeps Java's atomicity across the statements of one DAO method.
	mu sync.Mutex
}

// Open opens dir/reaper.db, creating dir and the file if missing, or a private in-memory
// database when dir is empty, and migrates it to LatestVersion.
//
// The pool holds exactly one connection that never expires (SetMaxOpenConns(1),
// SetMaxIdleConns(1), SetConnMaxLifetime(0)). That keeps Java's single autocommit connection
// semantics: statements are serialized, and an in-memory database is never lost to pool
// recycling, since each new in-memory connection would be a new, empty database.
//
// Java: MemoryStorageFacade.<ctor> (SQLite part; the EclipseStore migration is dropped)
func Open(dir string) (*DB, error) {
	log := logging.For(memoryStorageFacadeLogger)
	d := &DB{}
	var dsn string
	if dir == "" {
		log.Info("Using in-memory SQLite mode (volatile - data lost on restart)")
		dsn = memoryDSN
	} else {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return nil, initError(err)
		}
		if _, err := os.Stat(abs); os.IsNotExist(err) {
			if err := os.MkdirAll(abs, 0o755); err != nil { //nolint:gosec // G301: what Java's File.mkdirs gives with umask 022
				return nil, initError(err)
			}
			log.Info(fmt.Sprintf("Created storage directory: %s", abs))
		}
		d.Path = filepath.Join(abs, "reaper.db")
		log.Info(fmt.Sprintf("Using persistent SQLite mode: %s", d.Path))
		// A plain path, like Java's "jdbc:sqlite:" + path: with a "file:" prefix the path would be
		// read as a URI, and '#' or '%' in a directory name would open a different file.
		dsn = d.Path + "?_pragma=foreign_keys(1)"
	}

	db, err := sql.Open("sqlite", dsn)
	if err == nil {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		db.SetConnMaxLifetime(0)
		if err = db.Ping(); err == nil { //nolint:noctx // Open takes no ctx, and Migrate below runs under context.Background() too
			err = Migrate(context.Background(), db)
		}
		if err != nil {
			_ = db.Close()
		}
	}
	if err != nil {
		return nil, initError(err)
	}
	d.SQL = db
	return d, nil
}

// initError wraps err with Java's RuntimeException message.
func initError(err error) error {
	//lint:ignore ST1005 the text is Java's exception message
	return fmt.Errorf("Failed to initialize SQLite storage: %w", err)
}

// Close closes the database.
func (d *DB) Close() error {
	return d.SQL.Close()
}

// queryRows runs query and reads every row with scan; no row gives an empty, non-nil slice. Any
// failure returns no rows and an error with Java's message. query must be one of this package's
// constants, with its values in args. It does not take db.mu: that is left to the caller.
func queryRows[T any](ctx context.Context, db *DB, scan func(*sql.Rows) (T, error), javaMsg, query string, args ...any) ([]T, error) {
	rows, err := db.SQL.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, sqlError(javaMsg, err)
	}
	defer rows.Close()
	found := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, sqlError(javaMsg, err)
		}
		found = append(found, v)
	}
	if err := rows.Err(); err != nil {
		return nil, sqlError(javaMsg, err)
	}
	return found, nil
}

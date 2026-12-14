package storage

import "testing"

// forEachStore runs f as two subtests: on an in-memory database and on a file database.
func forEachStore(t *testing.T, f func(t *testing.T, db *DB)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { f(t, openT(t, "")) })
	t.Run("file", func(t *testing.T) { f(t, openT(t, t.TempDir())) })
}

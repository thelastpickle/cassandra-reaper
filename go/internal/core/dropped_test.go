package core

import "testing"

// Java core tests that cover dropped features. Kept as skips so the dropped list stays visible
// (tickets README, "Ported tests").

func TestLongCollectionSqlType_testGetValue(t *testing.T) {
	t.Skip("dropped: Cassandra storage (LongCollectionSqlType is a Cassandra driver type; SQLite is the only store)")
}

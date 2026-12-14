package storage

import "testing"

// Java storage.sqlite tests that cover the dropped EclipseStore-to-SQLite migration. Kept as skips
// so the dropped list stays visible (tickets README, "Ported tests").

const droppedEclipseStore = "dropped: EclipseStore migration (RGO-07 out of scope; RGO-03 guards against EclipseStore data)"

func TestEclipseStoreToSqliteMigrationTest_testNoMigrationWhenNoEclipseStoreData(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateEmptyStorage(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateSingleCluster(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateClusterWithRepairUnit(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateCompleteDataSet(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrationIdempotency(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testBackupCreated(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateMultipleClusters(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateRepairRunAllStates(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateRepairSegmentAllStates(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateClusterWithEmptySeedHosts(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateDiagEventSubscriptions(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateRepairSegments(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateClusterWithJmxCredentials(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testMigrateNullRootDoesNotCrash(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testBackupIncludesAllArtifactsAfterNullRoot(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreToSqliteMigrationTest_testNullRootMigrationIsIdempotent(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreVersionCompatibilityTest_testBasicWriteRead(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreVersionCompatibilityTest_testImmutableSetSerialization(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreVersionCompatibilityTest_testMigrationScenario(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestEclipseStoreVersionCompatibilityTest_testGuavaVersion(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

func TestRealWorldMigrationTest_testRealWorldMigrationWithImmutableSet(t *testing.T) {
	t.Skip(droppedEclipseStore)
}

# RGO-08: Cluster and RepairUnit DAOs

**Estimate:** 1.5d · **Depends on:** RGO-04, RGO-07 · **Spec:** Architecture → Storage, Goal 4 (existing data carries over)

## Scope
`internal/storage/cluster_dao.go`, `internal/storage/repair_unit_dao.go`, with plain SQL and no ORM.

Port the behavior of:
- `storage/cluster/MemoryClusterDao.java` (implements `IClusterDao`): `getClusters`,
  `addCluster`, `updateCluster`, `addClusterAssertions`, `getCluster` (what happens when it
  is missing: Java throws `IllegalArgumentException`; map that to a typed `ErrNotFound`),
  and `deleteCluster`. The cascade order matters: which schedules, runs, units, and event
  subscriptions are deleted, and what makes deletion refuse (e.g. active schedules or runs).
  Copy the exact checks.
- `storage/repairunit/MemoryRepairUnitDao.java` (implements `IRepairUnitDao`): `addRepairUnit`,
  `getRepairUnit(id)`, `getRepairUnit(builder)` (lookup by all identifying fields; copy exactly
  which fields are compared and how sets are compared), and `updateRepairUnit`.
- Column mapping per `001_init_schema.sql`. `cluster.jmx_username`/`jmx_password` are read and
  written through unchanged (Go never uses them), so a rollback to Java keeps them.
- `cluster.properties` JSON: match the Jackson output of `ClusterProperties` field for field.
- `cluster.seed_hosts` JSON array; `cluster.state` by name; `last_contact` in millis.

Define Go interfaces mirroring `IClusterDao` and `IRepairUnitDao`, so the engine ports and the
test harness keep Java's shape.

## Tests
Port `src/server/src/test/java/io/cassandrareaper/storage/cluster/MemoryClusterDaoTest.java`.
Add unit DAO tests covering `getRepairUnit(builder)` matching rules, with sets in different orders.

## Acceptance criteria
- Ported tests pass against an in-memory DB and against a file DB.
- A row written by Java (fixture from RGO-12, or a hand-built row using Java's encoding) reads back with every field equal.

## Implementation notes (done)
- Enums are stored with `String()` and parsed with `Parse*`. That includes `RepairParallelism`:
  its `Name()` is Cassandra's wire value, not the Java name.
- The fixture generators need the 5.2.0-SNAPSHOT jar:
  `mvn -pl src/server package -DskipTests -Denforcer.skip=true`.

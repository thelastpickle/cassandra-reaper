# SQLite compatibility fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`fixture.json` records what Java's SQLite storage does, so the Go storage can be checked against it:

- `schema`: the `sqlite_master` rows (`type`, `name`, `tbl_name`, `sql`) after
  `SqliteMigrationManager.initializeSchema` on a fresh database. The `sql` text is what SQLite
  stores, so it also pins how Java splits and strips the migration file.
- `foreign_keys`: `PRAGMA foreign_keys` on a fresh `sqlite-jdbc` connection (0: the driver default is
  off) and after `initializeSchema` (1: Java turns it on explicitly).
- `uuids`: `UuidUtil.toBytes` as lower-case hex.
- `json_string_sets`, `json_string_maps`, `json_uuid_lists`: `SqliteHelper.toJson` (Jackson) text for
  `TreeSet<String>`, `TreeMap<String, String>` and `List<UUID>`. `items` and `entries` are in the
  order Java iterated them. The strings cover Jackson's escaping: quotes, backslashes, control
  characters (`\u001F` with upper-case hex), DEL, `<>&`, U+2028/U+2029 and non-ASCII, all written raw.
- `timestamps_read`: whether `SqliteHelper.fromEpochMilli` returns a value (`> 0`, not `!= null`).
- `local_dates_write`, `local_dates_read`: `MemoryClusterDao`'s `last_contact` formulas. `MIN` is
  `LocalDate.MIN`, whose millis overflow `long` exactly as Go's `int64` does.

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong.

## Regenerating

`SqliteCompatFixture.java` declares `package io.cassandrareaper.storage.sqlite`. It is compiled together
with the current sources of the classes it calls, against the shaded jar for everything else
(Jackson, `sqlite-jdbc`, the Cassandra driver's `UUIDs`, and the migration resource). The jar must be
recent enough to contain `org.sqlite.JDBC` and `/db/sqlite/001_init_schema.sql`; rebuild it after a
change under `src/server/src/main/resources/db/sqlite/`. From the repository root:

```bash
# Only if the jar is missing or predates the SQLite storage. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
S=src/server/src/main/java/io/cassandrareaper/storage/sqlite
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" \
  $S/SqliteMigrationManager.java $S/SqliteHelper.java $S/UuidUtil.java \
  go/internal/storage/testdata/sqlitecompat/SqliteCompatFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.storage.sqlite.SqliteCompatFixture go/internal/storage/testdata/sqlitecompat/fixture.json
```

The program writes the file given as its argument. Logback logs go to stdout and are not part of the
fixture. The random and time-based UUIDs change on every run; everything else is stable.

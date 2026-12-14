# RGO-07 SQLite Bootstrap, Migrations, Encodings Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `internal/storage` can open (or create) a `reaper.db` exactly the way Java's
`MemoryStorageFacade` does, migrate it with a port of `SqliteMigrationManager`, and encode and
decode every column type the same way Java's `UuidUtil`, `SqliteHelper` and the Memory DAOs do.

**Architecture:**
- `Open` mirrors the SQLite part of the `MemoryStorageFacade` constructor:
  - In-memory or `dir/reaper.db`.
  - One connection, autocommit.
  - Calls `Migrate`.
- `Migrate` is a branch-for-branch port of `SqliteMigrationManager.initializeSchema`, including
  its naive split on `;` and its comment-line stripping. Because of that, the SQL stored in
  `sqlite_master` is identical to what Java stores.
- Encoders are small unexported functions in `encode.go`, used by the DAO tickets (RGO-08 to 10).
- A Java fixture generator, run against the shaded jar as in RGO-06, records:
  - Java's schema (`sqlite_master`);
  - the `foreign_keys` setting;
  - golden encoder outputs.

The Go tests compare against that fixture.

**Tech Stack:**
- Go 1.26 (`go.mod`): `database/sql`, `embed`, `encoding/json`, `log/slog`.
- `modernc.org/sqlite` (allowed dependency).
- Fixture generator: Java 17 against `src/server/target/cassandra-reaper-3.7.0-SNAPSHOT.jar`.

**Spec:** `go/docs/tickets/RGO-07-sqlite-bootstrap.md`, the conventions in
`go/docs/tickets/README.md`, and the design spec `go/docs/specs/2026-12-07-go-rewrite-design.md`
(SQLite path, "rollback to Java stays possible").

Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/sqlite/SqliteMigrationManager.java`
- `src/server/src/main/java/io/cassandrareaper/storage/sqlite/SqliteHelper.java`
- `src/server/src/main/java/io/cassandrareaper/storage/sqlite/UuidUtil.java`
- `src/server/src/main/java/io/cassandrareaper/storage/MemoryStorageFacade.java`, lines 70-120
  (constructor)
- `src/server/src/main/java/io/cassandrareaper/storage/JsonParseUtils.java`
- `src/server/src/test/java/io/cassandrareaper/storage/sqlite/SqliteHelperTest.java`
- Encoding call sites, for reference: `MemoryClusterDao.java:116-120` (last_contact),
  `MemoryRepairScheduleDao.java:356-368` (run_history, last_run).

## Global Constraints

- **Branch:** `rgo-07-sqlite-bootstrap`, already created from `go-rewrite`, with this plan
  committed. Commit per task, with messages in the style `go/storage: ... (RGO-07)`.
- **Package:** `go/internal/storage` (`package storage`). It may import `internal/core`.
- **Dependency:** add `modernc.org/sqlite`. Pick the newest release whose own `go` directive is
  ≤ 1.26, so that `go.mod` stays at `go 1.26`. Check that `go.mod` still says `go 1.26` after
  `go mod tidy`. Nothing else outside the standard library.
- **Translation markers:**
  - Put `// Java: SqliteMigrationManager.<method>` (or `SqliteHelper.<method>`,
    `UuidUtil.<method>`, `MemoryStorageFacade.<ctor>`) above each ported function.
  - `migrate.go` and `encode.go` open with a `// Java member | Go member | Notes` parity table,
    in the style of `internal/core/segment.go`.
- **Logging:** `log/slog` via `slog.Default()`. Messages are rendered with `fmt.Sprintf` so the
  text is identical to Java's, at the same level:
  - Info: `Using in-memory SQLite mode (volatile - data lost on restart)`
  - Info: `Created storage directory: %s`
  - Info: `Using persistent SQLite mode: %s`
  - Info: `Initializing new SQLite schema version %d`
  - Info: `SQLite schema initialization complete`
  - Info: `Upgrading SQLite schema from version %d to %d`
  - Info: `SQLite schema upgrade complete`
  - Debug: `SQLite schema is up to date (version %d)`
  - Info: `Running migration: %s`
  - Info: `Migration %d completed successfully`
  - Debug: `Executed %d SQL statements successfully`
- **Error text:** a missing migration returns an error whose message is
  `Migration file not found: /db/sqlite/%03d_init_schema.sql`.
- **Null conventions (from RGO-04's `internal/core`):**
  - The zero `core.UUID` stands for Java `null`.
  - The zero `time.Time` stands for `null` (`DateTime`) and for `LocalDate.MIN` (`Cluster.LastContact`).
  - Empty and nil slices and maps are the same.

## Decisions made in this plan (builder's calls)

1. **`foreign_keys` is ON.** Java's `initializeSchema` runs `PRAGMA foreign_keys = ON` on its
   single connection. The `sqlite-jdbc` 3.47.1.0 default is off, so the explicit PRAGMA is what
   counts. Go sets it in two places:
   - in the DSN (`_pragma=foreign_keys(1)`), so any reopened pooled connection also has it;
   - in the ported `Migrate`, as Java does.

   The fixture records Java's value on both a fresh connection and an initialized one.
2. **One connection.** Use `SetMaxOpenConns(1)`, `SetMaxIdleConns(1)` and
   `SetConnMaxLifetime(0)`. This keeps Java's single-connection serialization. It also means an
   in-memory database is never dropped by pool recycling. Document this on `Open`.
3. **No transaction around a migration.** Java runs each statement in autocommit, then inserts
   the version row. Go does the same: one `ExecContext` per statement, no `BEGIN`. A failure
   leaves a partial schema and no version row. That is safe because every statement is
   `IF NOT EXISTS`.
4. **Latest version.** Java hard-codes `LATEST_VERSION = 1`. Go uses `const LatestVersion = 1`,
   with two guard tests:
   - it equals the number of embedded `NNN_init_schema.sql` files, and they are contiguous
     from 001;
   - it equals Java's `LATEST_VERSION`, read from the Java source with the regex
     `LATEST_VERSION = (\d+);`.
5. **Write order of JSON sets and maps.** Java writes them in the caller's `Set`/`Map`
   iteration order (often `HashSet`). Go core keeps sets sorted and deduplicated, so Go writes
   sorted arrays, and map keys sorted (as `encoding/json` does). Readers never depend on order.
   - **Note for RGO-08:** Java's `getRepairUnit(Builder)` compares JSON text. The Go DAO must
     match on set equality, not on text, or it won't find rows that Java wrote.
6. **JSON text must match Jackson byte for byte for the same input order.** This needs a small
   Jackson-compatible string writer, because `encoding/json` escapes `<>&`, U+2028 and U+2029,
   and Jackson doesn't. The golden fixture settles the exact escapes.
7. **Zero UUID equals NULL.** A UUID column holding the zero UUID is written as NULL, and a
   16-byte all-zero BLOB reads back as zero, which means null in Go. Java would keep a non-null
   `UUID(0,0)`, but Java never writes one.
8. **Out-of-range versions.** A database whose version is above `LatestVersion` (written by a
   newer Java) logs the debug "up to date" message and proceeds, exactly like Java. Refusing to
   start is RGO-03's call.

## Review Focus

1. **A Java-created database opened by Go.** No statement runs, and no extra `schema_version`
   row is written. (Task 1: `TestOpen_existingDatabaseIsNoOp`; Task 2:
   `TestMigrate_schemaMatchesJava`.)
2. **Cascade delete.** Deleting a `repair_run` must delete its `repair_segment` rows. If
   `foreign_keys` were off, segments would be orphaned and the later DAOs would return ghost
   segments. (Task 1: `TestOpen_foreignKeysEnforced`.)
3. **A 0-byte `reaper.db`,** for example left behind by a crashed first start. It must be
   initialized, not rejected. (Task 1: `TestOpen_emptyFileCreatesSchema`.)
4. **Timestamps at or below 0, and dates at or before 1970-01-01.** They read as absent,
   because Java uses `> 0`, not `!= null`. A `last_contact` of `LocalDate.MIN` is written as
   Java's overflowed `long`. (Task 3: `TestEncode_timestampsMatchJava`,
   `TestEncode_localDatesMatchJava`.)
5. **Strings with quotes, backslashes, control characters, `<>&`, U+2028 and non-ASCII** in
   sets and maps. They must produce Jackson's exact text, or text comparisons and a rollback to
   Java read different values. (Task 3: `TestEncode_jsonMatchesJava`.)

## File Structure

```
go/
  go.mod, go.sum                                   modify: add modernc.org/sqlite
  internal/storage/
    db.go                                          create: DB, Open, Close (MemoryStorageFacade ctor)
    db_test.go                                     create: Open behavior tests
    migrate.go                                     create: Migrate, currentVersion, runMigration, splitStatements, LatestVersion
    migrate_test.go                                create: migration tests, byte-equality and version guards
    migrations/001_init_schema.sql                 create: byte copy of src/server/src/main/resources/db/sqlite/001_init_schema.sql
    encode.go                                      create: column encoders and decoders
    encode_test.go                                 create: ported SqliteHelperTest and UuidUtil tests
    java_fixture_test.go                           create: tests against the Java fixture
    dropped_test.go                                create: skipped EclipseStore tests
    testdata/sqlitecompat/SqliteCompatFixture.java create: Java fixture generator
    testdata/sqlitecompat/README.md                create: how to regenerate
    testdata/sqlitecompat/fixture.json             create: generated, checked in
```

---

### Task 1: Open and Migrate

**Files:**
- Create: `go/internal/storage/db.go`, `go/internal/storage/migrate.go`,
  `go/internal/storage/migrations/001_init_schema.sql`
- Test: `go/internal/storage/db_test.go`, `go/internal/storage/migrate_test.go`
- Modify: `go/go.mod`, `go/go.sum`

**Interfaces:**
- Produces, for RGO-08 onwards and RGO-43's `schema-migration` subcommand:

  ```go
  type DB struct {
      SQL  *sql.DB // single connection, foreign_keys on
      Path string  // absolute path of reaper.db; "" when in-memory
  }
  func Open(dir string) (*DB, error)                    // creates dir, opens, migrates
  func (d *DB) Close() error
  func Migrate(ctx context.Context, db *sql.DB) error  // Java initializeSchema
  const LatestVersion = 1
  func currentVersion(ctx context.Context, db *sql.DB) (int, error)
  func splitStatements(sql string) []string             // Java runMigration's split + comment strip
  ```

- [ ] **Step 1: Copy the migration and write the failing tests**

  Copy the migration byte for byte:
  `cp src/server/src/main/resources/db/sqlite/001_init_schema.sql go/internal/storage/migrations/`.

  Tests in `migrate_test.go`:
  - **`TestMigrations_matchJavaCopy`**
    - The set of `*.sql` names in `migrations/` equals the set in
      `../../../src/server/src/main/resources/db/sqlite`.
    - Each embedded file is `bytes.Equal` to its Java original.
    - The failure message says to re-copy the files.
  - **`TestLatestVersion_matchesFilesAndJava`**
    - The embedded names are exactly `001_init_schema.sql` … `%03d` of `LatestVersion`.
    - `LatestVersion` equals the integer matched by `LATEST_VERSION = (\d+);` in
      `../../../src/server/src/main/java/io/cassandrareaper/storage/sqlite/SqliteMigrationManager.java`.
  - **`TestSplitStatements`**
    - Input `"-- c\nCREATE TABLE a (x INT, -- inline\n y INT);\n\n-- only comment\n;CREATE INDEX i ON a(x);\n"`.
    - Output: exactly `"CREATE TABLE a (x INT, -- inline\n y INT)"` and `"CREATE INDEX i ON a(x)"`.
    - Inline comments are kept. Comment-only and blank chunks are dropped.
  - **`TestMigrate_freshThenNoOp`**
    - On an in-memory database, `Migrate` creates all 6 tables from `001`.
    - `schema_version` holds one row `(1, applied_at)`, with
      `before.UnixMilli() <= applied_at <= after.UnixMilli()`.
    - A second `Migrate` leaves exactly one row.
  - **`TestMigrate_upgradesFromLowerVersion`**
    - Insert `schema_version (0, 1)`. Java reads MAX(version)=0 as uninitialized, so this takes
      the fresh path.
    - Assert that version 1 is then recorded once.

  Tests in `db_test.go`:
  - **`TestOpen_inMemoryIsPrivate`:** two `Open("")` calls. A row inserted into `cluster`
    through one is not visible through the other, and `Path == ""`.
  - **`TestOpen_createsDirectoryAndFile`:** `Open(filepath.Join(t.TempDir(), "a", "b"))` creates
    the directories and `reaper.db`. `Path` is absolute and ends in `reaper.db`.
  - **`TestOpen_existingDatabaseIsNoOp`:** open, close, reopen the same dir. There is one
    `schema_version` row, and its `applied_at` is unchanged.
  - **`TestOpen_emptyFileCreatesSchema`:** create a 0-byte `reaper.db`, then `Open`. The schema
    exists at version 1.
  - **`TestOpen_foreignKeysEnforced`:**
    - `PRAGMA foreign_keys` returns 1.
    - Inserting a `repair_segment` with an unknown `run_id` fails.
    - Deleting a `repair_run` cascades to its segments. Insert the minimal unit, run and
      segment rows with `NOT NULL` columns filled.
    - After `d.SQL.Conn` is closed and re-acquired, `foreign_keys` is still 1.

- [ ] **Step 2: Run them and see them fail**

  Run: `cd go && go test ./internal/storage/ -run 'TestMigrations|TestLatestVersion|TestSplit|TestMigrate|TestOpen' -v`

  Expected: build failure (`Open`, `Migrate` undefined).

- [ ] **Step 3: Implement `migrate.go`**

  - `//go:embed migrations/*.sql` into an `embed.FS`.
  - `Migrate` follows `initializeSchema`:
    1. Run `PRAGMA foreign_keys = ON`.
    2. Get `currentVersion`.
    3. `== 0`: run the fresh path, logging the init messages.
    4. `< LatestVersion`: run the upgrade loop from `current+1`.
    5. Otherwise: log the debug "up to date" message.
  - `currentVersion`:
    - Check `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='schema_version'`.
    - Then `SELECT MAX(version) FROM schema_version` into `sql.NullInt64`. NULL means 0.
  - `runMigration`:
    - The resource name is `fmt.Sprintf("/db/sqlite/%03d_init_schema.sql", v)`. Read it from
      the FS as `migrations/%03d_init_schema.sql`.
    - Join the lines with `"\n"` the way Java's `reader.lines()` does: split on `\n`, strip a
      trailing `\r` from each line, and drop the final empty line.
    - Run `splitStatements`, then execute each statement.
    - Insert `(version, time.Now().UnixMilli())`.
  - `splitStatements`:
    1. `strings.Split(sql, ";")`.
    2. For each chunk, split on `"\n"`. Keep a line only if `strings.TrimSpace(line)` is
       non-empty and has no `--` prefix. Append each kept line plus `"\n"`.
    3. `TrimSpace` the result and keep it if non-empty.

    Java's `trim()` strips chars `<= ' '`. `TrimSpace` also strips Unicode spaces, which can't
    occur in these files. Note this in the parity table.

- [ ] **Step 4: Implement `db.go`**

  - `Open(dir)`:
    - `dir == ""`: log the in-memory message and use DSN
      `file::memory:?cache=private&_pragma=foreign_keys(1)`.
    - Otherwise:
      1. `os.MkdirAll(dir, 0o755)`, logging `Created storage directory: <abs>` only when it did
         not exist.
      2. Set `Path = filepath.Abs(filepath.Join(dir, "reaper.db"))` and log the persistent
         message.
      3. Use DSN `file:<Path>?_pragma=foreign_keys(1)`.
    - Apply the pool settings from decision 2, `Ping`, then `Migrate(context.Background(), …)`.
    - On any error, close the `*sql.DB` and return the error wrapped with
      `Failed to initialize SQLite storage: %w`.

  Check with `TestOpen_inMemoryIsPrivate` that modernc honors `cache=private` with a `file:`
  URI. If it doesn't, use the DSN `:memory:?_pragma=foreign_keys(1)`. The single connection
  already makes it private.

- [ ] **Step 5: Add the dependency and run the tests**

  Run: `cd go && go get modernc.org/sqlite@<version per Global Constraints> && go mod tidy && grep '^go ' go.mod && go test -race ./internal/storage/ -v`

  Expected: `go 1.26`, and every test from Step 1 passes.

- [ ] **Step 6: Commit**

  ```bash
  git add go/go.mod go/go.sum go/internal/storage
  git commit -m "go/storage: add SQLite Open and Migrate; embed Java migrations (RGO-07)"
  ```

### Task 2: Java fixture and schema differential

**Files:**
- Create: `go/internal/storage/testdata/sqlitecompat/SqliteCompatFixture.java`,
  `go/internal/storage/testdata/sqlitecompat/README.md`,
  `go/internal/storage/testdata/sqlitecompat/fixture.json` (generated)
- Test: `go/internal/storage/java_fixture_test.go`

**Interfaces:**
- Consumes: `Open`, `Migrate` (Task 1).
- Produces: `fixture.json`, which Task 3 reads, in this shape:

  ```json
  {
    "schema": [{"type": "table", "name": "cluster", "tbl_name": "cluster", "sql": "CREATE TABLE ..."}],
    "foreign_keys": {"fresh_connection": 0, "after_initialize": 1},
    "uuids": [{"uuid": "…", "hex": "32 lower-case hex chars"}],
    "json_string_sets": [{"items": ["…"], "json": "…"}],
    "json_string_maps": [{"entries": [["k", "v"]], "json": "…"}],
    "json_uuid_lists": [{"items": ["uuid"], "json": "…"}],
    "timestamps_read": [{"millis": 0, "present": false}],
    "local_dates_write": [{"date": "MIN or YYYY-MM-DD", "millis": 0}],
    "local_dates_read": [{"millis": 0, "date": "MIN or YYYY-MM-DD"}]
  }
  ```

- [ ] **Step 1: Write the Java generator and README, then generate the fixture**

  `SqliteCompatFixture.java` is in `package io.cassandrareaper.storage.sqlite`. Its `main(out)`
  does the following:
  - **`schema`:** opens `jdbc:sqlite:<tmpfile>` and records `PRAGMA foreign_keys` as
    `fresh_connection`. It then calls `SqliteMigrationManager.initializeSchema`, records
    `after_initialize`, and dumps
    `SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name`.
    A NULL `sql` becomes an empty string.
  - **`uuids`:** `UuidUtil.toBytes` as hex for the following UUIDs:
    - `00000000-0000-0000-0000-000000000001`;
    - `ffffffff-ffff-ffff-ffff-ffffffffffff`;
    - `80000000-0000-0000-8000-000000000000`;
    - 5 random v4 UUIDs;
    - 3 time UUIDs from `com.datastax.driver.core.utils.UUIDs.timeBased()`, or random if that
      class is absent from the jar.
  - **`json_string_sets`:** `SqliteHelper.toJson(new TreeSet<>(items))` for each of:
    - `[]`;
    - `["a"]`;
    - `["b","a","c"]`;
    - `["quote\"", "back\\slash", "slash/"]`;
    - `["ctl\b\f\n\r\t", "nul\u0000", "us\u001f", "del\u007f"]`;
    - `["<>&", "line sep", "para "]`;
    - `["é", "日本", "emoji😀"]`.

    Keep each string's characters in BMP-only or ASCII-sortable order, so that Java's `TreeSet`
    order equals Go's byte order. The emoji string is the only supplementary one, which makes
    the order unambiguous.
  - **`json_string_maps`:** `SqliteHelper.toJson(new TreeMap<>(…))` for:
    - `{}`;
    - `{"127.0.0.1":"dc1"}`;
    - `{"b":"2","a":"1"}`;
    - one map using the special strings above as keys and values.
  - **`json_uuid_lists`:** `SqliteHelper.toJson(List<UUID>)` for `[]`, one UUID, and three in
    non-sorted order. Order is preserved.
  - **`timestamps_read`:** `SqliteHelper.fromEpochMilli(x) != null` for
    `x ∈ {-1, 0, 1, 1700000000000}`.
  - **`local_dates_write`:** `d.toEpochDay() * 86400000L` for `LocalDate.MIN`, `1970-01-01`,
    `1970-01-02` and `2026-12-14`. This is the `MemoryClusterDao` formula.
  - **`local_dates_read`:** the `MemoryClusterDao` read formula (`> 0 ? ofEpochDay(m / 86400000) : MIN`)
    for `m ∈ {-1, 0, 1, 86399999, 86400000, 1765670400000}`.

  The fixture is written with an `ObjectMapper` with default pretty printing.

  The README gives the commands, in the style of
  `go/internal/service/testdata/segmentgen/README.md`. Build the jar only if it is missing.

  ```bash
  # from the repository root
  mvn -pl src/server package -DskipTests
  JAR=src/server/target/cassandra-reaper-3.7.0-SNAPSHOT.jar
  OUT=$(mktemp -d)
  javac -cp "$JAR" -d "$OUT" go/internal/storage/testdata/sqlitecompat/SqliteCompatFixture.java
  java -cp "$OUT:$JAR" io.cassandrareaper.storage.sqlite.SqliteCompatFixture go/internal/storage/testdata/sqlitecompat/fixture.json
  ```

  Run them. Then check `python3 -m json.tool …/fixture.json >/dev/null`, and check that
  `foreign_keys.after_initialize == 1`.

  If `fresh_connection` is 1, the driver turns FK on by default. That doesn't change decision 1;
  note it in the README.

- [ ] **Step 2: Write the schema tests**

  In `java_fixture_test.go`, add the shared helper `loadFixture(t) fixture`. Then:
  - **`TestMigrate_schemaMatchesJava`:** after `Open("")`, the same `sqlite_master` query
    returns rows equal to `fixture.schema`. Compare `sql` text exactly.
  - **`TestOpen_foreignKeysMatchJava`:** `PRAGMA foreign_keys` on an opened DB equals
    `fixture.foreign_keys.after_initialize`.

- [ ] **Step 3: Run them**

  Run: `cd go && go test ./internal/storage/ -run 'MatchesJava|MatchJava' -v`

  Expected: PASS. A `sql` text mismatch points at `splitStatements` or the line joining in
  Task 1. Fix it there, not in the fixture.

- [ ] **Step 4: Commit**

  ```bash
  git add go/internal/storage/testdata go/internal/storage/java_fixture_test.go
  git commit -m "go/storage: add Java-generated SQLite compatibility fixture; check schema and foreign keys (RGO-07)"
  ```

### Task 3: Column encoders

**Files:**
- Create: `go/internal/storage/encode.go`
- Test: `go/internal/storage/encode_test.go`, `go/internal/storage/dropped_test.go`; extend
  `go/internal/storage/java_fixture_test.go`

**Interfaces:**
- Consumes: `core.UUID`, `core.ParseUUID`, `core.RingRange`, `core.WriteTokenRangesTxt` and
  `core.ParseRingRangeList` (RGO-04/05); the fixture (Task 2).
- Produces, all unexported, for the DAO tickets:

  ```go
  func uuidToBlob(u core.UUID) any                    // zero → nil; else []byte(16), big-endian msb then lsb
  func blobToUUID(b []byte) core.UUID                 // len != 16 → zero (Java null)
  func timeToMillis(t time.Time) any                  // zero → nil; else t.UnixMilli() (int64)
  func millisToTime(v sql.NullInt64) time.Time        // !Valid or <= 0 → zero; else time.UnixMilli(v).UTC()
  func dateToMillis(d time.Time) int64                // zero → Java LocalDate.MIN overflowed product; else UTC epochDay * 86400000
  func millisToDate(m int64) time.Time                // m <= 0 → zero; else 00:00 UTC of epochDay m/86400000
  func toLong(v any) (sql.NullInt64, error)           // nil → !Valid; int64 → Valid; anything else → error "cannot convert %T to Long"
  func boolToInt(b bool) int64                        // 1 / 0
  func intToBool(v int64) bool                        // v == 1, like Java getInt(..) == 1
  func jsonStrings(items []string) string             // Jackson text; nil/empty → "[]"; order as given (callers pass core's sorted sets)
  func parseJSONStrings(s sql.NullString) []string    // NULL, "" or invalid → nil (invalid logs a Warn); "[]" → nil
  func jsonStringMap(m map[string]string) string      // Jackson text, keys sorted; nil/empty → "{}"
  func parseJSONStringMap(s sql.NullString) map[string]string // NULL, "" or invalid → nil
  func jsonUUIDs(ids []core.UUID) string              // ["<lower-case uuid>",...]; nil/empty → "[]"
  func parseJSONUUIDs(s sql.NullString) []core.UUID   // NULL, "", invalid → nil
  func writeJacksonString(b *strings.Builder, s string) // Jackson default string escaping
  ```

  Token ranges are not re-implemented. The DAOs call `core.WriteTokenRangesTxt` and
  `core.ParseRingRangeList`, from RGO-05, which already match Jackson.

  Enums get no new encoders either, because they are stored by Java `name()`:
  - DAOs use the core enums' `String()` and `Parse*` functions.
  - `RepairParallelism` is the exception. Its `String()` is not its name, so DAOs use `Name()`
    and `RepairParallelismFromName`.

  `TestEncode_enumNames` pins this. It asserts that the stored text of one value per enum is the
  Java constant name, for example `RUNNING`, `DATACENTER_AWARE` and `ACTIVE`.

- [ ] **Step 1: Write the failing tests**

  In `encode_test.go`, port **every** `@Test` in `SqliteHelperTest` as
  `TestSqliteHelper_<javaName>`, with the same inputs and assertions mapped to the Go
  functions:
  - `testToLongFrom*`: Java `Integer` and `Long` both map to Go `int64`. `InvalidType` (string)
    and `Double` (`float64(42.5)`) expect an error.
  - `testToEpochMilli*`, `testFromEpochMilli*` and `testRoundTripDateTimeConversion` use
    `timeToMillis` and `millisToTime`.
  - `testToJson*` and `testFromJson*` use `jsonStrings` and `parseJSONStrings`:
    - an empty set gives exactly `"[]"`;
    - Java "null → null" maps to Go "nil/zero → nil";
    - `testFromJsonStringCollectionNull` expects an empty result, `len == 0`.
  - `testToJsonWithSpecialCharacters` and `testFromJsonWithUnicodeCharacters` use the Java
    strings as given.

  Additional tests:
  - **`TestUuidUtil_roundTrip`:**
    - `blobToUUID(uuidToBlob(u)) == u` for a random UUID.
    - `uuidToBlob(core.UUID{}) == nil`.
    - `blobToUUID` of lengths 0, 15 and 17 is zero.
  - **`TestEncode_bools`:** `intToBool(2) == false`, matching Java's `== 1`.

  In `java_fixture_test.go`:
  - **`TestEncode_uuidsMatchJava`:** `hex.EncodeToString(uuidToBlob(ParseUUID(c.uuid))) == c.hex`,
    and the bytes round-trip.
  - **`TestEncode_jsonMatchesJava`:**
    - `jsonStrings(c.items) == c.json` for every set. Items are already in TreeSet order.
    - `jsonStringMap` matches for every map.
    - `jsonUUIDs` matches for every list.
    - Each parse function round-trips the fixture JSON back to the items.
  - **`TestEncode_timestampsMatchJava`:** `!millisToTime(NullInt64{x, true}).IsZero() == c.present`.
  - **`TestEncode_localDatesMatchJava`:**
    - `dateToMillis` matches `local_dates_write`. `MIN` maps to the zero `time.Time`.
    - `millisToDate` matches `local_dates_read`, formatted `2006-01-02`, with zero → `MIN`.

  In `dropped_test.go`, add one skip per `@Test` in `EclipseStoreToSqliteMigrationTest` (17),
  `EclipseStoreVersionCompatibilityTest` (4) and `RealWorldMigrationTest` (1):
  - Name each `Test<JavaClass>_<javaMethod>`.
  - Skip with `t.Skip("dropped: EclipseStore migration (RGO-07 out of scope; RGO-03 guards against EclipseStore data)")`.
  - Follow the pattern of `internal/core/dropped_test.go`.

- [ ] **Step 2: Run them and see them fail**

  Run: `cd go && go test ./internal/storage/ -run 'TestSqliteHelper|TestUuidUtil|TestEncode' -v`

  Expected: build failure (encoders undefined).

- [ ] **Step 3: Implement `encode.go`**

  Implement the Produces block.
  - **`writeJacksonString`:** Jackson 2 default escaping, settled by the fixture.
    - Escape `"` and `\`.
    - Use the short forms `\b \t \n \f \r`.
    - Other code points below 0x20 become `\u00XX` with upper-case hex.
    - Write everything else raw: `/`, 0x7F, `<>&`, U+2028/2029 and all non-ASCII as UTF-8.

    If the fixture disagrees with this description, the fixture wins.
  - **`dateToMillis(zero)`:** the constant `int64(-365243219162) * 86400000`, which wraps in Go
    exactly as Java's `long` multiplication does. Assert it equals the fixture's `MIN` value.
  - **Parse functions:** use `encoding/json`. Log failures at Warn with Java's text,
    `Failed to deserialize JSON: <json>`.

- [ ] **Step 4: Run the package tests, race and lint**

  Run: `cd go && go test -race ./internal/storage/ -v && make lint test build`

  Expected: all pass. Coverage of `internal/storage` is shown in the `make test` summary line.

- [ ] **Step 5: Commit**

  ```bash
  git add go/internal/storage
  git commit -m "go/storage: add column encoders with Java golden tests; port SqliteHelperTest (RGO-07)"
  ```

### Task 4: Final check against the ticket

- [ ] **Step 1: Walk the ticket's Scope and Tests sections**

  Point each bullet at the test that proves it. Add any missing test to the task that owns the
  code, then commit.
- [ ] **Step 2: Run the full gate**

  Run: `cd go && make lint test build`

  Expected: exit 0.
- [ ] **Step 3: Report**

  Report to the orchestrator:
  - status;
  - head commit;
  - deviations from Java: decisions 5 and 7 above, plus any new one;
  - judgment calls made during implementation.

  Do not merge or push.

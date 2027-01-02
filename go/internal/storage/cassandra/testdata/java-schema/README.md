# Java captures of the schema init

Captured on 2026-12-28 from the Java master jar (commit `86623305`,
`cassandra-reaper-5.3.0-SNAPSHOT.jar`, JDK 17) against a Cassandra 4.1 node (`make cassandra-up`,
DC `dc1`). Java ran `schema-migration <config>` with this `cassandra:` block:

```yaml
cassandra:
  type: basic
  sessionKeyspaceName: reaper_java_init
  contactPoints: [{host: 127.0.0.1, port: 9042}]
  loadBalancingPolicy: {type: default, localDataCenter: dc1}
```

The keyspace was created first with `cqlsh`:
`CREATE KEYSPACE reaper_java_init WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`.

| File | What |
|---|---|
| `describe-keyspace.cql` | `DESCRIBE KEYSPACE reaper_java_init` after Java's init (script, then `Migration016`, `021`, `024`, `034`), keyspace renamed to `reaper_db` |
| `script-only-describe.cql` | `DESCRIBE KEYSPACE` of another empty keyspace after `cqlsh -k <ks> -f 034_init_reaper_db.cql` alone, renamed to `reaper_db`. Identical to `describe-keyspace.cql`: on Cassandra 4.1 the code migrations change nothing |
| `schema_migration.jsonl` | `schema_migration` rows, one JSON object per row, read with gocql (exact text), `executed_at` left out |
| `schema_migration_leader.jsonl` | `schema_migration_leader` rows: none (Java releases its lead with `DELETE … IF leader = ?`) |
| `init.log` | Java's log of the init, driver lines left out |
| `already-at-34.log` | Java's log line when `schema-migration` runs again on the initialised keyspace |
| `missing-keyspace.log` | Java's error when `sessionKeyspaceName` names a keyspace that does not exist (`reaper_java_missing`, then `Missing_KS`: the driver names it case-folded): the main session fails before any migration code runs; the command exits 1 |

To capture again: build the jar at the commit above
(`mvn -pl src/server package -DskipTests -Denforcer.skip=true`), start the node, create the
keyspace, run `java -jar <jar> schema-migration <config>`, then dump the keyspace as above.

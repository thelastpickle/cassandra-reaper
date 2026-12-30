# Java captures of the DAOs

Captured on 2026-12-30 from the Java master jar (commit `86623305`, JDK 17) on a Cassandra 4.1 node
(`make cassandra-up`). `DaoRows.java.txt` drives Java Reaper's own DAO classes on a keyspace created
with `034_init_reaper_db.cql`:

    cp DaoRows.java.txt DaoRows.java && javac -cp <jar> -d . DaoRows.java
    java -Duser.timezone=UTC -cp .:<jar> DaoRows <port> <keyspace>

| File | What |
|---|---|
| `cluster.jsonl`, `repair_unit_v1.jsonl` | the rows Java wrote (`SELECT JSON *`); ids and `nocontact`'s `last_contact` vary |
| `behaviour.txt` | what each call returned or threw |

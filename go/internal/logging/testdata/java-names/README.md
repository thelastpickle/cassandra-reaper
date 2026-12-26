# Java logger-name capture (CFG-10)

`startup.log` is what Java Reaper logs, with `%-5level %logger %msg%n`, for one run of
`reaper.yml`: master `86623305` (`cassandra-reaper-5.3.0-SNAPSHOT.jar`, Dropwizard 5.0.2,
Jetty 12.1.10, JDK 17 on macOS), started with

    java -jar cassandra-reaper-5.3.0-SNAPSHOT.jar server reaper.yml

(`persistenceStoragePath` pointed at an empty scratch directory). Once "Reaper is ready" was
logged, these requests went to the application port 18080, in order:

1. `GET /ping` (204)
2. `POST /login` with a wrong password (401), then the right one (200)
3. `GET /cluster` without a token (401), with the token (200), with `Bearer abc.def.ghi` (401)
4. `GET /webui/` without a token (302)
5. `GET /repair_run/7d5d3c30-0000-11ee-0000-000000000000` with the token (404)
6. `GARBAGE\r\n\r\n` over plain TCP (Jetty answers 400 and logs it at DEBUG only)

then the process got SIGTERM (`pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`).

The log is filtered: only lines that start with a level are kept (no stack traces, banner,
migration SQL or the Jersey path listing), and the DEBUG lines of `org.eclipse.jetty`,
`org.glassfish`, `org.apache.hc` and `io.cassandrareaper.storage.sqlite` (about 3000 lines of
Jetty internals) are dropped. The scratch store path reads `/tmp/reaper-store`.

What Go takes from it: the resource, auth and `ReaperApplication` names, Jetty's
`org.eclipse.jetty.server.AbstractConnector` for "Started/Stopped <connector>" and
`org.eclipse.jetty.server.Server` for the server's own start and stop lines.

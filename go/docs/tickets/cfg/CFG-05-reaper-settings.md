# CFG-05: Reaper's own settings from the YAML tree

**Estimate:** 2d · **Depends on:** CFG-01 · **Spec:** "What each key does" (Reaper rows), Constraints (validation as well as parsing)

## Why
This is the core of reading a Java file: every key of `ReaperApplicationConfiguration`, with
Java's defaults, Java's validation, and the warn-or-refuse rule for features Go lacks.

## Scope
- `config.FromYAML(root *yamldoc.Node) (*Config, []Warning, error)` in
  `internal/config/yaml_config.go`. Reaper keys are decoded in `reaper_keys.go`.
- It calls `decodeServer` (CFG-07) and `decodeLogging` (CFG-11). Until those land, they are
  stubs that accept the block unread. `FromYAML` is not used in production before CFG-15.
- Decode every field of master's `ReaperApplicationConfiguration`, including the nested
  `autoScheduling`, `httpManagement` and `accessControl` (`enabled`, `sessionTimeout`,
  `jwt.secret`, `users[].username|password|roles`). Use each getter's default when the key is
  null or absent.
- New `Config` fields:
  - `SegmentCount`, `RepairThreadCount`, `ClusterTimeoutInDays` and `RepairRunThreadCount`.
    `RepairRunThreadCount` is required, as in Java, and then ignored with the existing
    `REAPER_REPAIR_RUN_THREADS` reason.
  - `NumberOfRunsToKeepPerUnit` and `PercentRepairedCheckIntervalMinutes`, which become
    settable.
- Validation: the Bean Validation annotations on the class and its nested classes (`@NotNull`,
  `@NotEmpty`, `@DecimalMin`, `@Max`, `@Valid`), with Dropwizard's message text captured from
  `check`, for example `repairRunThreadCount must not be null`.
- Classification, with every warning naming the YAML path:
  - JMX family (`jmxPorts`, `jmxCredentials`, `jmxAuth`, `jmxAddressTranslator`,
    `jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `cryptograph`): warn when
    `httpManagement.enabled` is true. The existing guard refuses otherwise.
  - `enforcedLocalNode`, `enforcedLocalClusterName`, `enforcedLocalDatacenter`: warn.
  - `cassandra`, `activateQueryLogger`, `enableConcurrentMigrations`: warn when storage is
    memory or SQLite. The `cassandra:` block is accepted in any shape: project 2 decodes it.
  - `httpClient`: warn (Java uses it only for diagnostic events).
  - `metrics.frequency`: accepted. A non-empty `metrics.reporters` is warned in both modes, with
    the existing `REAPER_METRICS_` reason (user decision). Other keys of the `metrics` block are
    accepted.
- `Warning.Var` holds the YAML path in file mode, and the variable in env mode (CFG-15).

## Tests
- Each key: an explicit value, null, and absent.
- An empty file `{}` gives the Java getter defaults. Fields that Java requires (`@NotNull`
  without a default) fail with the captured messages.
- Validation messages match Java's `check` captures (`testdata/validation/`).
- The classification table: warning or refusal for each row, and the path in each message.

## Acceptance criteria
- `go/docs/configuration.md` is started, with one row per Reaper key and its treatment. CFG-18
  finishes it.

## Note from CFG-01

- **Paths use Jackson's form, with a dot before an index:** `server.applicationConnectors.[0].port`.
  Messages and tests use that form, not `[0]` without the dot.
- **Null is not always absent.** A primitive setter (`int`, `boolean`, `double`) turns an explicit
  null, `""` or `"null"` into 0 or false, and the key then passes `@NotNull`. A wrapper setter
  leaves the field null, so the getter default applies. An explicit null also replaces a
  field-initializer default with null. Tell the cases apart with `n != nil` alongside `present`.
- **Enums are case-insensitive** (`parallel`): read them with `Str()` and match by name.
- **Java reports the first error in document order.** Calling `CheckKeys` before reading values
  can report an unknown key where Java reports an earlier type error. The file is refused either
  way.
- **More captures:** `internal/config/yamldoc/testdata/jackson/Capture.java` probes getters by path
  (`@level` gives a logback level). Run `./cases.sh .`, then `./capture.sh <jar>`.

# CFG-12: logback `logFormat` patterns

**Estimate:** 2d · **Depends on:** CFG-11 · **Spec:** Logging (`logFormat`)

## Why
`logFormat` is logback's pattern language. The image's default
(`%-6level [%d] [%t] %logger{5} - %msg %n`) and the format in the samples must produce Java's
line layout.

## Scope
- `logging.ParsePattern(pattern string, zone *time.Location) (Formatter, error)`.
- Conversion words:
  - `%level`, `%le`, `%p`;
  - `%d` and `%date`, with no argument (logback's default `yyyy-MM-dd HH:mm:ss,SSS`),
    `{ISO8601}`, or a Java `SimpleDateFormat` pattern plus an optional zone (`{pattern, UTC}`).
    Support the date letters the samples use, and refuse others by name;
  - `%thread` and `%t`: Go has no threads. Print the record's `thread` attribute when it has
    one, and `main` otherwise. Code that runs per repair run or segment may set `thread` to the
    run's ID through `logging.For(...).With("thread", ...)`. Document the choice in
    `go/docs/configuration.md`;
  - `%logger`, `%c`, `%lo`, including `{n}` with logback's `TargetLengthBasedClassNameAbbreviator`
    algorithm;
  - `%msg`, `%m`, `%message`: the message text followed by ` key=value` for each attribute
    except `LoggerAttr`, `thread` and `error`. Values are quoted as slog's text handler quotes them;
  - `%n`;
  - `%ex`, `%rEx`, `%throwable`: the `error` attribute's text on its own line, and nothing when
    there is none.
- Format modifiers: `-` (left-justify), minimum width, and `.max` truncation (logback truncates
  from the left; `.-max` truncates from the right). Escapes `\%`, `\{`, `\}`, and literals.
- Any other conversion word (`%X`, `%highlight`, `%caller`, …) is an error naming the word.
- `CFG-11`'s placeholder formatter is removed. Each appender builds its formatter from its own
  `LogFormat` and `TimeZone`.

## Java oracle
Write a Java program against the master jar's logback that formats a fixed set of events (fixed
time, logger names, levels, messages) with each pattern under test. Commit the patterns and the
outputs as `testdata/logback/`. Go must match byte for byte, except for `%t` and the `%ex`
family.

## Tests
- The golden captures.
- The abbreviation table.
- Modifiers.
- Refusal of unknown words.
- `FuzzParsePattern`.

## Acceptance criteria
- The image default pattern and Dropwizard's default pattern both match Java's captures.

## Note from CFG-09

- `logging.ThreadAttr = "thread"` is reserved, but nothing sets it yet, so `%t` prints `main` on
  every line. If this ticket wants role names (for example per repair runner), it sets them.

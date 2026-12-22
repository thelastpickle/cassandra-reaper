# CFG-02: `${VAR}` substitution as Dropwizard does it

**Estimate:** 1d · **Depends on:** — · **Spec:** Constraints (substitution)

## Why
Hand-written files use `${VAR}` and `${VAR:-default}`, and the image template depends on them.
A wrong rule changes a password, a port or a path without any error.

## Scope
- `config.Substitute(src string, lookup func(string) (string, bool)) (string, error)` in
  `internal/config/substitute.go`.
- Reproduce `ReaperApplication.initialize` on master: a `SubstitutingSourceProvider` with
  `EnvironmentVariableSubstitutor(false)` (non-strict), wrapped by a second one with
  `EnvironmentVariableSubstitutor()` (strict). This is Dropwizard 5.0.2 on commons-text
  `StringSubstitutor`. Pin each of these from Java captures, never from memory:
  - `${VAR}` and `${VAR:-default}`, with a default containing `:`, `}` or spaces;
  - `$${VAR}` escapes, and what the second pass does with what the first pass left;
  - nested `${A:-${B}}`;
  - a variable set to the empty string, with and without a default;
  - an undefined variable with no default: the strict error and its exact message;
  - substitution inside comments and quoted strings. It is textual, before YAML parsing.
- Values are inserted verbatim, with no YAML escaping, as in Java.
- Never log or echo a substituted value.

## Java oracle
Write a small Java program against the master jar that runs the two substitutors in that order
on each test input with a fixed environment. Commit the inputs and outputs as
`testdata/substitution/`.

## Tests
- Table test over the captures.
- `FuzzSubstitute`: it never panics, and a text with no `$` comes back unchanged.

## Acceptance criteria
- Byte-for-byte equal to every Java capture, including error messages.

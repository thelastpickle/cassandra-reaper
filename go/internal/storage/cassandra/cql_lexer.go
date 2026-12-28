package cassandra

// Java member (cassandra-migration 2.6.1_v4)              | Go member          | Notes
// resources/db/cassandra/034_init_reaper_db.cql (Reaper)  | initScript         | Byte copy of master 86623305, guarded by TestInitScript_matchesJavaCopy.
// MigrationRepository.readResourceFileAsString             | migrationScript    | Lines matching SINGLE_LINE_COMMENT_PATTERN dropped, the rest joined with "\n" (System.lineSeparator() on Linux and macOS). This is also the script column of schema_migration.
// MigrationRepository.isLineComment                       | lineComment        |
// cql.SimpleCQLLexer.getCqlQueries                        | splitStatements    | Same states and order. Works on bytes: every delimiter is ASCII, and UTF-8 never puts an ASCII byte inside a multi-byte character. A NUL ends the text, as Java's getChar() returning 0 does.
// String.trim()                                           | javaTrim           | Strips bytes <= ' ' at both ends.

import (
	_ "embed"
	"regexp"
	"strings"
)

// initScriptName is the script's file name, the script_name column Java's library writes.
const initScriptName = "034_init_reaper_db.cql"

// initScript is Java's db/cassandra/034_init_reaper_db.cql at master 86623305, byte for byte.
//
//go:embed schema/034_init_reaper_db.cql
var initScript string

// lineComment is MigrationRepository.SINGLE_LINE_COMMENT_PATTERN, matched against a whole line.
// Java's \s is [ \t\n\x0B\f\r]; Go's lacks \x0B, added here.
var lineComment = regexp.MustCompile(`^(?:[\s\x0B]*--.*|[\s\x0B]*//.*)$`)

// migrationScript returns the script as the library loads it: split into lines as
// BufferedReader.lines() does (\n, \r or \r\n; a final line end starts no line), line comments
// dropped, joined with "\n".
//
// Java: MigrationRepository.readResourceFileAsString
func migrationScript(raw string) string {
	var lines []string
	for raw != "" {
		end := strings.IndexAny(raw, "\r\n")
		if end < 0 {
			lines = append(lines, raw)
			break
		}
		lines = append(lines, raw[:end])
		next := end + 1
		if raw[end] == '\r' && next < len(raw) && raw[next] == '\n' {
			next++
		}
		raw = raw[next:]
	}
	kept := lines[:0]
	for _, line := range lines {
		if !lineComment.MatchString(line) {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n")
}

// lexState is SimpleCQLLexer.LexState.
type lexState int

const (
	lexDefault lexState = iota
	lexInSingleLineComment
	lexInMultiLineComment
	lexInQuoteString
	lexInSQuoteString
)

// splitStatements splits a CQL script into statements, each trimmed and ending with its
// semicolon (the last one may have none). Comments are dropped, line ends outside quotes become
// spaces.
//
// Java: SimpleCQLLexer.getCqlQueries
func splitStatements(script string) []string {
	statements := []string{}
	var b strings.Builder
	state := lexDefault
	pos := 0
	getChar := func() byte {
		if pos < len(script) {
			pos++
			return script[pos-1]
		}
		return 0
	}
	peekAhead := func() byte {
		if pos < len(script) {
			return script[pos]
		}
		return 0
	}
	for c := getChar(); c != 0; c = getChar() {
		switch state {
		case lexDefault:
			switch {
			case c == '/' && peekAhead() == '/', c == '-' && peekAhead() == '-':
				state = lexInSingleLineComment
				pos++
			case c == '/' && peekAhead() == '*':
				state = lexInMultiLineComment
				pos++
			case c == '\n':
				b.WriteByte(' ')
			default:
				b.WriteByte(c)
				switch c {
				case '"':
					state = lexInQuoteString
				case '\'':
					state = lexInSQuoteString
				case ';':
					statements = append(statements, javaTrim(b.String()))
					b.Reset()
				}
			}
		case lexInSingleLineComment:
			if c == '\n' {
				state = lexDefault
			}
		case lexInMultiLineComment:
			if c == '*' && peekAhead() == '/' {
				state = lexDefault
				pos++
			}
		case lexInQuoteString, lexInSQuoteString:
			quote := byte('"')
			if state == lexInSQuoteString {
				quote = '\''
			}
			b.WriteByte(c)
			if c == quote {
				if peekAhead() == quote {
					b.WriteByte(getChar())
				} else {
					state = lexDefault
				}
			}
		}
	}
	if rest := javaTrim(b.String()); rest != "" {
		statements = append(statements, rest)
	}
	return statements
}

// javaTrim is Java's String.trim(): it strips every character <= ' ' from both ends.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

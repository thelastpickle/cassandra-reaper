package cassandra

// Java member (cassandra-migration 2.6.1_v4)              | Go member          | Notes
// resources/db/cassandra/034_init_reaper_db.cql (Reaper)  | initScript         | Byte copy of master 86623305, guarded by TestInitScript_matchesJavaCopy.
// MigrationRepository.readResourceFileAsString             | migrationScript    | Lines matching SINGLE_LINE_COMMENT_PATTERN dropped, the rest joined with "\n" (System.lineSeparator() on Linux and macOS). This is also the script column of schema_migration.
// MigrationRepository.isLineComment                       | lineComment        |
// cql.SimpleCQLLexer.getCqlQueries                        | splitStatements    | Same states and order. Works on bytes: every delimiter is ASCII, and UTF-8 never puts an ASCII byte inside a multi-byte character. A NUL ends the text, as Java's getChar() returning 0 does.
// cql.SimpleCQLLexer.getChar / peekAhead / advance       | cqlLexer.getChar / peekAhead / pos++ | The DEFAULT and quote branches are cqlLexer.inDefault and inQuote.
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
	l := &cqlLexer{text: script, statements: []string{}}
	for c := l.getChar(); c != 0; c = l.getChar() {
		switch l.state {
		case lexDefault:
			l.inDefault(c)
		case lexInSingleLineComment:
			if c == '\n' {
				l.state = lexDefault
			}
		case lexInMultiLineComment:
			if c == '*' && l.peekAhead() == '/' {
				l.state = lexDefault
				l.pos++
			}
		case lexInQuoteString:
			l.inQuote(c, '"')
		case lexInSQuoteString:
			l.inQuote(c, '\'')
		}
	}
	if rest := javaTrim(l.b.String()); rest != "" {
		l.statements = append(l.statements, rest)
	}
	return l.statements
}

// cqlLexer is SimpleCQLLexer's state.
type cqlLexer struct {
	text       string
	pos        int
	state      lexState
	b          strings.Builder // statementUnderConstruction
	statements []string
}

// getChar returns the next byte, 0 at the end.
func (l *cqlLexer) getChar() byte {
	if l.pos < len(l.text) {
		l.pos++
		return l.text[l.pos-1]
	}
	return 0
}

// peekAhead returns the next byte without moving, 0 at the end.
func (l *cqlLexer) peekAhead() byte {
	if l.pos < len(l.text) {
		return l.text[l.pos]
	}
	return 0
}

// inDefault handles c outside comments and quotes.
func (l *cqlLexer) inDefault(c byte) {
	switch {
	case c == '/' && l.peekAhead() == '/', c == '-' && l.peekAhead() == '-':
		// Java also advances past the second character; the comment state skips it anyway.
		l.state = lexInSingleLineComment
	case c == '/' && l.peekAhead() == '*':
		l.state = lexInMultiLineComment
		l.pos++
	case c == '\n':
		l.b.WriteByte(' ')
	default:
		l.b.WriteByte(c)
		switch c {
		case '"':
			l.state = lexInQuoteString
		case '\'':
			l.state = lexInSQuoteString
		case ';':
			l.statements = append(l.statements, javaTrim(l.b.String()))
			l.b.Reset()
		}
	}
}

// inQuote handles c inside a string quoted with quote; a doubled quote is an escaped one.
func (l *cqlLexer) inQuote(c, quote byte) {
	l.b.WriteByte(c)
	if c == quote {
		if l.peekAhead() == quote {
			l.b.WriteByte(l.getChar())
		} else {
			l.state = lexDefault
		}
	}
}

// javaTrim is Java's String.trim(): it strips every character <= ' ' from both ends.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

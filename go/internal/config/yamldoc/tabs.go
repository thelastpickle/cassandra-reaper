package yamldoc

import (
	"bytes"
	"fmt"
	"strings"
)

// checkTabs refuses a tab where SnakeYAML's scanner looks for the next token: SnakeYAML skips
// only spaces there, and fails with "found character '\t' that cannot start any token", while
// yaml.v3 accepts the tab. That is a tab at the start of a line (indentation) or after an
// indicator (":", "- ", "? ", "[", "{", ",", an anchor or a tag), outside quoted scalars, block
// scalars and comments. A tab after scalar text ("a\tb", "b\t# c", "key\t: v") is accepted.
//
// This is a small scanner, not a YAML parser: it follows quotes, flow brackets and block
// scalars only as far as finding token starts needs.
func checkTabs(src []byte) error {
	var s tabScanner
	for i, line := range bytes.Split(src, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if col, bad := s.line(line); bad {
			return fmt.Errorf("line %d, column %d: a tab cannot start a token", i+1, col+1)
		}
	}
	return nil
}

type tabScanner struct {
	flow        int  // depth of [ and {
	quote       byte // the open quote, 0 outside quotes
	block       bool // in a block scalar (| or >)
	blockParent int  // indentation of the line that opened the block scalar
	blockIndent int  // indentation of its content, -1 until its first line
}

// line scans one line; it returns the column of a refused tab.
func (s *tabScanner) line(line []byte) (int, bool) {
	if s.block && s.inBlock(line) {
		return 0, false
	}
	atStart := s.quote == 0
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case s.quote != 0:
			i = s.inQuote(line, i)
			atStart = false
		case c == ' ':
		case c == '\t':
			if atStart {
				return i, true
			}
		case c == '#' && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t'):
			return 0, false
		default:
			var stop bool
			if atStart, i, stop = s.token(line, i, atStart); stop {
				return 0, false
			}
		}
	}
	return 0, false
}

// inQuote consumes line[i] inside a quoted scalar and returns the index it stopped at.
func (s *tabScanner) inQuote(line []byte, i int) int {
	c := line[i]
	switch {
	case s.quote == '"' && c == '\\':
		return i + 1
	case s.quote == '\'' && c == '\'' && i+1 < len(line) && line[i+1] == '\'':
		return i + 1
	case c == s.quote:
		s.quote = 0
	}
	return i
}

const flowIndicators = ",[]{}"

// token handles a character that is neither a space, a tab nor a comment. It returns whether
// the next character starts a token, the index it stopped at, and whether the rest of the line
// is a block scalar header.
func (s *tabScanner) token(line []byte, i int, atStart bool) (bool, int, bool) {
	c := line[i]
	next := byte(' ')
	if i+1 < len(line) {
		next = line[i+1]
	}
	blankNext := next == ' ' || next == '\t'
	switch {
	case atStart && (c == '"' || c == '\''):
		s.quote = c
		return false, i, false
	case c == ':' && (blankNext || (s.flow > 0 && strings.IndexByte(flowIndicators, next) >= 0)):
		return true, i, false
	case atStart && (c == '-' || c == '?') && blankNext:
		return true, i, false
	case atStart && (c == '[' || c == '{'):
		s.flow++
		return true, i, false
	case s.flow > 0 && (c == ']' || c == '}'):
		s.flow--
		return false, i, false
	case s.flow > 0 && c == ',':
		return true, i, false
	case atStart && s.flow == 0 && (c == '|' || c == '>'):
		s.block, s.blockParent, s.blockIndent = true, indentOf(line), -1
		return false, i, true
	case atStart && (c == '&' || c == '!' || c == '*'):
		j := i
		for j+1 < len(line) && line[j+1] != ' ' && line[j+1] != '\t' &&
			(s.flow == 0 || strings.IndexByte(flowIndicators, line[j+1]) < 0) {
			j++
		}
		// An anchor or a tag precedes its value's token; an alias is the value.
		return c != '*', j, false
	}
	return false, i, false
}

// inBlock reports whether line is content of the open block scalar, and closes it if not.
func (s *tabScanner) inBlock(line []byte) bool {
	ind := indentOf(line)
	if ind == len(line) {
		return true // blank lines belong to the block scalar
	}
	if s.blockIndent < 0 {
		if ind > s.blockParent {
			s.blockIndent = ind
			return true
		}
	} else if ind >= s.blockIndent {
		return true
	}
	s.block = false
	return false
}

func indentOf(line []byte) int {
	n := 0
	for n < len(line) && line[n] == ' ' {
		n++
	}
	return n
}

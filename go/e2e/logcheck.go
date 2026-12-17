package e2e

import (
	"regexp"
	"strings"
	"time"
)

// UnexpectedErrors returns the lines of a Reaper log (slog's text format, one record per line)
// that are errors written at or after since and that match none of expected. An error line is a
// record with level=ERROR, or a Go runtime crash ("panic: ", "fatal error: "), which has no time.
// A record whose time cannot be read is kept: a check must not miss an error it cannot place.
func UnexpectedErrors(logs string, since time.Time, expected []*regexp.Regexp) []string {
	var out []string
	for line := range strings.Lines(logs) {
		line = strings.TrimRight(line, "\r\n")
		crash := strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: ")
		if !crash && !isErrorRecord(line) {
			continue
		}
		if !crash {
			if at, ok := recordTime(line); ok && at.Before(since) {
				continue
			}
		}
		if matchesAny(line, expected) {
			continue
		}
		out = append(out, line)
	}
	return out
}

// LogLines returns the records written at or after since that match re.
func LogLines(logs string, since time.Time, re *regexp.Regexp) []string {
	var out []string
	for line := range strings.Lines(logs) {
		line = strings.TrimRight(line, "\r\n")
		if at, ok := recordTime(line); ok && !at.Before(since) && re.MatchString(line) {
			out = append(out, line)
		}
	}
	return out
}

// isErrorRecord: slog's text handler writes "time=... level=ERROR msg=..."; the level is the
// first attribute after the time, so a message quoting "level=ERROR" does not count.
func isErrorRecord(line string) bool {
	if strings.HasPrefix(line, "time=") {
		if i := strings.IndexByte(line, ' '); i >= 0 {
			line = line[i+1:]
		}
	}
	return strings.HasPrefix(line, "level=ERROR ")
}

func recordTime(line string) (time.Time, bool) {
	if !strings.HasPrefix(line, "time=") {
		return time.Time{}, false
	}
	v, _, _ := strings.Cut(line[len("time="):], " ")
	at, err := time.Parse(time.RFC3339Nano, v)
	return at, err == nil
}

func matchesAny(line string, res []*regexp.Regexp) bool {
	for _, re := range res {
		if re.MatchString(line) {
			return true
		}
	}
	return false
}

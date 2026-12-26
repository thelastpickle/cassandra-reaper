package e2e

import (
	"regexp"
	"strings"
	"time"
)

// Reaper's log is in one of two formats:
//   - slog's text format, one record per line ("time=... level=ERROR msg=..."), as Go Reaper
//     logged in Docker mode before CFG-15;
//   - the image's logback pattern, "%-6level [%d] [%t] %logger{5} - %msg %n" with the date in
//     UTC, as Docker mode logs since CFG-15. A record's message may span lines, and an error's
//     text follows the record on lines of its own: those lines belong to the record before.

// patternRecord is the first line of a record in the image's pattern: the level and the date.
var patternRecord = regexp.MustCompile(`^(TRACE|DEBUG|INFO|WARN|ERROR) +\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})\] `)

// patternDate is %d's layout (logback's default, yyyy-MM-dd HH:mm:ss,SSS).
const patternDate = "2006-01-02 15:04:05,000"

// records splits logs into records: a pattern record with the lines that follow it, any other
// line alone.
func records(logs string) []string {
	var out []string
	inPattern := false
	for line := range strings.Lines(logs) {
		line = strings.TrimRight(line, "\r\n")
		switch {
		case patternRecord.MatchString(line):
			out = append(out, line)
			inPattern = true
		case inPattern && !isCrash(line) && !strings.HasPrefix(line, "time=") && !strings.HasPrefix(line, "level="):
			out[len(out)-1] += "\n" + line
		default:
			out = append(out, line)
			inPattern = false
		}
	}
	return out
}

// UnexpectedErrors returns the records of a Reaper log that are errors written at or after since
// and that match none of expected. An error is a record at level ERROR, or a Go runtime crash
// ("panic: ", "fatal error: "), which has no time. A record whose time cannot be read is kept: a
// check must not miss an error it cannot place.
func UnexpectedErrors(logs string, since time.Time, expected []*regexp.Regexp) []string {
	var out []string
	for _, rec := range records(logs) {
		crash := isCrash(rec)
		if !crash && !isErrorRecord(rec) {
			continue
		}
		if !crash {
			if at, ok := recordTime(rec); ok && at.Before(since) {
				continue
			}
		}
		if matchesAny(rec, expected) {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// LogLines returns the records written at or after since that match re.
func LogLines(logs string, since time.Time, re *regexp.Regexp) []string {
	var out []string
	for _, rec := range records(logs) {
		if at, ok := recordTime(rec); ok && !at.Before(since) && re.MatchString(rec) {
			out = append(out, rec)
		}
	}
	return out
}

func isCrash(line string) bool {
	return strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: ")
}

// isErrorRecord: the pattern's level comes first; slog's text handler writes "time=...
// level=ERROR msg=...", the level being the first attribute after the time. A message quoting
// a level does not count.
func isErrorRecord(rec string) bool {
	if m := patternRecord.FindStringSubmatch(rec); m != nil {
		return m[1] == "ERROR"
	}
	if strings.HasPrefix(rec, "time=") {
		if i := strings.IndexByte(rec, ' '); i >= 0 {
			rec = rec[i+1:]
		}
	}
	return strings.HasPrefix(rec, "level=ERROR ")
}

func recordTime(rec string) (time.Time, bool) {
	if m := patternRecord.FindStringSubmatch(rec); m != nil {
		at, err := time.ParseInLocation(patternDate, m[2], time.UTC)
		return at, err == nil
	}
	if !strings.HasPrefix(rec, "time=") {
		return time.Time{}, false
	}
	v, _, _ := strings.Cut(rec[len("time="):], " ")
	at, err := time.Parse(time.RFC3339Nano, v)
	return at, err == nil
}

func matchesAny(rec string, res []*regexp.Regexp) bool {
	for _, re := range res {
		if re.MatchString(rec) {
			return true
		}
	}
	return false
}

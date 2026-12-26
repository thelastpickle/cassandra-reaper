package e2e

import (
	"regexp"
	"slices"
	"testing"
	"time"
)

func TestUnexpectedErrors(t *testing.T) {
	since := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	logs := `time=2026-12-17T09:59:59.000Z level=ERROR msg="before the scenario"
time=2026-12-17T10:00:01.000Z level=INFO msg="fine"
time=2026-12-17T10:00:02.123Z level=ERROR msg="illegal multiple 'COMPLETE' for repair 3"
time=2026-12-17T10:00:03.000Z level=WARN msg="level=ERROR inside a warning"
time=2026-12-17T10:00:04+00:00 level=ERROR msg="expected: segment timed out"
panic: runtime error: index out of range
level=ERROR msg="no time field"
time=garbage level=ERROR msg="bad time"

`
	got := UnexpectedErrors(logs, since, []*regexp.Regexp{regexp.MustCompile(`expected: `)})
	want := []string{
		`time=2026-12-17T10:00:02.123Z level=ERROR msg="illegal multiple 'COMPLETE' for repair 3"`,
		`panic: runtime error: index out of range`,
		`level=ERROR msg="no time field"`,
		`time=garbage level=ERROR msg="bad time"`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("UnexpectedErrors =\n%q\nwant\n%q", got, want)
	}
}

func TestUnexpectedErrors_none(t *testing.T) {
	if got := UnexpectedErrors("time=2026-12-17T10:00:01Z level=INFO msg=ok\n", time.Time{}, nil); len(got) != 0 {
		t.Errorf("UnexpectedErrors = %q, want none", got)
	}
}

func TestLogLines(t *testing.T) {
	since := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	logs := `time=2026-12-17T09:59:00Z level=INFO msg="postponing current schedule trigger until next scheduling"
time=2026-12-17T10:00:01Z level=INFO msg="there is repair ... postponing current schedule trigger until next scheduling"
time=2026-12-17T10:00:02Z level=INFO msg="other"
`
	got := LogLines(logs, since, regexp.MustCompile(`postponing current schedule trigger`))
	if len(got) != 1 || got[0] != `time=2026-12-17T10:00:01Z level=INFO msg="there is repair ... postponing current schedule trigger until next scheduling"` {
		t.Errorf("LogLines = %q", got)
	}
}

// Docker mode logs in the image's pattern since CFG-15 ("%-6level [%d] [%t] %logger{5} - %msg %n",
// the date in UTC); an error's text follows its record on lines of its own.
func TestUnexpectedErrors_imagePattern(t *testing.T) {
	since := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	logs := `ERROR  [2026-12-17 09:59:59,000] [main] i.c.ReaperApplication - before the scenario 
INFO   [2026-12-17 10:00:01,000] [main] i.c.ReaperApplication - fine 
ERROR  [2026-12-17 10:00:02,123] [main] i.c.s.RepairRunner - illegal multiple 'COMPLETE' for repair 3 
WARN   [2026-12-17 10:00:03,000] [main] i.c.s.RepairRunner - ERROR  [ inside a warning 
ERROR  [2026-12-17 10:00:04,000] [main] i.c.s.SegmentRunner - segment failed 
expected: segment timed out
ERROR  [2026-12-17 10:00:05,000] [main] i.c.ReaperApplication - Reaper failed to start 
ACCESS CONTROL: no user
panic: runtime error: index out of range
`
	got := UnexpectedErrors(logs, since, []*regexp.Regexp{regexp.MustCompile(`expected: `)})
	want := []string{
		`ERROR  [2026-12-17 10:00:02,123] [main] i.c.s.RepairRunner - illegal multiple 'COMPLETE' for repair 3 `,
		"ERROR  [2026-12-17 10:00:05,000] [main] i.c.ReaperApplication - Reaper failed to start \nACCESS CONTROL: no user",
		`panic: runtime error: index out of range`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("UnexpectedErrors =\n%q\nwant\n%q", got, want)
	}
}

func TestLogLines_imagePattern(t *testing.T) {
	since := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	logs := `INFO   [2026-12-17 09:59:00,000] [main] i.c.s.SchedulingManager - postponing current schedule trigger until next scheduling 
INFO   [2026-12-17 10:00:01,000] [main] i.c.s.SchedulingManager - there is repair ... postponing current schedule trigger until next scheduling 
INFO   [2026-12-17 10:00:02,000] [main] i.c.s.SchedulingManager - other 
`
	got := LogLines(logs, since, regexp.MustCompile(`postponing current schedule trigger`))
	if len(got) != 1 || got[0] != `INFO   [2026-12-17 10:00:01,000] [main] i.c.s.SchedulingManager - there is repair ... postponing current schedule trigger until next scheduling ` {
		t.Errorf("LogLines = %q", got)
	}
}

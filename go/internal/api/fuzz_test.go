package api

import (
	"testing"
	"time"
)

// FuzzParseScheduleTriggerTime checks that parseScheduleTriggerTime never panics on the
// scheduleTriggerTime request parameter and that the same input gives the same instant and the
// same error text twice.
func FuzzParseScheduleTriggerTime(f *testing.F) {
	for _, s := range []string{
		"2020", "2020-02", "2020-02-03", "2020-2-3", "02020-02-03", "+2020-02-03", "2020-02-03T",
		"2020-02-03T10", "2020-02-03T1:00", "2020-02-03T10:11:12", "2020-02-03T10:11:12.5",
		"2020-02-03T10:11:12,5", "2020-02-03T10:11:12.123456789", "2020-02-03T10.5", "2020-02-03T10:30.5",
		"2020-02-03t10:00", "T10:00", "2020-02-03TZ", "2020-02-03T10:00z", "2020-02-03T10:00+02",
		"2030-01-01T10:00:00+02:00", "2020-02-03T10:00+0230", "2020-02-03T10:00-02:30",
		"2020-02-03T10:00+02:30:15",
		"", "tomorrow", " 2020-02-03", "2020-02-03 ", "2020-02-03 10:00", "2020-02-03Z", "2020-02-30",
		"2020-13-01", "2020-02-03T24:00", "2020-02-03T10:60", "2020-02-03T10:00+24", "2020-002-03",
		"2020-02-03T10:", "2020-02-03T10:00:00.", "1234567890-01-01", "TZ", "2020-W05-1", "2020-034",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		t1, err1 := parseScheduleTriggerTime(s, time.UTC)
		t2, err2 := parseScheduleTriggerTime(s, time.UTC)
		// Equal, not ==, so a Location pointer or a monotonic reading cannot matter; String also
		// compares the zone, which Equal ignores.
		if !t1.Equal(t2) || t1.String() != t2.String() || errText(err1) != errText(err2) {
			t.Fatalf("parseScheduleTriggerTime(%q) = (%v, %v) then (%v, %v)", s, t1, err1, t2, err2)
		}
	})
}

// errText is the text of err, or "" for nil, so that two results can be compared by error text.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

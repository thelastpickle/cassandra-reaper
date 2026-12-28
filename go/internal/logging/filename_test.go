package logging

import (
	"strings"
	"testing"
	"time"
)

func mustZone(t testing.TB, id string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(id)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func mustTime(t testing.TB, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func mustPattern(t testing.TB, p string, local *time.Location) *fileNamePattern {
	t.Helper()
	f, err := parseFileNamePattern(p, local)
	if err != nil {
		t.Fatalf("%s: %v", p, err)
	}
	return f
}

// Names the captures in testdata/rolling hold.
func TestFileNamePattern_names(t *testing.T) {
	paris := mustZone(t, "Europe/Paris")
	for _, c := range []struct {
		pattern, local, at string
		i                  int
		want, plain, comp  string
	}{
		{"reaper-%d.log.gz", "UTC", "2026-12-23T10:00:00Z", 0, "reaper-2026-12-23.log.gz", "reaper-2026-12-23.log", "gz"},
		{"reaper-%d.log.zip", "UTC", "2026-12-23T10:00:00Z", 0, "reaper-2026-12-23.log.zip", "reaper-2026-12-23.log", "zip"},
		{"reaper-%d.log", "UTC", "2026-12-23T10:00:00Z", 0, "reaper-2026-12-23.log", "reaper-2026-12-23.log", ""},
		{"reaper-%d{yyyy-MM-dd-HH}.log.gz", "UTC", "2026-12-25T10:15:00Z", 0, "reaper-2026-12-25-10.log.gz", "reaper-2026-12-25-10.log", "gz"},
		{"reaper-%d.log", "Europe/Paris", "2026-12-24T23:30:00Z", 0, "reaper-2026-12-25.log", "", ""},
		{"reaper-%d{yyyy-MM-dd,UTC}.log", "Europe/Paris", "2026-12-24T23:30:00Z", 0, "reaper-2026-12-24.log", "", ""},
		{"reaper-%d{yyyy-MM-dd-HH}.log", "Europe/Paris", "2026-10-25T01:30:00Z", 0, "reaper-2026-10-25-02.log", "", ""},
		{"reaper-%d.%i.log.gz", "UTC", "2026-12-25T10:00:00Z", 2, "reaper-2026-12-25.2.log.gz", "reaper-2026-12-25.2.log", "gz"},
		{"reaper-%d.%3i.log", "UTC", "2026-12-25T10:00:00Z", 1, "reaper-2026-12-25.001.log", "", ""},
		{"reaper-%d.%i.%i.log", "UTC", "2026-12-25T10:00:00Z", 1, "reaper-2026-12-25.1.1.log", "", ""},
		{"reaper(%d).log", "UTC", "2026-12-24T10:00:00Z", 0, "reaper(2026-12-24).log", "", ""},
		{"reaper-%d-%d{HH}.log", "UTC", "2026-12-24T10:00:00Z", 0, "reaper-2026-12-24-10.log", "", ""},
		{"%d{yyyy-MM,aux}/reaper-%d.log.gz", "UTC", "2026-12-01T10:00:00Z", 0, "2026-12/reaper-2026-12-01.log.gz", "2026-12/reaper-2026-12-01.log", "gz"},
		{`logs\reaper-%d.log`, "UTC", "2026-12-01T10:00:00Z", 0, "logs/reaper-2026-12-01.log", "", ""},
		{" reaper-%i.log.gz ", "UTC", "2026-12-01T10:00:00Z", 3, "reaper-3.log.gz", "reaper-3.log", "gz"},
		{"reaper-%-5d.log", "UTC", "2026-12-01T10:00:00Z", 0, "reaper-2026-12-01.log", "", ""},
		{".gz", "UTC", "2026-12-01T10:00:00Z", 0, ".gz", "", "gz"},
	} {
		local := time.UTC
		if c.local == "Europe/Paris" {
			local = paris
		}
		f := mustPattern(t, c.pattern, local)
		at := mustTime(t, c.at)
		if got := f.name(at, c.i); got != c.want {
			t.Errorf("%s: name = %q, want %q", c.pattern, got, c.want)
		}
		plain := c.plain
		if plain == "" {
			plain = c.want
		}
		if c.pattern == ".gz" {
			plain = ""
		}
		if got := f.withoutCompression().name(at, c.i); got != plain {
			t.Errorf("%s: without compression = %q, want %q", c.pattern, got, plain)
		}
		if got := f.compression(); got != c.comp {
			t.Errorf("%s: compression = %q, want %q", c.pattern, got, c.comp)
		}
	}
}

func TestFileNamePattern_parts(t *testing.T) {
	for _, c := range []struct {
		pattern         string
		hasDate, hasIdx bool
	}{
		{"r-%d.log", true, false},
		{"r-%i.log", false, true},
		{"r-%d.%i.log", true, true},
		{"r-%d{yyyy,aux}.log", true, false},
		{"r.log", false, false},
	} {
		f := mustPattern(t, c.pattern, time.UTC)
		if f.hasDate() != c.hasDate || f.hasIndex() != c.hasIdx {
			t.Errorf("%s: hasDate %v hasIndex %v", c.pattern, f.hasDate(), f.hasIndex())
		}
	}
	if f := mustPattern(t, "r-%d{yyyy,aux}.log", time.UTC); f.checkTimeBased() == nil {
		t.Error("an aux date alone: no error")
	}
	if f := mustPattern(t, "r.log.old", time.UTC); f.checkTimeBased() == nil || !strings.Contains(f.checkTimeBased().Error(), "no %d") {
		t.Errorf("no %%d: %v", f.checkTimeBased())
	}
}

func TestWithXZAsGZ(t *testing.T) {
	if p, ok := withXZAsGZ("r-%d.log.xz"); !ok || p != "r-%d.log.gz" {
		t.Errorf("got %q %v", p, ok)
	}
	if p, ok := withXZAsGZ("r-%d.log.gz"); ok || p != "r-%d.log.gz" {
		t.Errorf("got %q %v", p, ok)
	}
}

// RollingCalendar.computePeriodicityType and isCollisionFree.
func TestFileNamePattern_periodicity(t *testing.T) {
	for _, c := range []struct {
		date      string
		want      periodicity
		collision bool
	}{
		{"yyyy-MM-dd-HH-mm-ss-SSS", periodMillisecond, false},
		{"SSS", periodMillisecond, false},
		{"yyyy-MM-dd_HH-mm-ss", periodSecond, false},
		{"yyyy-MM-dd_HH-mm", periodMinute, false},
		{"yyyy-MM-dd-HH", periodHour, false},
		{"HH", periodHour, false},
		{"hh", periodHour, true},
		{"yyyy-MM-dd", periodDay, false},
		{"EEE", periodDay, true},
		{"dd", periodDay, true},
		{"MM-dd", periodDay, true},
		{"yyyy-MM", periodMonth, false},
		{"yyyy", periodErroneous, false},
		{"--", periodErroneous, false},
	} {
		f := mustPattern(t, "r-%d{"+c.date+"}.log", time.UTC)
		if f.period != c.want {
			t.Errorf("%s: period %d, want %d", c.date, f.period, c.want)
		}
		err := f.checkTimeBased()
		switch {
		case c.want == periodErroneous:
			if err == nil || !strings.Contains(err.Error(), "Unknown periodicity type") {
				t.Errorf("%s: %v", c.date, err)
			}
		case c.collision != (err != nil):
			t.Errorf("%s: collision error %v, want %v", c.date, err, c.collision)
		case err != nil && !strings.Contains(err.Error(), "repeats"):
			t.Errorf("%s: %v", c.date, err)
		}
	}
}

func TestFileNamePattern_refused(t *testing.T) {
	for p, want := range map[string]string{
		"r-%x.log":               "%x is not a file name conversion",
		"r-%date.log":            "%date is not a file name conversion",
		"r-%I.log":               "%I is not a file name conversion",
		"r-%(%d).log":            "composite",
		"r-%d{ISO8601}.log":      "'I' is not supported",
		"r-%d{yyyy-ww}.log":      "'w' is not supported",
		"r-%d{uuuu-MM-dd}.log":   "rolling calendar reads 'u'",
		"r-%d{yyyy-MM-dd-x}.log": "rolling calendar reads 'x'",
		"r-%d{yyyy-MM-dd-XXXX}":  "rolling calendar reads 'X'",
		"r-%d{yyyy,Bogus/Zone}":  "not in Go Reaper's zone database",
		"r-%d{yyyy-MM-dd,+25}":   "not a valid offset",
		"r-%d{yyyy-MM-dd":        "ends inside",
		"r-%":                    "ends inside a conversion",
		"r-%5.i":                 "ends with '.'",
		"r-%d\uE000":             "U+E000",
		"r-%d.log\\q":            "",
		"r-%d{yyyy-MM-dd'}.log":  "quoted literal",
	} {
		_, err := parseFileNamePattern(p, time.UTC)
		if want == "" {
			if err != nil {
				t.Errorf("%q: %v", p, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error %v, want it to contain %q", p, err, want)
		}
	}
	if f, err := parseFileNamePattern(`r-%d.log\q`, time.UTC); err != nil || f.pattern != "r-%d.log/q" {
		t.Errorf("a backslash is a slash: %v %v", f, err)
	}
	if f := mustPattern(t, "r-%d{yyyy-MM-dd-XXX}.log", time.UTC); f.period != periodDay {
		t.Errorf("XXX: period %d", f.period)
	}
}

// RollingCalendar's period boundaries, in the zone of the primary %d, across Paris's DST changes
// (dst-daily and dst-hourly).
func TestFileNamePattern_periods(t *testing.T) {
	paris := mustZone(t, "Europe/Paris")
	for _, c := range []struct {
		pattern     string
		local       *time.Location
		at          string
		start, next string
	}{
		{"r-%d.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T00:00:00Z", "2026-12-26T00:00:00Z"},
		{"r-%d.log", paris, "2026-12-24T23:30:00Z", "2026-12-24T23:00:00Z", "2026-12-25T23:00:00Z"},
		{"r-%d{yyyy-MM-dd,UTC}.log", paris, "2026-12-24T23:30:00Z", "2026-12-24T00:00:00Z", "2026-12-25T00:00:00Z"},
		{"r-%d.log", paris, "2026-03-28T12:00:00Z", "2026-03-27T23:00:00Z", "2026-03-28T23:00:00Z"},
		{"r-%d.log", paris, "2026-03-29T12:00:00Z", "2026-03-28T23:00:00Z", "2026-03-29T22:00:00Z"},
		{"r-%d.log", paris, "2026-10-25T12:00:00Z", "2026-10-24T22:00:00Z", "2026-10-25T23:00:00Z"},
		// 02:30 CEST floors to 02:00, which repeats: GregorianCalendar takes the second (CET).
		{"r-%d{yyyy-MM-dd-HH}.log", paris, "2026-10-25T00:30:00Z", "2026-10-25T01:00:00Z", "2026-10-25T02:00:00Z"},
		{"r-%d{yyyy-MM-dd-HH}.log", paris, "2026-10-25T01:30:00Z", "2026-10-25T01:00:00Z", "2026-10-25T02:00:00Z"},
		{"r-%d{yyyy-MM-dd-HH}.log", paris, "2026-03-29T00:30:00Z", "2026-03-29T00:00:00Z", "2026-03-29T01:00:00Z"},
		{"r-%d{yyyy-MM-dd-HH}.log", paris, "2026-03-29T01:30:00Z", "2026-03-29T01:00:00Z", "2026-03-29T02:00:00Z"},
		{"r-%d{yyyy-MM}.log", time.UTC, "2026-12-15T10:00:00Z", "2026-12-01T00:00:00Z", "2027-01-01T00:00:00Z"},
		{"r-%d{yyyy-MM-dd_HH-mm}.log", time.UTC, "2026-12-25T10:00:30Z", "2026-12-25T10:00:00Z", "2026-12-25T10:01:00Z"},
		{"r-%d{yyyy-MM-dd_HH-mm-ss}.log", time.UTC, "2026-12-25T10:00:30.5Z", "2026-12-25T10:00:30Z", "2026-12-25T10:00:31Z"},
		{"r-%d{yyyy-MM-dd_HH-mm-ss-SSS}.log", time.UTC, "2026-12-25T10:00:30.5Z", "2026-12-25T10:00:30.5Z", "2026-12-25T10:00:30.501Z"},
	} {
		f := mustPattern(t, c.pattern, c.local)
		at := mustTime(t, c.at)
		if got := f.periodStart(at); !got.Equal(mustTime(t, c.start)) {
			t.Errorf("%s at %s: start %s, want %s", c.pattern, c.at, got.UTC().Format(time.RFC3339Nano), c.start)
		}
		if got := f.nextPeriod(at); !got.Equal(mustTime(t, c.next)) {
			t.Errorf("%s at %s: next %s, want %s", c.pattern, c.at, got.UTC().Format(time.RFC3339Nano), c.next)
		}
	}
	f := mustPattern(t, "r-%d.log", paris)
	if got := f.endOfNextNthPeriod(mustTime(t, "2026-03-30T12:00:00Z"), -2); !got.Equal(mustTime(t, "2026-03-27T23:00:00Z")) {
		t.Errorf("two days back: %s", got.UTC())
	}
}

// RollingCalendar.periodBarriersCrossed, as TimeBasedArchiveRemover counts the periods to clean.
func TestFileNamePattern_barriers(t *testing.T) {
	paris := mustZone(t, "Europe/Paris")
	for _, c := range []struct {
		pattern    string
		local      *time.Location
		start, end string
		want       int64
	}{
		{"r-%d.log", time.UTC, "2026-12-25T10:00:00Z", "2027-01-26T10:00:00Z", 32},
		{"r-%d.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T23:00:00Z", 0},
		{"r-%d.log", time.UTC, "2026-12-25T23:00:00Z", "2026-12-26T01:00:00Z", 1},
		{"r-%d.log", paris, "2026-03-28T12:00:00Z", "2026-03-29T12:00:00Z", 1},
		{"r-%d.log", paris, "2026-10-24T12:00:00Z", "2026-10-26T12:00:00Z", 2},
		{"r-%d{yyyy-MM-dd-HH}.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T13:30:00Z", 3},
		{"r-%d{yyyy-MM-dd_HH-mm}.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T10:03:30Z", 3},
		{"r-%d{yyyy-MM-dd_HH-mm-ss}.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T10:00:03.5Z", 3},
		{"r-%d{yyyy-MM-dd_HH-mm-ss-SSS}.log", time.UTC, "2026-12-25T10:00:00Z", "2026-12-25T10:00:00.003Z", 3},
		{"r-%d{yyyy-MM}.log", time.UTC, "2026-10-15T10:00:00Z", "2027-01-15T10:00:00Z", 3},
		{"r-%d{yyyy-MM}.log", paris, "2026-10-31T23:30:00Z", "2026-11-01T00:30:00Z", 0},
	} {
		f := mustPattern(t, c.pattern, c.local)
		if got := f.periodBarriersCrossed(mustTime(t, c.start), mustTime(t, c.end)); got != c.want {
			t.Errorf("%s %s..%s: %d, want %d", c.pattern, c.start, c.end, got, c.want)
		}
	}
}

func TestFileNamePattern_regexes(t *testing.T) {
	f := mustPattern(t, "logs/reaper-%d.%i.log.gz", time.UTC)
	re, err := f.stemRegex(mustTime(t, "2026-12-25T10:00:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{
		"reaper-2026-12-25.0.log.gz": true, "reaper-2026-12-25.12.log.gz": true, "reaper-2026-12-25x3xlogxgz": true,
		"reaper-2026-12-24.0.log.gz": false, "reaper-2026-12-25.0.log": false, "logs/reaper-2026-12-25.0.log.gz": false,
	} {
		if re.MatchString(name) != want {
			t.Errorf("stem regex %s on %q: %v", re, name, !want)
		}
	}
	if _, err := mustPattern(t, "r[-%d.%i.log", time.UTC).stemRegex(time.Now()); err == nil {
		t.Error("an unbalanced [: no error")
	}
	for _, c := range []struct {
		pattern, name string
		want          bool
	}{
		{"reaper-%d.log", "reaper-2026-12-24.log", true},
		{"reaper-%d.log", "reaper.log", false},
		{"reaper-%d{yyyy-MM-dd-HH}.log", "reaper-2026-12-24-10.log", true},
		{"reaper-%d{MMM-yyyy}.log", "reaper-Dec-2026.log", true},
		{"reaper-%d{MMMM-yyyy}.log", "reaper-December-2026.log", true},
		{"reaper-%d{EEE}.log", "reaper-Fri.log", true},
		{"reaper-%d{EEEE}.log", "reaper-Friday.log", true},
		{"reaper-%d{yyyy-a}.log", "reaper-2026-PM.log", true},
		{"reaper-%d{yyyyZ}.log", "reaper-2026+0100.log", true},
		{"reaper-%d{yyyy.MM}.log", "reaper-2026x12.log", false},
		{"reaper-%d{yyyy'T'}.log", "reaper-2026T.log", true},
		{"reaper-%d{yyyy_XX}.log", "reaper-2026_XX.log", true},
		{"reaper-%i.log", "reaper-3.log", true},
	} {
		got, err := mustPattern(t, c.pattern, time.UTC).matches(c.name)
		if err != nil || got != c.want {
			t.Errorf("%s matches %q: %v %v, want %v", c.pattern, c.name, got, err, c.want)
		}
	}
	if _, err := mustPattern(t, "r(-%d.log", time.UTC).matches("x"); err == nil {
		t.Error("an unbalanced (: no error")
	}
}

func FuzzFileNamePattern(f *testing.F) {
	for _, s := range []string{"reaper-%d.log.gz", "r-%d{yyyy-MM-dd-HH}.%i.log", "%d{yyyy-MM,aux}/r-%d.zip",
		"r-%d{yyyy-MM-dd_HH-mm-ss-SSS,Europe/Paris}", "r-%d{hh}", "r-%3i-%d{yyyy-MM}", "r(%d)\\x"} {
		f.Add(s, int64(1798200000000))
	}
	paris := mustZone(f, "Europe/Paris")
	f.Fuzz(func(t *testing.T, p string, ms int64) {
		ms %= 1 << 46 // within about 2200 years of the epoch
		fp, err := parseFileNamePattern(p, paris)
		if err != nil {
			return
		}
		at := time.UnixMilli(ms)
		_ = fp.name(at, 3)
		_ = fp.withoutCompression().name(at, 3)
		_, _ = fp.stemRegex(at)
		_, _ = fp.matches(p)
		if fp.checkTimeBased() != nil {
			return
		}
		if next := fp.nextPeriod(at); !next.After(at) {
			t.Fatalf("%q at %s: next period %s is not after it", p, at.UTC(), next.UTC())
		}
	})
}

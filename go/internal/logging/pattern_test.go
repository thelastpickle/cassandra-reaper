package logging

import (
	"bufio"
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// captureDir holds Capture.java's inputs and outputs (logback 1.5.34, Dropwizard 5.0.2).
const captureDir = "testdata/logback"

// capturePattern is one line of patterns.txt.
type capturePattern struct{ name, zone, pattern string }

// captureResult is one pattern's section of a capture.<zone>.out.
type captureResult struct {
	failed bool     // Java logged a WARN or ERROR status, or the layout did not start
	lines  []string // per event, the layout's output
}

func readPatterns(t testing.TB) []capturePattern {
	t.Helper()
	var out []capturePattern
	for _, line := range readLines(t, "patterns.txt") {
		f := strings.SplitN(line, "\t", 3)
		out = append(out, capturePattern{name: f[0], zone: f[1], pattern: f[2]})
	}
	return out
}

func readLines(t testing.TB, name string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(captureDir, name))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

// captureEvent is one line of events.txt as a Go record: the logger "ROOT" is the root logger
// (""), an exception is the error attribute, whose text is "class: message".
type captureEvent struct {
	logger string
	record slog.Record
}

var captureLevels = map[string]slog.Level{
	"TRACE": LevelTrace, "DEBUG": slog.LevelDebug, "INFO": slog.LevelInfo, "WARN": slog.LevelWarn, "ERROR": slog.LevelError,
}

func readEvents(t testing.TB) []captureEvent {
	t.Helper()
	var out []captureEvent
	for _, line := range readLines(t, "events.txt") {
		f := strings.Split(line, "\t")
		ms, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		name := f[2]
		if name == "ROOT" {
			name = ""
		}
		r := slog.NewRecord(time.UnixMilli(ms), captureLevels[f[1]], javaUnescape(f[3]), 0)
		r.AddAttrs(slog.String(LoggerAttr, name))
		if len(f) > 4 {
			r.AddAttrs(slog.Any(errorAttr, errors.New(f[4]+": "+f[5])))
		}
		out = append(out, captureEvent{logger: name, record: r})
	}
	return out
}

// javaUnescape reads Capture.java's message escapes: \n, \t and \\.
func javaUnescape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// outUnescape reads the layout output's escapes in a capture file: \\, \n, \r and \t.
func outUnescape(s string) string {
	r := strings.NewReplacer(`\\`, `\`, `\n`, "\n", `\r`, "\r", `\t`, "\t")
	return r.Replace(s)
}

func readCapture(t testing.TB, zone string) map[string]*captureResult {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(captureDir, "capture."+strings.ReplaceAll(zone, "/", "-")+".out"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*captureResult{}
	var cur *captureResult
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "# system zone: "):
			if got := strings.TrimPrefix(line, "# system zone: "); got != zone {
				t.Fatalf("capture for %s was made in %s", zone, got)
			}
		case strings.HasPrefix(line, "=== "):
			cur = &captureResult{}
			out[strings.TrimPrefix(line, "=== ")] = cur
		case strings.HasPrefix(line, "status "), strings.HasPrefix(line, "start threw: "), line == "started: false":
			cur.failed = true
		case line == "started: true":
		default:
			_, text, ok := strings.Cut(line, "\t")
			if !ok {
				t.Fatalf("unexpected capture line %q", line)
			}
			cur.lines = append(cur.lines, outUnescape(text))
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// appenderZone is the *time.Location config.javaTimeZone holds for a capture's appender zone.
// PST is a zone named as Java names it: config's decoder checks a pattern with Java's ID for the
// short IDs (TestDecodeLogging_logFormatShortZone), which Go otherwise holds as their target.
func appenderZone(t testing.TB, id string) *time.Location {
	t.Helper()
	switch id {
	case "UTC":
		return time.UTC
	case "GMT+02:00":
		return time.FixedZone("GMT+02:00", 2*3600)
	case "PST":
		return time.FixedZone("PST", -8*3600)
	}
	loc, err := time.LoadLocation(id)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

// refusedByGo are the captures Java prints without a warning that Go refuses: words, letters,
// locales and zones Go does not print as logback does.
var refusedByGo = map[string]string{
	"date-letter-q":        "%d letter Q (quarter) is not supported",
	"date-letter-n":        "%d letter n (nano of second) is not supported",
	"date-letter-brackets": "%d optional sections ([...]) are not supported",
	"locale-enmgb":         "only en and en-US are supported (en-GB prints am/pm)",
	"locale-fr":            "only en and en-US are supported",
	"locale-demch":         "only en and en-US are supported",
	"locale-xx":            "only en and en-US are supported (Java falls back to its root locale)",
	"zone-systemv_est5":    "Go's zone data has no SystemV zones",
	"composite-unclosed":   "", // Java fails too: listed so the composite rule below does not hide it
}

// refusedByGoPrefix: every capture of these families is refused by Go (Java prints them).
var refusedByGoPrefix = []string{"refused-", "composite-"}

// throwableForms maps the Java texts of an event's exception, per converter family (from the
// word-ex, word-rEx, ex-option-short, word-dwEx and word-dwREx captures), to what Go prints for
// the error attribute: its text and a newline, or its lines after "! ". Go has no stack trace;
// everything else in a line must match.
func throwableForms(t testing.TB, java map[string]*captureResult, events []captureEvent) []map[string]string {
	t.Helper()
	forms := make([]map[string]string, len(events))
	for i, e := range events {
		var errText string
		e.record.Attrs(func(a slog.Attr) bool {
			if a.Key == errorAttr {
				errText = a.Value.String()
			}
			return true
		})
		if errText == "" {
			continue
		}
		forms[i] = map[string]string{}
		for name, goText := range map[string]string{
			"word-ex": errText + "\n", "word-rEx": errText + "\n", "ex-option-short": errText + "\n",
			"word-dwEx": prefixLines(errText), "word-dwREx": prefixLines(errText),
		} {
			line := java[name].lines[i]
			if name == "ex-option-short" {
				_, jt, _ := strings.Cut(line, "\n")
				forms[i][jt] = goText
				continue
			}
			jt := line[strings.Index(line, "|")+1 : strings.LastIndex(line, "|")]
			forms[i][jt] = goText
		}
	}
	return forms
}

// Every capture: Go refuses what Java refuses or warns about, and prints what Java prints, byte
// for byte, the exception's text aside (throwableForms).
func TestParsePattern_captures(t *testing.T) {
	patterns := readPatterns(t)
	events := readEvents(t)
	for _, system := range []string{"UTC", "Europe/Paris"} {
		local := appenderZone(t, system)
		java := readCapture(t, system)
		forms := throwableForms(t, java, events)
		for _, p := range patterns {
			t.Run(system+"/"+p.name, func(t *testing.T) {
				want, ok := java[p.name]
				if !ok {
					t.Fatalf("no capture for %s", p.name)
				}
				f, err := parsePattern(p.pattern, appenderZone(t, p.zone), local)
				_, refused := refusedByGo[p.name]
				for _, prefix := range refusedByGoPrefix {
					refused = refused || strings.HasPrefix(p.name, prefix)
				}
				switch {
				case want.failed || refused:
					if err == nil {
						t.Fatalf("parsePattern(%q) succeeded; Java: failed %v, refused by Go %v", p.pattern, want.failed, refused)
					}
					return
				case err != nil:
					t.Fatalf("parsePattern(%q): %v", p.pattern, err)
				}
				if len(want.lines) != len(events) {
					t.Fatalf("%d captured lines for %d events", len(want.lines), len(events))
				}
				for i, e := range events {
					expect := want.lines[i]
					for jt, gt := range forms[i] {
						expect = strings.ReplaceAll(expect, jt, gt)
					}
					if got := string(f.Format(e.record, e.logger)); got != expect {
						t.Errorf("event %d:\n got %q\nwant %q", i, got, expect)
					}
				}
			})
		}
	}
}

// The acceptance criterion: the image's default pattern and Dropwizard's default pattern match
// Java's captures (also rows of TestParsePattern_captures; named here so a failure names them).
func TestParsePattern_defaults(t *testing.T) {
	events := readEvents(t)
	for _, system := range []string{"UTC", "Europe/Paris"} {
		java := readCapture(t, system)
		forms := throwableForms(t, java, events)
		local := appenderZone(t, system)
		for name, c := range map[string]struct {
			pattern string
			zone    *time.Location
		}{
			"image-default":           {"%-6level [%d] [%t] %logger{5} - %msg %n", time.UTC},
			"dw-default-utc":          {DefaultLogFormat, time.UTC},
			"dw-default-europe_paris": {DefaultLogFormat, appenderZone(t, "Europe/Paris")},
			"dw-default-gmtp02_00":    {DefaultLogFormat, appenderZone(t, "GMT+02:00")},
		} {
			f, err := parsePattern(c.pattern, c.zone, local)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			for i, e := range events {
				expect := java[name].lines[i]
				for jt, gt := range forms[i] {
					expect = strings.ReplaceAll(expect, jt, gt)
				}
				if got := string(f.Format(e.record, e.logger)); got != expect {
					t.Errorf("%s/%s event %d:\n got %q\nwant %q", system, name, i, got, expect)
				}
			}
		}
	}
}

// FuzzParsePattern: no pattern panics; one that parses formats a record, twice the same.
func FuzzParsePattern(f *testing.F) {
	for _, p := range readPatterns(f) {
		f.Add(p.pattern)
	}
	r := slog.NewRecord(time.UnixMilli(1751385599123), slog.LevelWarn, "msg é 😀", 0)
	r.AddAttrs(slog.String(LoggerAttr, "a.b.C"), slog.Int("n", 1), slog.Any(errorAttr, errors.New("boom\nline")),
		slog.Group("g", slog.String("k", "v w")))
	f.Fuzz(func(t *testing.T, pattern string) {
		p, err := parsePattern(pattern, SystemZone, time.UTC)
		if err != nil {
			return
		}
		a, b := p.Format(r, "a.b.C"), p.Format(r, "a.b.C")
		if string(a) != string(b) {
			t.Fatalf("%q formats %q then %q", pattern, a, b)
		}
	})
}

// mustParse parses with UTC as the system zone.
func mustParse(t *testing.T, pattern string, zone *time.Location) *patternFormatter {
	t.Helper()
	f, err := parsePattern(pattern, zone, time.UTC)
	if err != nil {
		t.Fatalf("parsePattern(%q): %v", pattern, err)
	}
	return f
}

// formatAttrs formats a record with message "m" and attrs.
func formatAttrs(f Formatter, logger string, level slog.Level, attrs ...slog.Attr) string {
	r := slog.NewRecord(time.UnixMilli(1735689600005), level, "m", 0)
	r.AddAttrs(attrs...)
	return string(f.Format(r, logger))
}

// Review Focus 3: the modifiers on every word, counting UTF-16 code units (é is one, 😀 two).
func TestParsePattern_modifiers(t *testing.T) {
	r := func(msg string) slog.Record {
		return slog.NewRecord(time.UnixMilli(1735689600005), slog.LevelInfo, msg, 0)
	}
	for _, c := range []struct {
		pattern, msg, logger, want string
	}{
		{"[%-6level]", "x", "", "[INFO  ]"},
		{"[%6level]", "x", "", "[  INFO]"},
		{"[%.3level]", "x", "", "[NFO]"},
		{"[%.-3level]", "x", "", "[INF]"},
		{"[%10.20logger]", "x", "a.b", "[       a.b]"},
		{"[%10.20logger]", "x", "abcdefghij.klmnopqrstuv", "[defghij.klmnopqrstuv]"},
		{"[%-10.-3msg]", "abcdef", "", "[abc]"}, // truncated, then not padded
		{"[%-10.-3msg]", "ab", "", "[ab        ]"},
		{"[%5msg]", "😀", "", "[   😀]"},
		{"[%5msg]", "é", "", "[    é]"},
		{"[%.1msg]", "😀", "", "[?]"},
		{"[%.-1msg]", "😀", "", "[?]"},
		{"[%.2msg]", "é😀", "", "[😀]"},
		{"[%-3t]", "x", "", "[main]"},
		{"[%6t]", "x", "", "[  main]"},
		{"[%.2d]", "x", "", "[05]"},
		{"[%-25d]", "x", "", "[2025-01-01 00:00:00,005  ]"},
		{"[%3n]", "x", "", "[  \n]"},
		{"[%-3.-1n]", "x", "", "[\n  ]"},
		{"[%0level]", "x", "", "[INFO]"},
		{"[%.0level]", "x", "", "[]"},
		{"[%40msg]", "x", "", "[                                       x]"},
		{"[%-2147483648level]", "x", "", "[INFO]"}, // -MIN_VALUE stays negative: no padding
	} {
		f := mustParse(t, c.pattern, time.UTC)
		if got := string(f.Format(r(c.msg), c.logger)); got != c.want {
			t.Errorf("%s with %q: got %q, want %q", c.pattern, c.msg, got, c.want)
		}
	}
}

// Every word logback 1.5.34 or DropwizardLayout knows and Go does not print, every composite and
// unknown words are refused naming the word; so are bad modifiers, escapes and unterminated
// conversions, naming the modifier or the column.
func TestParsePattern_refused(t *testing.T) {
	for _, w := range []string{"ms", "micros", "ep", "epoch", "r", "relative", "C", "class", "M", "method",
		"L", "line", "F", "file", "X", "mdc", "cn", "contextName", "caller", "marker", "kvp", "maskedKvp",
		"property", "lsn", "sn", "sequenceNumber", "foo", "Level", "dwTimezone", "msg1"} {
		_, err := parsePattern("%"+w+" %m", time.UTC, time.UTC)
		if err == nil || !strings.Contains(err.Error(), "%"+w+" is not supported by Go Reaper") {
			t.Errorf("%%%s: %v", w, err)
		}
	}
	for _, w := range []string{"replace", "black", "red", "green", "yellow", "blue", "magenta", "cyan", "white",
		"gray", "boldRed", "boldGreen", "boldYellow", "boldBlue", "boldMagenta", "boldCyan", "boldWhite",
		"highlight", "prefix", "msg"} {
		_, err := parsePattern("%"+w+"(%m)", time.UTC, time.UTC)
		if err == nil || err.Error() != "%"+w+"(...) is not supported by Go Reaper" {
			t.Errorf("%%%s(: %v", w, err)
		}
	}
	for pattern, want := range map[string]string{
		"%(%m)":            "%(...) is not supported by Go Reaper",
		"%-5(%m)":          "%(...) is not supported by Go Reaper",
		"%5.level":         `the format modifier "%5." ends with '.'`,
		"%5x5level":        "%x5level is not supported",
		"% 5level":         `the format modifier "% 5" is not a number`,
		"%99999level":      `the format modifier "%99999" is too wide`,
		"%.99999999999m":   `the format modifier "%.99999999999" is not a number`,
		"%.-2147483648m":   `the format modifier "%.-2147483648" has a maximum logback cannot apply`,
		"a\\qb":            `\q at column 3 is not a logback escape`,
		"%m\\{":            `\{ at column 4 is not a logback escape`,
		"%":                "the pattern ends inside a conversion",
		"%-5":              "the pattern ends inside a conversion",
		"%d{":              "the pattern ends inside a conversion",
		"%d{HH":            "the pattern ends inside a conversion's {options}",
		"%d{'HH}":          "the pattern ends inside a conversion's {options}",
		"%d{'HH\\":         "the pattern ends inside a conversion's {options}",
		"%d{'HH\\'}":       "the pattern ends inside a conversion's {options}",
		"%logger{x}":       "%logger{x}: the option is not a number",
		"%c{5x}":           "%c{5x}: the option is not a number",
		"%ex{x}":           "%ex{x}: the option is not full, short or a number",
		"%dwREx{a,b}":      "%dwREx{a}: the option is not full, short or a number",
		"":                 "the pattern is empty",
		"%d{HH, Mars/X}":   `%d time zone "Mars/X" is not in Go Reaper's zone database`,
		"%d{HH, Local}":    `%d time zone "Local" is not a java.time zone ID`,
		"%d{HH, , en}":     `%d time zone "en" is not a java.time zone ID`,
		"%d{HH, UTC, fr}":  `%d locale "fr" is not supported`,
		"%d{Q}":            `%d pattern letter 'Q' is not supported by Go Reaper`,
		"%d{HH:mm VV}":     `%d pattern letter 'V' is not supported by Go Reaper`,
		"%d{yyyy-MM-dd #}": `%d pattern "yyyy-MM-dd #" uses '#'`,
		"%d{HH 'x}":        `%d pattern "HH 'x" ends inside a quoted literal`,
		"%d{SSSSSSSSSS}":   `%d pattern "SSSSSSSSSS" has too many 'S' letters`,
		"%d{'a\\}":         "the pattern ends inside a conversion's {options}",
		"%4097level":       `the format modifier "%4097" is too wide`,
		"%.2147483648m":    `the format modifier "%.2147483648" is not a number`,
		"%-2147483649m":    `the format modifier "%-2147483649" is not a number`,
		// Java identifier parts (Character.isIdentifierIgnorable included) continue the word.
		"%m\x08":   "%m\x08 is not supported",
		"%m\x0e":   "%m\x0e is not supported",
		"%m\x1b":   "%m\x1b is not supported",
		"%m\x7f":   "%m\x7f is not supported",
		"%m\u009f": "%m\u009f is not supported",
		"%m\u00e9": "%mé is not supported",
		"%m\u200b": "%m\u200b is not supported",
	} {
		_, err := parsePattern(pattern, time.UTC, time.UTC)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want %q", pattern, err, want)
		}
	}
}

// What logback accepts silently, Go prints the same way: a ')' ends the pattern, options on
// words that take none are ignored, a negative abbreviation is none, a trailing backslash is
// dropped, "\_" is nothing.
func TestParsePattern_accepted(t *testing.T) {
	for pattern, want := range map[string]string{
		"a)b %m":            "a",
		"%m)x":              "m",
		"%m){x}y":           "m",
		"%m)\\%x":           "m",
		"%m))":              "m",
		"[%level{x}]":       "[INFO]",
		"[%logger{-1}]":     "[a.b.C]",
		"[%logger{+1}]":     "[a.b.C]",
		"[%logger{ 0 }]":    "[C]",
		"[%logger{'0'}]":    "[C]",
		"[%logger{0,9}]":    "[C]",
		"%m\\":              "m",
		"a\\_b\\\\c":        "ab\\c",
		"%m%nopex":          "m",
		"%m%ex{SHORT}":      "m",
		"%m%ex{-3}":         "m",
		"%m%ex{full,a,b}":   "m",
		"[%d{''}]":          "[]",
		"[%d{\"''\"}]":      "[']",
		"[%d{\"'a''b'\"}]":  "[a'b]",
		"[%d{HH\\mm}]":      "[00\\00]",
		"[%d{\"HH,mm\"}]":   "[00,00]",
		"[%d{HHé}]":         "[00é]",
		"[%d{yyyy, +01}]":   "[2025]",
		"[%d{yyyy, UTC, }]": "[2025]",
		"[%d{a, UTC, EN}]":  "[AM]",
		"[%d{a,UTC,en-us}]": "[AM]",
		"[%d{HH@mm`}]":      "[00@00`]",
		"[%d{HHÀ}]":         "[00À]",
		"%m\U00010000":      "m\U00010000", // a rune outside the BMP ends a word, even a letter
		"%m\t":              "m\t",
		"%m\r":              "m\r",
		"%m\x1c":            "m\x1c",
		"%m~":               "m~",
		"%m\u00a0":          "m\u00a0",
		"[%4096msg]":        "[" + strings.Repeat(" ", 4095) + "m]",
		"[%.2147483647m]":   "[m]",
	} {
		f := mustParse(t, pattern, time.UTC)
		got := formatAttrs(f, "a.b.C", slog.LevelInfo)
		if got != want {
			t.Errorf("%q: got %q, want %q", pattern, got, want)
		}
	}
}

// %msg's attributes are what slog.TextHandler prints after msg=, for every kind of value; the
// top-level logger, thread and error are left out, nested ones are not.
func TestParsePattern_message(t *testing.T) {
	at := time.Date(2026, 12, 24, 10, 11, 12, 13_000_000, time.UTC)
	cases := [][]slog.Attr{
		{},
		{slog.String("s", "needs quotes"), slog.String("e", ""), slog.String("q", `a"b`), slog.String("u", "é😀")},
		{slog.Int("i", -3), slog.Uint64("u", 7), slog.Float64("f", 1.5), slog.Bool("b", true)},
		{slog.Duration("d", 1500*time.Millisecond), slog.Time("t", at)},
		{slog.Any("cause", errors.New("x y")), slog.Any("nil", nil), slog.Any("list", []int{1, 2})},
		{slog.Group("g", slog.String("a", "1"), slog.Group("h", slog.Int("b", 2)))},
		{slog.Group("empty")},
		{slog.String("msg", "user msg"), slog.String("level", "user level"), slog.String("time", "user time")},
		{slog.Any("level", slog.LevelWarn), slog.Int("", 3), slog.String("key with space", "v")},
		{slog.Group("g", slog.String(LoggerAttr, "n"), slog.String(ThreadAttr, "t"), slog.Any(errorAttr, errors.New("e")))},
		{slog.Group("", slog.String("inl", "ined"), slog.String(LoggerAttr, "dropped"))},
	}
	f := mustParse(t, "%m%nopex", time.UTC)
	for _, attrs := range cases {
		var want strings.Builder
		h := slog.NewTextHandler(&want, nil)
		r := slog.NewRecord(time.Time{}, slog.LevelInfo, "m", 0) // no time= field
		r.AddAttrs(attrs...)
		if err := h.Handle(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		text := strings.TrimSuffix(strings.TrimPrefix(want.String(), "level=INFO msg=m"), "\n")
		text = strings.ReplaceAll(text, " logger=dropped", "") // the inlined group's logger is top-level
		all := append([]slog.Attr{slog.String(LoggerAttr, "x.Y"), slog.String(ThreadAttr, "run-1"),
			slog.Any(errorAttr, errors.New("boom"))}, attrs...)
		r2 := slog.NewRecord(at, slog.LevelInfo, "m", 0)
		r2.AddAttrs(all...)
		if got := string(f.Format(r2, "x.Y")); got != "m"+text {
			t.Errorf("attrs %v:\n got %q\nwant %q", attrs, got, "m"+text)
		}
	}
}

// %t prints the top-level thread attribute (its value's text), main without one.
func TestParsePattern_thread(t *testing.T) {
	f := mustParse(t, "[%t] %m%nopex", time.UTC)
	for _, c := range []struct {
		attrs []slog.Attr
		want  string
	}{
		{nil, "[main] m"},
		{[]slog.Attr{slog.String(ThreadAttr, "run-1")}, "[run-1] m"},
		{[]slog.Attr{slog.Int(ThreadAttr, 7), slog.String(ThreadAttr, "second")}, "[7] m"},
		{[]slog.Attr{slog.Group("g", slog.String(ThreadAttr, "inner"))}, "[main] m g.thread=inner"},
	} {
		if got := formatAttrs(f, "", slog.LevelInfo, c.attrs...); got != c.want {
			t.Errorf("%v: got %q, want %q", c.attrs, got, c.want)
		}
	}
}

// The throwable words print the error attribute's text and a newline, Dropwizard's each line
// after "! " (one leading tab dropped); nothing without an error. A pattern with no throwable
// word gets %ex at its end (EnsureExceptionHandling); %nopex turns that off.
func TestParsePattern_throwable(t *testing.T) {
	multi := slog.Any(errorAttr, errors.New("outer\n\tat inner\nmore"))
	for _, c := range []struct {
		pattern string
		attrs   []slog.Attr
		want    string
	}{
		{"%m%n%ex", []slog.Attr{multi}, "m\nouter\n\tat inner\nmore\n"},
		{"%m%n%rEx", []slog.Attr{multi}, "m\nouter\n\tat inner\nmore\n"},
		{"%m%n%dwEx", []slog.Attr{multi}, "m\n! outer\n! at inner\n! more\n"},
		{"%m%n%dwREx", []slog.Attr{multi}, "m\n! outer\n! at inner\n! more\n"},
		{"%m%n", []slog.Attr{multi}, "m\nouter\n\tat inner\nmore\n"},
		{"%m%n%nopex", []slog.Attr{multi}, "m\n"},
		{"%m%n%ex", nil, "m\n"},
		{"%m%n%dwEx", nil, "m\n"},
		{"%m%n", nil, "m\n"},
		{"%m|%3ex|", nil, "m|   |"},
		{"%m%n%ex", []slog.Attr{slog.String(errorAttr, "as text")}, "m\nas text\n"},
		{"%m%n%ex", []slog.Attr{slog.Any(errorAttr, errors.New("first")), slog.Any(errorAttr, errors.New("second"))}, "m\nfirst\n"},
		{"%m%n", []slog.Attr{slog.Group("g", slog.Any(errorAttr, errors.New("nested")))}, "m g.error=nested\n"},
	} {
		if got := formatAttrs(mustParse(t, c.pattern, time.UTC), "", slog.LevelError, c.attrs...); got != c.want {
			t.Errorf("%q %v: got %q, want %q", c.pattern, c.attrs, got, c.want)
		}
	}
}

// %dwTimeZone is replaced by the appender zone's ID before parsing; SystemZone's stands for the
// system zone inside a %d option and prints as the system zone's name elsewhere.
func TestParsePattern_dwTimeZone(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		pattern     string
		zone, local *time.Location
		want        string
	}{
		{"[%dwTimeZone] %d{HH:mm,%dwTimeZone}", paris, time.UTC, "[Europe/Paris] 01:00"},
		{"[%dwTimeZoneX]", time.UTC, time.UTC, "[UTCX]"},
		{"[%dwTimeZone] %d{HH:mm,%dwTimeZone}", SystemZone, paris, "[Europe/Paris] 01:00"},
		{"[%dwTimeZone] %d{HH:mm}", SystemZone, paris, "[Europe/Paris] 01:00"},
		{"[%dwTimeZone]", nil, time.UTC, "[UTC]"},
		{"[%dwTimeZone]", time.FixedZone("GMT+02:00", 7200), time.UTC, "[GMT+02:00]"},
		{"[\uE000]", time.UTC, time.UTC, "[\uE000]"},
	} {
		f, err := parsePattern(c.pattern, c.zone, c.local)
		if err != nil {
			t.Fatalf("%q: %v", c.pattern, err)
		}
		if got := formatAttrs(f, "", slog.LevelInfo); got != c.want {
			t.Errorf("%q in %v: got %q, want %q", c.pattern, c.zone, got, c.want)
		}
	}
	f, err := ParsePattern("[%dwTimeZone]%nopex", SystemZone)
	if err != nil {
		t.Fatal(err)
	}
	if got := formatAttrs(f, "", slog.LevelInfo); got != "["+time.Local.String()+"]" {
		t.Errorf("ParsePattern with SystemZone: %q", got)
	}
	if _, err := parsePattern("[\uE000]", SystemZone, paris); err == nil || !strings.Contains(err.Error(), "U+E000") {
		t.Errorf("the marker in a pattern for SystemZone: %v", err)
	}
}

// %d's zone option is ZoneId.of (beyond the captures).
func TestJavaZoneID(t *testing.T) {
	for id, off := range map[string]int{
		"Z": 0, "UTC": 0, "GMT": 0, "UT": 0, "GMT0": 0, "Etc/GMT+0": 0, "UTC+0": 0, "UTC-0": 0, "GMT-00": 0,
		"+1": 3600, "-1": -3600, "+18": 18 * 3600, "-18:00": -18 * 3600, "+1800": 18 * 3600, "+00:00:00": 0,
		"+01:02:03": 3723, "-010203": -3723, "UT+1": 3600, "UTC+01:30": 5400, "GMT-0530": -19800,
		"Zulu": 0, "+18:00:00": 18 * 3600, "-17:59:59": -64799, "+00:00:59": 59, "+0059": 3540,
		"Etc/GMT-2": 7200, "Asia/Kolkata": 19800,
	} {
		loc, err := javaZoneID(id, systemZone{loc: time.UTC})
		if err != nil {
			t.Errorf("%s: %v", id, err)
			continue
		}
		if _, got := time.UnixMilli(1735689600005).In(loc).Zone(); got != off {
			t.Errorf("%s: offset %d, want %d", id, got, off)
		}
	}
	for _, id := range []string{"", "z", "+", "-", "+5:30", "UTC+5:30", "+123", "GMT+123", "+19", "+18:01", "+05:60",
		"+05:00:60", "+0500:00", "+05:0000", "+05x00", "+ab", "+0a", "UTC0", "UT0", "utc", "EST", "MST", "HST", "ROC",
		"+1:", "+/1", "+0:00", "+00:/0", "+18:00:01", "+18:01:00", "@Paris", "[Paris",
		"Factory", "europe/paris", "Europe/../Paris", "1abc", "a", "Ab cd", "Local", "GMT+", "UTCx", "#Paris", "Europe//Paris"} {
		if loc, err := javaZoneID(id, systemZone{loc: time.UTC}); err == nil {
			t.Errorf("%q: got %v, want an error", id, loc)
		}
	}
	paris, _ := time.LoadLocation("Europe/Paris")
	if loc, err := javaZoneID(localZoneMarker, systemZone{paris, localZoneMarker}); err != nil || loc != paris {
		t.Errorf("the marker: %v %v", loc, err)
	}
	if _, err := javaZoneID(localZoneMarker, systemZone{loc: paris}); err == nil {
		t.Error("the marker resolved where dwTimeZone was not SystemZone's")
	}
	if _, err := javaZoneID("x"+localZoneMarker, systemZone{paris, localZoneMarker}); err == nil || !strings.Contains(err.Error(), `"xEurope/Paris"`) {
		t.Errorf("the marker inside a zone: %v", err)
	}
}

// Offsets and fields beyond the captures: years past 9999, negative offsets, 12-hour clocks.
func TestDateFormat_fields(t *testing.T) {
	for hour, want := range map[int]string{0: "12 AM", 11: "11 AM", 12: "12 PM", 23: "11 PM"} {
		elems, _ := parseDatePattern("hh a")
		at := time.Date(2025, 1, 1, hour, 0, 0, 0, time.UTC)
		if got := string((&dateFormat{elems: elems, loc: time.UTC}).format(nil, at)); got != want {
			t.Errorf("hh a at %d: got %q, want %q", hour, got, want)
		}
	}
	at := time.Date(12345, 3, 4, 13, 5, 6, 789_012_345, time.UTC)
	for pattern, want := range map[string]string{
		"yyyy": "+12345", "yyyyy": "12345", "yyyyyy": "012345", "yy": "45", "y": "12345", "yyy": "12345",
		"hh a": "01 PM", "h": "1", "M MM MMM MMMM MMMMM": "3 03 Mar March M", "d dd": "4 04",
		"E EE EEE EEEE EEEEE": "Sun Sun Sun Sunday S", "S SS SSS SSSS": "7 78 789 7890",
	} {
		elems, err := parseDatePattern(pattern)
		if err != nil {
			t.Fatalf("%s: %v", pattern, err)
		}
		if got := string((&dateFormat{elems: elems, loc: time.UTC}).format(nil, at)); got != want {
			t.Errorf("%s: got %q, want %q", pattern, got, want)
		}
	}
	for _, c := range []struct {
		letter     byte
		count, off int
		want       string
	}{
		{'X', 1, -3600, "-01"}, {'X', 1, -5400, "-0130"}, {'X', 2, 3600, "+0100"}, {'X', 3, 3661, "+01:01"},
		{'X', 4, 3661, "+010101"}, {'x', 4, 3661, "+010101"}, {'X', 5, 3661, "+01:01:01"},
		{'x', 5, -3600, "-01:00"}, {'Z', 1, -3661, "-0101"}, {'Z', 4, -3661, "GMT-01:01:01"}, {'Z', 4, 3600, "GMT+01:00"},
		{'Z', 5, 0, "Z"}, {'x', 1, 0, "+00"}, {'X', 4, 0, "Z"}, {'x', 3, 59, "+00:00"}, {'x', 4, 59, "+000059"},
		{'X', 3, -59, "Z"}, {'X', 5, 60, "+00:01"}, {'X', 1, 3540, "+0059"},
	} {
		if got := string(appendOffset(nil, c.letter, c.count, c.off)); got != c.want {
			t.Errorf("%c×%d at %d: got %q, want %q", c.letter, c.count, c.off, got, c.want)
		}
	}
}

// Formatters are shared between goroutines: Format changes nothing (run with -race).
func TestParsePattern_concurrent(t *testing.T) {
	f := mustParse(t, "%-6level [%d] [%t] %logger{5} - %msg %n", time.UTC)
	want := formatAttrs(f, "io.cassandrareaper.service.RepairRunner", slog.LevelInfo, slog.Int("n", 1))
	done := make(chan string)
	for range 8 {
		go func() {
			var got string
			for range 200 {
				got = formatAttrs(f, "io.cassandrareaper.service.RepairRunner", slog.LevelInfo, slog.Int("n", 1))
			}
			done <- got
		}()
	}
	for range 8 {
		if got := <-done; got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

// The system zone NewHandlersIn is given is the JVM's default zone: %d without a zone, archive
// names and appenders with timeZone: system print in it, whatever time.Local is (CFG-16).
func TestNewHandlersIn_systemZone(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	saved := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = saved })

	dir := t.TempDir()
	var console bytes.Buffer
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{
		{Type: "console", Threshold: LevelAll, LogFormat: "%d{HH:mm} %d{HH:mm,UTC} %msg%n", TimeZone: time.UTC, Target: "stdout"},
		{Type: "console", Threshold: LevelAll, LogFormat: "system %d{HH:mm,%dwTimeZone}%n", TimeZone: SystemZone, Target: "stdout"},
		// UTC (Dropwizard's default) stays UTC although it is time.Local here.
		{Type: "console", Threshold: LevelAll, LogFormat: "default %d{HH:mm,%dwTimeZone} [%dwTimeZone]%n", TimeZone: time.UTC, Target: "stdout"},
		{Type: "file", Threshold: LevelAll, LogFormat: "%msg%n", TimeZone: time.UTC, File: &FileAppender{
			Archive: true, ArchivedLogFilenamePattern: filepath.Join(dir, "r-%d{yyyy-MM-dd_HH}.log"), ArchivedFileCount: 1,
		}},
	}}
	rl := RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{
		{Type: "console", Threshold: LevelAll, TimeZone: SystemZone, Target: "stdout"},
	}}
	before := time.Now()
	h, requestLog, closer, err := NewHandlersIn(cfg, rl, &console, &console, paris, nil)
	after := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	if err := h.Handle(t.Context(), slog.NewRecord(at, slog.LevelInfo, "hello", 0)); err != nil {
		t.Fatal(err)
	}
	requestLog.Log(t.Context(), AccessEvent{Start: at, End: at, RemoteAddr: "127.0.0.1:1", Method: "GET", Path: "/ping",
		Protocol: "HTTP/1.1", Status: 200})
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	out := console.String()
	for _, want := range []string{"11:00 10:00 hello\n", "system 11:00\n", "default 10:00 [UTC]\n", "02/Jan/2026:11:00:00 +0100"} {
		if !strings.Contains(out, want) {
			t.Errorf("console lacks %q:\n%s", want, out)
		}
	}
	var classic bytes.Buffer
	_, classicLog, classicCloser, err := NewHandlersIn(Config{Level: slog.LevelInfo}, RequestLogConfig{Type: RequestLogClassic,
		TimeZone: SystemZone, Appenders: []Appender{{Type: "console", Threshold: LevelAll, Target: "stdout"}}}, &classic, &classic, paris, nil)
	if err != nil {
		t.Fatal(err)
	}
	classicLog.Log(t.Context(), AccessEvent{Start: at, End: at, RemoteAddr: "127.0.0.1:1", Method: "GET", Path: "/ping",
		Protocol: "HTTP/1.1", Status: 200})
	if err := classicCloser.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(classic.String(), "02/Jan/2026:11:00:00 +0100") {
		t.Errorf("classic timeZone: system not in Paris time: %s", classic.String())
	}
	names := map[string]bool{}
	for _, at := range []time.Time{before, after} {
		names[filepath.Join(dir, "r-"+at.In(paris).Format("2006-01-02_15")+".log")] = true
	}
	found := false
	for name := range names {
		if _, err := os.Stat(name); err == nil {
			found = true
		}
	}
	if !found {
		entries, _ := os.ReadDir(dir)
		t.Errorf("no archive named in Paris time (%v) in %v", names, entries)
	}
}

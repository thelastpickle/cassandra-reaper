package logging

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Logback's %d (DateConverter, CachingDateFormatter): options are a java.time.DateTimeFormatter
// pattern (none, or ISO8601, is "yyyy-MM-dd HH:mm:ss,SSS"; STRICT is "yyyy-MM-dd'T'HH:mm:ss,SSS"),
// a java.time.ZoneId (none is the JVM's system zone) and a locale. Where Java warns and falls back
// to ISO8601 (a pattern DateTimeFormatter refuses) or fails to start (a zone ZoneId refuses), Go
// refuses the pattern; a letter Go does not print is refused by name.

const (
	iso8601Pattern       = "yyyy-MM-dd HH:mm:ss,SSS"
	strictISO8601Pattern = "yyyy-MM-dd'T'HH:mm:ss,SSS"
)

// dateFormat is a compiled %d: the elements of its pattern and the zone it prints in.
type dateFormat struct {
	elems []dateElem
	loc   *time.Location
}

// dateElem is a literal (letter 0) or a pattern letter repeated count times.
type dateElem struct {
	letter byte
	count  int
	lit    string
}

// newDateFormat compiles %d's options in the JVM's system zone sys (time.Local in production).
func newDateFormat(opts []string, sys systemZone) (*dateFormat, error) {
	pattern := iso8601Pattern
	if len(opts) > 0 {
		switch opts[0] {
		case "ISO8601":
		case "STRICT":
			pattern = strictISO8601Pattern
		default:
			pattern = opts[0]
		}
	}
	f := &dateFormat{loc: sys.loc}
	if len(opts) > 1 {
		loc, err := javaZoneID(opts[1], sys)
		if err != nil {
			return nil, err
		}
		f.loc = loc
	}
	if len(opts) > 2 {
		switch strings.ToLower(opts[2]) {
		case "", "en", "en-us":
		default:
			return nil, fmt.Errorf("%%d locale %q is not supported by Go Reaper, which prints dates in English (en or en-US)", opts[2])
		}
	}
	elems, err := parseDatePattern(pattern)
	if err != nil {
		return nil, err
	}
	f.elems = elems
	return f, nil
}

// maxLetters is the most of each supported letter DateTimeFormatter accepts.
var maxLetters = map[byte]int{
	'y': 19, 'u': 19, 'M': 5, 'd': 2, 'H': 2, 'h': 2, 'm': 2, 's': 2, 'S': 9, 'a': 1, 'E': 5,
	'Z': 5, 'X': 5, 'x': 5,
}

// parseDatePattern is DateTimeFormatterBuilder.appendPattern for the letters Go prints.
func parseDatePattern(p string) ([]dateElem, error) {
	var elems []dateElem
	lit := func(s string) {
		if n := len(elems); n > 0 && elems[n-1].letter == 0 {
			elems[n-1].lit += s
			return
		}
		elems = append(elems, dateElem{lit: s})
	}
	for i := 0; i < len(p); {
		c := p[i]
		switch {
		case c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z':
			e, err := dateLetters(p, i)
			if err != nil {
				return nil, err
			}
			elems = append(elems, e)
			i += e.count
		case c == '\'':
			s, next, err := dateQuoted(p, i)
			if err != nil {
				return nil, err
			}
			lit(s)
			i = next
		case c == '[' || c == ']' || c == '{' || c == '}' || c == '#':
			return nil, fmt.Errorf("%%d pattern %q uses '%c', which Go Reaper does not support", p, c)
		default:
			j := i + 1
			for j < len(p) && p[j] >= 0x80 { // keep a multi-byte rune whole
				j++
			}
			lit(p[i:j])
			i = j
		}
	}
	return elems, nil
}

// dateLetters reads the run of the letter at p[i].
func dateLetters(p string, i int) (dateElem, error) {
	c := p[i]
	j := i
	for j < len(p) && p[j] == c {
		j++
	}
	most, ok := maxLetters[c]
	if !ok {
		return dateElem{}, fmt.Errorf("%%d pattern letter '%c' is not supported by Go Reaper (in %q)", c, p)
	}
	if j-i > most {
		return dateElem{}, fmt.Errorf("%%d pattern %q has too many '%c' letters: Java ignores it and prints ISO8601 dates", p, c)
	}
	return dateElem{letter: c, count: j - i}, nil
}

// dateQuoted reads the quoted literal at p[i] (” inside is a quote; ” alone is a quote too). It
// returns the text and the index after the closing quote.
func dateQuoted(p string, i int) (string, int, error) {
	j := i + 1
	for ; j < len(p); j++ {
		if p[j] != '\'' {
			continue
		}
		if j+1 < len(p) && p[j+1] == '\'' {
			j++
			continue
		}
		break
	}
	if j >= len(p) {
		return "", 0, fmt.Errorf("%%d pattern %q ends inside a quoted literal: Java ignores it and prints ISO8601 dates", p)
	}
	if s := p[i+1 : j]; s != "" {
		return strings.ReplaceAll(s, "''", "'"), j + 1, nil
	}
	return "'", j + 1, nil
}

var (
	monthNames = []string{"January", "February", "March", "April", "May", "June", "July", "August",
		"September", "October", "November", "December"}
	dayNames = []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
)

// format prints t as the pattern does, in milliseconds as logback's events hold time.
func (f *dateFormat) format(b []byte, t time.Time) []byte {
	t = time.UnixMilli(t.UnixMilli()).In(f.loc)
	for _, e := range f.elems {
		switch e.letter {
		case 0:
			b = append(b, e.lit...)
		case 'y', 'u':
			b = appendYear(b, t.Year(), e.count)
		case 'M':
			switch e.count {
			case 1, 2:
				b = appendPadded(b, int(t.Month()), e.count)
			default:
				b = appendText(b, monthNames[t.Month()-1], e.count)
			}
		case 'd':
			b = appendPadded(b, t.Day(), e.count)
		case 'H':
			b = appendPadded(b, t.Hour(), e.count)
		case 'h':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			b = appendPadded(b, h, e.count)
		case 'm':
			b = appendPadded(b, t.Minute(), e.count)
		case 's':
			b = appendPadded(b, t.Second(), e.count)
		case 'S':
			b = append(b, fmt.Sprintf("%09d", t.Nanosecond())[:e.count]...)
		case 'a':
			if t.Hour() < 12 {
				b = append(b, "AM"...)
			} else {
				b = append(b, "PM"...)
			}
		case 'E':
			b = appendText(b, dayNames[t.Weekday()], max(e.count, 3))
		default: // Z, X, x
			_, off := t.Zone()
			b = appendOffset(b, e.letter, e.count, off)
		}
	}
	return b
}

// appendPadded is appendValue(field, count): at least count digits.
func appendPadded(b []byte, v, count int) []byte {
	s := strconv.Itoa(v)
	for i := len(s); i < count; i++ {
		b = append(b, '0')
	}
	return append(b, s...)
}

// appendYear is DateTimeFormatter's y/u: two letters are the last two digits; otherwise at least
// count digits, with a '+' when four or more letters are exceeded (SignStyle.EXCEEDS_PAD).
func appendYear(b []byte, year, count int) []byte {
	if count == 2 {
		return appendPadded(b, (year%100+100)%100, 2)
	}
	if count >= 4 && year > 0 && len(strconv.Itoa(year)) > count {
		b = append(b, '+')
	}
	return appendPadded(b, year, count)
}

// appendText is a month or day name: 3 letters short, 4 full, 5 narrow (TextStyle).
func appendText(b []byte, name string, count int) []byte {
	switch count {
	case 3:
		return append(b, name[:3]...)
	case 4:
		return append(b, name...)
	}
	return append(b, name[0])
}

// offsetStyle is OffsetIdPrinterParser's pattern: minutes printed always or only when not zero,
// seconds never, always or only when not zero, colons, and the text of a zero offset.
type offsetStyle struct {
	minutes, seconds byte // 0 never, 'a' always, 'o' when not zero
	colon            bool
	zero             string
}

var offsetStyles = map[byte][6]offsetStyle{
	'X': {{}, {'o', 0, false, "Z"}, {'a', 0, false, "Z"}, {'a', 0, true, "Z"}, {'a', 'o', false, "Z"}, {'a', 'o', true, "Z"}},
	'x': {{}, {'o', 0, false, "+00"}, {'a', 0, false, "+0000"}, {'a', 0, true, "+00:00"}, {'a', 'o', false, "+0000"}, {'a', 'o', true, "+00:00"}},
	'Z': {{}, {'a', 0, false, "+0000"}, {'a', 0, false, "+0000"}, {'a', 0, false, "+0000"}, {}, {'a', 'o', true, "Z"}},
}

// appendOffset prints a zone offset (seconds east of UTC) for Z, X or x.
func appendOffset(b []byte, letter byte, count, off int) []byte {
	if off == 0 {
		if letter == 'Z' && count == 4 {
			return append(b, "GMT"...)
		}
		return append(b, offsetStyles[letter][count].zero...)
	}
	sign := byte('+')
	if off < 0 {
		sign, off = '-', -off
	}
	h, m, s := off/3600, off/60%60, off%60
	if letter == 'Z' && count == 4 { // localized full: GMT+hh:mm[:ss]
		b = append(append(b, "GMT"...), sign)
		b = appendPadded(b, h, 2)
		b = appendPadded(append(b, ':'), m, 2)
		if s != 0 {
			b = appendPadded(append(b, ':'), s, 2)
		}
		return b
	}
	st := offsetStyles[letter][count]
	start := len(b)
	b = appendPadded(append(b, sign), h, 2)
	printed := h
	if st.minutes == 'a' || m > 0 {
		if st.colon {
			b = append(b, ':')
		}
		b = appendPadded(b, m, 2)
		printed += m
		if st.seconds == 'a' || st.seconds == 'o' && s > 0 {
			if st.colon {
				b = append(b, ':')
			}
			b = appendPadded(b, s, 2)
			printed += s
		}
	}
	if printed == 0 {
		b = append(b[:start], st.zero...)
	}
	return b
}

// javaUnknownRegions are zone IDs in Go's zone data that java.time's tzdb does not hold, so
// ZoneId.of refuses them (Java leaves out the old three-letter zones).
var javaUnknownRegions = map[string]bool{"EST": true, "HST": true, "MST": true, "ROC": true, "Factory": true}

// javaZoneID is java.time.ZoneId.of(id) for the zones Go can hold: an offset (Z, ±h, ±hh,
// ±hh:mm, ±hhmm, ±hh:mm:ss, ±hhmmss), UTC, GMT or UT alone or followed by an offset, or a region
// ID of the zone database. The marker of the system zone resolves to it.
func javaZoneID(id string, sys systemZone) (*time.Location, error) {
	if sys.marker != "" && id == sys.marker {
		return sys.loc, nil
	}
	shown := sys.replace(id)
	bad := func(why string) error {
		return fmt.Errorf("%%d time zone %q %s: Java Reaper fails to start with it", shown, why)
	}
	if utf16Len(id) <= 1 || strings.HasPrefix(id, "+") || strings.HasPrefix(id, "-") {
		off, ok := zoneOffset(id)
		if !ok {
			return nil, bad("is not a valid offset")
		}
		return time.FixedZone(id, off), nil
	}
	for _, prefix := range []string{"UTC", "GMT", "UT"} {
		rest, ok := strings.CutPrefix(id, prefix)
		if !ok {
			continue
		}
		if rest == "" {
			return time.FixedZone(prefix, 0), nil
		}
		if rest[0] == '+' || rest[0] == '-' {
			off, ok := zoneOffset(rest)
			if !ok {
				return nil, bad("is not a valid offset")
			}
			return time.FixedZone(id, off), nil
		}
		break
	}
	if !regionName(id) || javaUnknownRegions[id] || !capitalized(id) || id == "Local" {
		return nil, bad("is not a java.time zone ID")
	}
	loc, err := time.LoadLocation(id)
	if err != nil {
		return nil, fmt.Errorf("%%d time zone %q is not in Go Reaper's zone database", shown)
	}
	return loc, nil
}

// zoneOffset is ZoneOffset.of: Z, or a sign and +h, +hh, +hh:mm, +hhmm, +hh:mm:ss or +hhmmss,
// within ±18:00.
func zoneOffset(id string) (int, bool) {
	if id == "Z" {
		return 0, true
	}
	if len(id) == 2 {
		id = id[:1] + "0" + id[1:]
	}
	num := func(pos int, colon bool) (int, bool) {
		if colon && id[pos-1] != ':' {
			return 0, false
		}
		a, b := id[pos], id[pos+1]
		if a < '0' || a > '9' || b < '0' || b > '9' {
			return 0, false
		}
		return int(a-'0')*10 + int(b-'0'), true
	}
	var h, m, s int
	ok, okm, oks := false, true, true
	switch len(id) {
	case 3:
		h, ok = num(1, false)
	case 5:
		h, ok = num(1, false)
		m, okm = num(3, false)
	case 6:
		h, ok = num(1, false)
		m, okm = num(4, true)
	case 7:
		h, ok = num(1, false)
		m, okm = num(3, false)
		s, oks = num(5, false)
	case 9:
		h, ok = num(1, false)
		m, okm = num(4, true)
		s, oks = num(7, true)
	}
	if !ok || !okm || !oks || id[0] != '+' && id[0] != '-' {
		return 0, false
	}
	if h > 18 || m > 59 || s > 59 || h == 18 && (m > 0 || s > 0) {
		return 0, false
	}
	off := h*3600 + m*60 + s
	if id[0] == '-' {
		off = -off
	}
	return off, true
}

// regionName is ZoneRegion.checkName: [A-Za-z][A-Za-z0-9~/._+-]+.
func regionName(id string) bool {
	if len(id) < 2 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		letter := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
		if i == 0 && !letter || i > 0 && !letter && !(c >= '0' && c <= '9') && !strings.ContainsRune("~/._+-", rune(c)) {
			return false
		}
	}
	return true
}

// capitalized: zone database IDs start each part with a capital letter (Europe/Paris, Etc/UTC);
// checking it keeps a case-insensitive disk from loading europe/paris, which Java does not know.
func capitalized(id string) bool {
	for part := range strings.SplitSeq(id, "/") {
		if part == "" || part[0] < 'A' || part[0] > 'Z' {
			return false
		}
	}
	return true
}

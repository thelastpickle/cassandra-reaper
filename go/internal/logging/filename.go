package logging

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Archive file names: logback-core 1.5.34's FileNamePattern (with DateTokenConverter and
// IntegerTokenConverter) and RollingCalendar, as the rolling policies read
// archivedLogFilenamePattern. Where logback prints a placeholder into the file names (an unknown
// conversion word) or fails when the appender starts, Go refuses the pattern by name.

// partKind is what a part of a file name pattern prints.
type partKind int

const (
	partLiteral partKind = iota
	partDate             // %d{pattern, zone, aux}
	partIndex            // %i
)

// namePart is a literal, a %d or a %i.
type namePart struct {
	kind        partKind
	lit         string
	date        *dateFormat
	datePattern string // the %d's DateTimeFormatter pattern, for the regex of archive names
	aux         bool   // the %d only names; the primary %d (the first one without aux) rolls
	width       int    // the %i's minimum width, zero-padded
}

// periodicity is RollingCalendar's PeriodicityType: how often a date pattern's text changes.
type periodicity int

const (
	periodErroneous periodicity = iota
	periodMillisecond
	periodSecond
	periodMinute
	periodHour
	periodDay
	periodMonth
)

// fileNamePattern is a parsed archivedLogFilenamePattern.
type fileNamePattern struct {
	pattern string // as logback holds it: backslashes as slashes, trimmed
	parts   []namePart
	primary int            // the index of the primary %d in parts, -1 for none
	period  periodicity    // of the primary %d
	loc     *time.Location // the primary %d's zone, the rolling calendar's
	local   *time.Location // the system zone
}

// Compression suffixes (CompressionMode).
const (
	suffixGZ  = ".gz"
	suffixZIP = ".zip"
	suffixXZ  = ".xz"
)

// parseFileNamePattern reads p as logback's FileNamePattern does, in the system zone local.
func parseFileNamePattern(p string, local *time.Location) (*fileNamePattern, error) {
	f := &fileNamePattern{pattern: javaTrim(strings.ReplaceAll(p, `\`, "/")), primary: -1, loc: local, local: local}
	if strings.Contains(f.pattern, localZoneMarker) {
		return nil, errors.New("the character U+E000 is not supported by Go Reaper")
	}
	// FileNamePattern.escapeRightParantesis: a ')' is a literal.
	tokens, err := tokenize(strings.ReplaceAll(f.pattern, ")", `\)`))
	if err != nil {
		return nil, err
	}
	var modifier string
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		switch t.kind {
		case tokLiteral:
			f.parts = append(f.parts, namePart{lit: t.value})
			continue
		case tokPercent:
			modifier = ""
			continue
		case tokModifier:
			modifier = t.value
			continue
		case tokComposite:
			return nil, fmt.Errorf("the composite %%%s( is not a file name conversion: logback writes %%PARSER_ERROR into the names", t.value)
		case tokKeyword:
		default: // tokOption, tokRightParen: never after the escapes above
			return nil, errors.New("the pattern is not a logback file name pattern")
		}
		var opts []string
		if i+1 < len(tokens) && tokens[i+1].kind == tokOption {
			i++
			opts = tokens[i].options
		}
		part, err := f.conversion(t.value, modifier, opts)
		if err != nil {
			return nil, err
		}
		if part.kind == partDate && !part.aux && f.primary < 0 {
			f.primary = len(f.parts)
			f.loc = part.date.loc
		}
		f.parts = append(f.parts, part)
	}
	if f.primary >= 0 {
		f.period = periodOf(f.parts[f.primary].date)
	}
	return f, nil
}

// conversion is the part of the conversion word w, its format modifier and options.
func (f *fileNamePattern) conversion(w, modifier string, opts []string) (namePart, error) {
	var fi *formatInfo
	if modifier != "" {
		var err error
		if fi, err = parseFormatInfo(modifier); err != nil {
			return namePart{}, err
		}
	}
	switch w {
	case "i":
		part := namePart{kind: partIndex}
		if fi != nil && fi.min > 0 {
			part.width = fi.min
		}
		return part, nil
	case "d": // DateTokenConverter: a format modifier changes nothing
		part := namePart{kind: partDate, datePattern: "yyyy-MM-dd"}
		if len(opts) > 0 {
			part.datePattern = opts[0]
		}
		date := &dateFormat{loc: f.local}
		for _, o := range opts[min(1, len(opts)):] {
			if strings.EqualFold(o, "aux") {
				part.aux = true
				continue
			}
			loc, err := javaZoneID(o, systemZone{loc: f.local})
			if err != nil {
				return namePart{}, err
			}
			date.loc = loc
		}
		elems, err := parseDatePattern(part.datePattern)
		if err != nil {
			return namePart{}, err
		}
		if err := calendarLetters(part.datePattern, elems); err != nil {
			return namePart{}, err
		}
		date.elems = elems
		part.date = date
		return part, nil
	}
	return namePart{}, fmt.Errorf("%%%s is not a file name conversion (%%d or %%i): logback writes %%PARSER_ERROR[%s] into the names", w, w)
}

// calendarLetters refuses the letters RollingCalendar's SimpleDateFormat reads otherwise than
// DateTimeFormatter does, where Java's periodicity would not be the one Go computes, or where it
// fails to start.
func calendarLetters(pattern string, elems []dateElem) error {
	for _, e := range elems {
		switch {
		case e.letter == 'u', e.letter == 'x', e.letter == 'X' && e.count > 3:
			return fmt.Errorf("%%d pattern %q: logback's rolling calendar reads '%c' otherwise, which Go Reaper does not support in file names", pattern, e.letter)
		}
	}
	return nil
}

// periodOf is RollingCalendar.computePeriodicityType: the shortest period at whose end, from
// the epoch, the date's text in GMT changes.
func periodOf(d *dateFormat) periodicity {
	gmt := &dateFormat{elems: d.elems, loc: time.UTC}
	epoch := time.UnixMilli(0).UTC()
	r0 := string(gmt.format(nil, epoch))
	for p := periodMillisecond; p <= periodMonth; p++ {
		if string(gmt.format(nil, endOfNthPeriod(p, epoch, 1, time.UTC))) != r0 {
			return p
		}
	}
	// TOP_OF_WEEK sits between day and month in logback's list: no date letter Go prints changes
	// weekly without changing daily.
	return periodErroneous
}

// checkTimeBased refuses what logback's time-based policies fail to start with: no primary %d
// (TimeBasedFileNamingAndTriggeringPolicyBase.start), a period logback does not know
// (RollingCalendar), and names that repeat (RollingCalendar.isCollisionFree).
func (f *fileNamePattern) checkTimeBased() error {
	if f.primary < 0 {
		return fmt.Errorf("archivedLogFilenamePattern %q has no %%d (without aux): Java Reaper fails to start with it", f.pattern)
	}
	d := f.parts[f.primary]
	if f.period == periodErroneous {
		return fmt.Errorf("the date pattern %q of archivedLogFilenamePattern changes less often than monthly: Java Reaper fails to start with it (Unknown periodicity type)", d.datePattern)
	}
	gmt := &dateFormat{elems: d.date.elems, loc: time.UTC}
	same := func(delta time.Duration) bool {
		return string(gmt.format(nil, time.UnixMilli(0))) == string(gmt.format(nil, time.UnixMilli(0).Add(delta)))
	}
	const day = 24 * time.Hour
	var deltas []time.Duration
	switch f.period {
	case periodHour:
		deltas = []time.Duration{12 * time.Hour}
	case periodDay:
		deltas = []time.Duration{7 * day, 31 * day, 365 * day}
	}
	for _, delta := range deltas {
		if same(delta) {
			return fmt.Errorf("the date pattern %q of archivedLogFilenamePattern repeats its names: logback refuses it and the appender never writes", d.datePattern)
		}
	}
	return nil
}

// hasDate and hasIndex report whether the pattern has a %d (aux or not) and a %i.
func (f *fileNamePattern) hasDate() bool { return f.has(partDate) }

func (f *fileNamePattern) hasIndex() bool { return f.has(partIndex) }

func (f *fileNamePattern) has(k partKind) bool {
	for _, p := range f.parts {
		if p.kind == k {
			return true
		}
	}
	return false
}

// name is FileNamePattern.convertMultipleArguments(t, i): each %d prints t, each %i prints i.
func (f *fileNamePattern) name(t time.Time, i int) string {
	var b []byte
	for _, p := range f.parts {
		switch p.kind {
		case partLiteral:
			b = append(b, p.lit...)
		case partDate:
			b = p.date.format(b, t)
		case partIndex:
			b = appendPadded(b, i, p.width)
		}
	}
	return string(b)
}

// compression is the archives' compression by suffix: "gz", "zip" or "" (CompressionMode). An
// .xz pattern is .gz in Reaper's jar, which has no XZ library (see withXZAsGZ).
func (f *fileNamePattern) compression() string {
	switch {
	case strings.HasSuffix(f.pattern, suffixGZ):
		return "gz"
	case strings.HasSuffix(f.pattern, suffixZIP):
		return "zip"
	}
	return ""
}

// withXZAsGZ is RollingPolicyBase.adjustCompressionModeAndFileNamePatternStrIfNecessary without
// the XZ library: the .xz suffix becomes .gz. ok reports whether it was .xz.
func withXZAsGZ(p string) (string, bool) {
	if strings.HasSuffix(p, suffixXZ) {
		return strings.TrimSuffix(p, suffixXZ) + suffixGZ, true
	}
	return p, false
}

// withoutCompression is the pattern without its compression suffix
// (Compressor.computeFileNameStrWithoutCompSuffix): the names of files not yet compressed.
func (f *fileNamePattern) withoutCompression() *fileNamePattern {
	n := len(f.parts) - 1
	suffix := map[string]string{"gz": suffixGZ, "zip": suffixZIP}[f.compression()]
	if suffix == "" || n < 0 || f.parts[n].kind != partLiteral {
		return f
	}
	g := *f
	g.pattern = strings.TrimSuffix(f.pattern, suffix)
	g.parts = append([]namePart(nil), f.parts...)
	g.parts[n].lit = strings.TrimSuffix(g.parts[n].lit, suffix)
	if g.parts[n].lit == "" {
		g.parts = g.parts[:n]
	}
	return &g
}

// stemRegex is FileFilterUtil.afterLastSlash(FileNamePattern.toRegexForFixedDate(t)): the names
// of t's period's archives in their directory, %i as a group. Literals are not quoted, as in
// logback.
func (f *fileNamePattern) stemRegex(t time.Time) (*regexp.Regexp, error) {
	var b strings.Builder
	for _, p := range f.parts {
		switch p.kind {
		case partLiteral:
			b.WriteString(p.lit)
		case partDate:
			b.Write(p.date.format(nil, t))
		case partIndex:
			b.WriteString(`(\d+)`)
		}
	}
	s := b.String()
	s = s[strings.LastIndexByte(s, '/')+1:]
	re, err := regexp.Compile("^(?:" + s + ")$")
	if err != nil {
		return nil, fmt.Errorf("archivedLogFilenamePattern %q is not a valid regular expression once its date is filled in, as logback reads it: %w", f.pattern, err)
	}
	return re, nil
}

// matches is RollingFileAppender.checkForFileAndPatternCollisions: whether name matches
// FileNamePattern.toRegex(), in which case logback refuses the appender.
func (f *fileNamePattern) matches(name string) (bool, error) {
	var b strings.Builder
	for _, p := range f.parts {
		switch p.kind {
		case partLiteral:
			b.WriteString(p.lit)
		case partDate:
			b.WriteString(datePatternRegex(p.datePattern))
		case partIndex:
			b.WriteString(`\d+`)
		}
	}
	re, err := regexp.Compile("^(?:" + b.String() + ")$")
	if err != nil {
		return false, fmt.Errorf("archivedLogFilenamePattern %q is not a valid regular expression, as logback reads it: %w", f.pattern, err)
	}
	return re.MatchString(name), nil
}

// datePatternRegex is DatePatternToRegexUtil.toRegex with English date symbols: runs of one
// character, each mapped by CharSequenceToRegexMapper (for the letters parseDatePattern takes).
func datePatternRegex(p string) string {
	var b strings.Builder
	for i := 0; i < len(p); {
		c := p[i]
		j := i
		for j < len(p) && p[j] == c {
			j++
		}
		n := j - i
		i = j
		num := `\d{` + strconv.Itoa(n) + `}`
		switch c {
		case 'M':
			switch {
			case n <= 2:
				b.WriteString(num)
			case n == 3:
				b.WriteString(".{3,3}")
			default:
				b.WriteString(".{3,9}")
			}
		case 'y', 'd', 'H', 'h', 'm', 's', 'S':
			b.WriteString(num)
		case 'E':
			if n >= 4 {
				b.WriteString(".{6,9}")
			} else {
				b.WriteString(".{3,3}")
			}
		case 'a':
			b.WriteString(".{2,2}")
		case 'Z':
			b.WriteString(`(\+|-)\d{4}`)
		case '.':
			b.WriteString(`\.`)
		case '\'':
			// one quote maps to nothing; logback throws on more, which parseDatePattern reads
			// as a quoted quote: the regex is only for the collision check.
		default:
			b.WriteByte(c)
			if n > 1 {
				b.WriteString("{" + strconv.Itoa(n) + "}")
			}
		}
	}
	return b.String()
}

// The rolling calendar, in the zone of the primary %d (RollingCalendar). Wall-clock times that
// a DST change skips or repeats resolve as GregorianCalendar resolves them, which time.Date
// does too: a skipped time with the offset before the change, a repeated one with the offset
// after it.

// endOfNextNthPeriod is RollingCalendar.getEndOfNextNthPeriod: the start of t's period, moved by
// n periods (n may be negative or 0).
func (f *fileNamePattern) endOfNextNthPeriod(t time.Time, n int) time.Time {
	return endOfNthPeriod(f.period, t, n, f.loc)
}

// periodStart and nextPeriod are the start of t's period and of the next one.
func (f *fileNamePattern) periodStart(t time.Time) time.Time { return f.endOfNextNthPeriod(t, 0) }

func (f *fileNamePattern) nextPeriod(t time.Time) time.Time { return f.endOfNextNthPeriod(t, 1) }

func endOfNthPeriod(p periodicity, t time.Time, n int, loc *time.Location) time.Time {
	t = time.UnixMilli(t.UnixMilli()).In(loc)
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	// Calendar.add of a time field adds milliseconds; of a date field, wall-clock days or months.
	switch p {
	case periodMillisecond:
		return t.Add(time.Duration(n) * time.Millisecond)
	case periodSecond:
		return time.Date(y, mo, d, h, mi, s, 0, loc).Add(time.Duration(n) * time.Second)
	case periodMinute:
		return time.Date(y, mo, d, h, mi, 0, 0, loc).Add(time.Duration(n) * time.Minute)
	case periodHour:
		return time.Date(y, mo, d, h, 0, 0, 0, loc).Add(time.Duration(n) * time.Hour)
	case periodDay:
		return time.Date(y, mo, d+n, 0, 0, 0, 0, loc)
	case periodMonth:
		return time.Date(y, mo+time.Month(n), 1, 0, 0, 0, 0, loc)
	}
	panic("logging: unknown periodicity") // checkTimeBased refuses the patterns without one
}

// periodBarriersCrossed is RollingCalendar.periodBarriersCrossed: how many period starts lie
// between start and end (end not before start).
func (f *fileNamePattern) periodBarriersCrossed(start, end time.Time) int64 {
	if f.period == periodMonth {
		// diffInMonths reads both times in the JVM's default zone.
		s, e := start.In(f.local), end.In(f.local)
		return int64(e.Year()-s.Year())*12 + int64(e.Month()-s.Month())
	}
	diff := f.startWithOffset(end) - f.startWithOffset(start)
	unit := map[periodicity]int64{periodMillisecond: 1, periodSecond: 1000, periodMinute: 60_000,
		periodHour: 3_600_000, periodDay: 86_400_000}[f.period]
	return diff / unit
}

// startWithOffset is getStartOfCurrentPeriodWithGMTOffsetCorrection: the start of t's period in
// milliseconds, plus the zone's offset then.
func (f *fileNamePattern) startWithOffset(t time.Time) int64 {
	s := f.periodStart(t)
	_, off := s.Zone()
	return s.UnixMilli() + int64(off)*1000
}

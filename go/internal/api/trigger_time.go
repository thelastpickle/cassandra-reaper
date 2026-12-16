package api

// POST /repair_schedule's scheduleTriggerTime: Joda's DateTime.parse
// (ISODateTimeFormat.dateTimeParser().withOffsetParsed()) and RepairRunStatus.dateTimeToIso8601,
// checked form by form against the live Java (RGO-40).

import (
	"errors"
	"fmt"
	"time"
)

var errTriggerTime = errors.New("invalid schedule_trigger_time")

// getNextActivationTime is the first activation of a new schedule: the parsed trigger time, or
// tomorrow at 00:00 in loc (Java: the JVM's default zone) when none is given.
//
// Java: RepairScheduleResource.getNextActivationTime
func getNextActivationTime(scheduleTriggerTime string, present bool, now time.Time, loc *time.Location) (time.Time, error) {
	if present {
		return parseScheduleTriggerTime(scheduleTriggerTime, loc)
	}
	n := now.In(loc)
	return time.Date(n.Year(), n.Month(), n.Day()+1, 0, 0, 0, 0, loc), nil
}

// parseScheduleTriggerTime parses s as Joda's ISODateTimeFormat.dateTimeParser() does:
//
//	[+-]Y[YYYYYYYY][-M[M][-D[D]]] [('T'|'t') [time] [offset]]   or   ('T'|'t') time [offset]
//	time   = H[H] ( fraction | ':' m[m] ( fraction | ':' s[s] [fraction] )? )?
//	offset = 'Z' | 'z' | ('+'|'-') HH [ [':'] mm [':' ss] ]
//
// where a fraction is '.' or ',' and digits, of the hour, minute or second it follows (kept to
// the millisecond). Without a date, the date is 1970-01-01. Without an offset the time is in loc;
// with one, the result carries that offset (Joda's withOffsetParsed).
//
// Deviation: Joda also accepts ISO week dates (2030-W01-1) and ordinal dates (2030-001); Go
// refuses them with Java's 400 "invalid schedule_trigger_time".
func parseScheduleTriggerTime(s string, loc *time.Location) (time.Time, error) {
	p := &isoScanner{s: s}
	year, month, day := 1970, 1, 1
	hasDate := !p.peekIn("Tt")
	if hasDate {
		var ok bool
		if year, ok = p.signedInt(1, 9); !ok {
			return time.Time{}, errTriggerTime
		}
		if p.accept('-') {
			if month, ok = p.digits(1, 2); !ok || month < 1 || month > 12 {
				return time.Time{}, errTriggerTime
			}
			if p.accept('-') {
				if day, ok = p.digits(1, 2); !ok || day < 1 || day > daysIn(year, month) {
					return time.Time{}, errTriggerTime
				}
			}
		}
		if p.done() {
			return time.Date(year, time.Month(month), day, 0, 0, 0, 0, loc), nil
		}
	}
	if !p.acceptIn("Tt") {
		return time.Time{}, errTriggerTime
	}
	var elapsed time.Duration
	if p.peekDigit() {
		var ok bool
		if elapsed, ok = p.timeOfDay(); !ok {
			return time.Time{}, errTriggerTime
		}
	} else if !hasDate {
		return time.Time{}, errTriggerTime // Joda's time-only form needs the time
	}
	zone := loc
	if !p.done() {
		var ok bool
		if zone, ok = p.offset(); !ok || !p.done() {
			return time.Time{}, errTriggerTime
		}
	}
	return time.Date(year, time.Month(month), day, 0, 0, 0, 0, zone).Add(elapsed), nil
}

// jodaDateTimeNoMillis is Java's RepairRunStatus.dateTimeToIso8601 of a DateTime that keeps its
// own offset: ISODateTimeFormat.dateTimeNoMillis() prints "Z" for UTC, else ±HH:mm (and :ss when
// the offset has seconds). The view's dateTimeToIso8601 always prints UTC, as Java does for
// stored times, which the JVM zone (UTC) reads back.
func jodaDateTimeNoMillis(t time.Time) string {
	_, off := t.Zone()
	zone := "Z"
	if off != 0 {
		sign := '+'
		if off < 0 {
			sign, off = '-', -off
		}
		zone = fmt.Sprintf("%c%02d:%02d", sign, off/3600, off/60%60)
		if off%60 != 0 {
			zone += fmt.Sprintf(":%02d", off%60)
		}
	}
	return fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d%s", t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), zone)
}

func daysIn(year, month int) int {
	return time.Date(year, time.Month(month)+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

// isoScanner reads an ISO 8601 string left to right.
type isoScanner struct {
	s string
	i int
}

func (p *isoScanner) done() bool { return p.i == len(p.s) }

func (p *isoScanner) peekIn(set string) bool {
	if p.done() {
		return false
	}
	for j := 0; j < len(set); j++ {
		if p.s[p.i] == set[j] {
			return true
		}
	}
	return false
}

func (p *isoScanner) acceptIn(set string) bool {
	if p.peekIn(set) {
		p.i++
		return true
	}
	return false
}

func (p *isoScanner) accept(c byte) bool { return p.acceptIn(string(c)) }

func (p *isoScanner) peekDigit() bool { return p.peekIn("0123456789") }

// digits reads between minN and maxN ASCII digits.
func (p *isoScanner) digits(minN, maxN int) (int, bool) {
	n, start := 0, p.i
	for p.i-start < maxN && p.peekDigit() {
		n = n*10 + int(p.s[p.i]-'0')
		p.i++
	}
	return n, p.i-start >= minN
}

func (p *isoScanner) signedInt(minN, maxN int) (int, bool) {
	neg := p.accept('-')
	if !neg {
		p.accept('+')
	}
	n, ok := p.digits(minN, maxN)
	if neg {
		n = -n
	}
	return n, ok && !p.peekDigit()
}

// fraction reads an optional '.' or ',' and digits, and returns that fraction of unit,
// truncated to the millisecond. ok is false for a separator without digits.
func (p *isoScanner) fraction(unit time.Duration) (time.Duration, bool) {
	if !p.acceptIn(".,") {
		return 0, true
	}
	num, den, start := int64(0), int64(1), p.i
	for p.peekDigit() {
		if p.i-start < 12 {
			num, den = num*10+int64(p.s[p.i]-'0'), den*10
		}
		p.i++
	}
	if p.i == start {
		return 0, false
	}
	return time.Duration(num*unit.Milliseconds()/den) * time.Millisecond, true
}

// timeOfDay reads H[H] with an optional fraction, minutes, seconds.
func (p *isoScanner) timeOfDay() (time.Duration, bool) {
	h, ok := p.digits(1, 2)
	if !ok || h > 23 {
		return 0, false
	}
	d := time.Duration(h) * time.Hour
	if !p.accept(':') {
		f, ok := p.fraction(time.Hour)
		return d + f, ok
	}
	m, ok := p.digits(1, 2)
	if !ok || m > 59 {
		return 0, false
	}
	d += time.Duration(m) * time.Minute
	if !p.accept(':') {
		f, ok := p.fraction(time.Minute)
		return d + f, ok
	}
	sec, ok := p.digits(1, 2)
	if !ok || sec > 59 {
		return 0, false
	}
	f, ok := p.fraction(time.Second)
	return d + time.Duration(sec)*time.Second + f, ok
}

// offset reads Z or ±HH[[:]mm[:ss]].
func (p *isoScanner) offset() (*time.Location, bool) {
	if p.acceptIn("Zz") {
		return time.UTC, true
	}
	sign := 1
	switch {
	case p.accept('-'):
		sign = -1
	case p.accept('+'):
	default:
		return nil, false
	}
	h, ok := p.digits(2, 2)
	if !ok || h > 23 {
		return nil, false
	}
	secs := h * 3600
	colon := p.accept(':')
	if colon || p.peekDigit() {
		m, ok := p.digits(2, 2)
		if !ok || m > 59 {
			return nil, false
		}
		secs += m * 60
		if colon && p.accept(':') {
			sec, ok := p.digits(2, 2)
			if !ok || sec > 59 {
				return nil, false
			}
			secs += sec
		}
	}
	if secs == 0 {
		return time.UTC, true
	}
	return time.FixedZone("", sign*secs), true
}

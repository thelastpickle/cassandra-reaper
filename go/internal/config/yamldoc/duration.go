package yamldoc

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// isoDurationRE is java.time.Duration's PATTERN.
var isoDurationRE = regexp.MustCompile(`(?i)^([-+]?)P(?:([-+]?[0-9]+)D)?(T(?:([-+]?[0-9]+)H)?(?:([-+]?[0-9]+)M)?(?:([-+]?[0-9]+)(?:[.,]([0-9]{0,9}))?S)?)?$`)

// ParseISODuration parses an ISO-8601 duration the way java.time.Duration.parse does:
// optional sign, P, optional days, optional T with hours, minutes and fractional seconds.
// Each number may carry its own sign. Weeks, months and years are refused. A value outside
// time.Duration's range is an error.
func ParseISODuration(s string) (time.Duration, error) {
	total, err := isoNanos(s)
	if err != nil {
		return 0, err
	}
	if !total.IsInt64() {
		return 0, fmt.Errorf("ISO-8601 duration %q: %w", s, errDurationRange)
	}
	return time.Duration(total.Int64()), nil
}

var errDurationRange = errors.New("out of range")

var (
	nanosPerSecond = big.NewInt(int64(time.Second))
	maxNanos       = big.NewInt(math.MaxInt64)
	minNanos       = big.NewInt(math.MinInt64)
)

// isoNanos parses an ISO-8601 duration to nanoseconds; a duration java.time.Duration cannot
// hold (its seconds outside a long) is an error.
func isoNanos(s string) (*big.Int, error) {
	m := isoDurationRE.FindStringSubmatch(s)
	if m == nil || (m[2] == "" && m[3] == "") || strings.EqualFold(m[3], "T") {
		return nil, fmt.Errorf("invalid ISO-8601 duration %q", s)
	}
	total := new(big.Int)
	add := func(num string, unit time.Duration) {
		if num == "" {
			return
		}
		n, _ := new(big.Int).SetString(strings.TrimPrefix(num, "+"), 10)
		total.Add(total, n.Mul(n, big.NewInt(int64(unit))))
	}
	add(m[2], 24*time.Hour)
	add(m[4], time.Hour)
	add(m[5], time.Minute)
	add(m[6], time.Second)
	if frac := m[7]; frac != "" {
		// Java: the fraction takes the sign of the seconds text.
		n, _ := new(big.Int).SetString((frac + "000000000")[:9], 10)
		if strings.HasPrefix(m[6], "-") {
			n.Neg(n)
		}
		total.Add(total, n)
	}
	if m[1] == "-" {
		total.Neg(total)
	}
	if !new(big.Int).Div(total, nanosPerSecond).IsInt64() {
		return nil, fmt.Errorf("ISO-8601 duration %q: %w", s, errDurationRange)
	}
	return total, nil
}

// saturate clamps nanoseconds to time.Duration's range: Java's durations reach further, and a
// longer one means "forever" to Reaper just as well.
func saturate(ns *big.Int) time.Duration {
	switch {
	case ns.Cmp(maxNanos) > 0:
		return math.MaxInt64
	case ns.Cmp(minNanos) < 0:
		return math.MinInt64
	}
	return time.Duration(ns.Int64())
}

// ISODuration reads a java.time.Duration as Jackson's JavaTimeModule does: ISO-8601 text
// (trimmed; empty is null), an integer of seconds, or a number of seconds with a fraction.
// Values past time.Duration's range (about 292 years) saturate.
func (n *Node) ISODuration() (time.Duration, bool, error) {
	s, ok, err := n.scalarValue("a duration")
	if !ok {
		return 0, false, err
	}
	switch s.tok {
	case tokInt:
		if !s.i.IsInt64() {
			return 0, false, n.errorf("integer %s out of range of long", s.i)
		}
		return saturate(new(big.Int).Mul(s.i, nanosPerSecond)), true, nil
	case tokFloat:
		return n.secondsFloat(s.f)
	case tokString:
		t := javaTrim(s.text)
		if t == "" {
			return 0, false, nil
		}
		ns, err := isoNanos(t)
		if err != nil {
			return 0, false, &PathError{Path: n.Path, Err: err}
		}
		return saturate(ns), true, nil
	}
	return 0, false, n.errorf("expected a duration, not a %s", s.describe())
}

// secondsFloat is DecimalUtils.extractSecondsAndNanos on BigDecimal.valueOf(f): the decimal
// Java prints, truncated to nanoseconds. A decimal whose scale is below -63 (1.0E65 and up) is
// zero there.
func (n *Node) secondsFloat(f float64) (time.Duration, bool, error) {
	text := javaDoubleString(f)
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return 0, false, n.errorf("invalid duration %s", text)
	}
	if mant, exp, sci := strings.Cut(text, "E"); sci {
		_, frac, _ := strings.Cut(mant, ".")
		e, _ := strconv.Atoi(exp)
		if len(frac)-e < -63 {
			return 0, true, nil
		}
	}
	r.Mul(r, new(big.Rat).SetInt(nanosPerSecond))
	return saturate(new(big.Int).Quo(r.Num(), r.Denom())), true, nil
}

// Java's \s and \S, which Dropwizard's patterns use.
const javaSpace = ` \t\n\x0B\f\r`

// dwDurationRE is io.dropwizard.util.Duration's DURATION_PATTERN, (\d+)\s*(\S+), matched whole.
var dwDurationRE = regexp.MustCompile(`^([0-9]+)[` + javaSpace + `]*([^` + javaSpace + `]+)$`)

// dwDurationUnits is Duration's SUFFIXES table (Dropwizard 5.0.2): case-sensitive.
var dwDurationUnits = map[string]time.Duration{
	"ns": time.Nanosecond, "nanosecond": time.Nanosecond, "nanoseconds": time.Nanosecond,
	"us": time.Microsecond, "microsecond": time.Microsecond, "microseconds": time.Microsecond,
	"ms": time.Millisecond, "millisecond": time.Millisecond, "milliseconds": time.Millisecond,
	"s": time.Second, "second": time.Second, "seconds": time.Second,
	"m": time.Minute, "min": time.Minute, "mins": time.Minute, "minute": time.Minute, "minutes": time.Minute,
	"h": time.Hour, "hour": time.Hour, "hours": time.Hour,
	"d": 24 * time.Hour, "day": 24 * time.Hour, "days": 24 * time.Hour,
}

// ParseDWDuration parses a Dropwizard duration ("30s", "1 minute") as
// io.dropwizard.util.Duration.parse does. The result saturates at the maximum, as
// Duration.toNanoseconds does.
func ParseDWDuration(s string) (time.Duration, error) {
	m := dwDurationRE.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	count, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q: count out of range", s)
	}
	unit, ok := dwDurationUnits[m[2]]
	if !ok {
		return 0, fmt.Errorf("invalid duration %q: wrong time unit", s)
	}
	if count > math.MaxInt64/int64(unit) {
		return math.MaxInt64, nil
	}
	return time.Duration(count) * unit, nil
}

// dataSizeRE is io.dropwizard.util.DataSize's SIZE_PATTERN, (\d+)\s*(\S*), matched whole.
var dataSizeRE = regexp.MustCompile(`^([0-9]+)[` + javaSpace + `]*([^` + javaSpace + `]*)$`)

// dataSizeBits is DataSize's SUFFIXES table with DataSizeUnit's sizes in bits (Dropwizard
// 5.0.2). Units are case-insensitive.
var dataSizeBits = map[string]int64{
	"b": 8, "byte": 8, "bytes": 8,
	"k": 8e3, "kb": 8e3, "kilobyte": 8e3, "kilobytes": 8e3,
	"kib": 8 << 10, "kibibyte": 8 << 10, "kibibytes": 8 << 10,
	"m": 8e6, "mb": 8e6, "megabyte": 8e6, "megabytes": 8e6,
	"mib": 8 << 20, "mebibyte": 8 << 20, "mebibytes": 8 << 20,
	"g": 8e9, "gb": 8e9, "gigabyte": 8e9, "gigabytes": 8e9,
	"gib": 8 << 30, "gibibyte": 8 << 30, "gibibytes": 8 << 30,
	"t": 8e12, "tb": 8e12, "terabyte": 8e12, "terabytes": 8e12,
	"tib": 8 << 40, "tebibyte": 8 << 40, "tebibytes": 8 << 40,
	"p": 8e15, "pb": 8e15, "petabyte": 8e15, "petabytes": 8e15,
	"pib": 8 << 50, "pebibyte": 8 << 50, "pebibytes": 8 << 50,
}

// ParseDataSize parses a Dropwizard data size ("10MB", "100 KiB", "10") as
// io.dropwizard.util.DataSize.parse does, in bytes. No unit means bytes. The bytes are
// DataSize.toBytes, which overflows as Java's long arithmetic does.
func ParseDataSize(s string) (int64, error) {
	m := dataSizeRE.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	count, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q: count out of range", s)
	}
	bits := int64(8)
	if m[2] != "" {
		var ok bool
		if bits, ok = dataSizeBits[strings.ToLower(m[2])]; !ok {
			return 0, fmt.Errorf("invalid size %q: wrong size unit", s)
		}
	}
	return count * bits / 8, nil
}

// DWDuration reads an io.dropwizard.util.Duration: only text is accepted ("30s"; a bare 30 is
// refused, as in Java).
func (n *Node) DWDuration() (time.Duration, bool, error) {
	text, ok, err := n.dropwizardText("a duration such as 30s")
	if !ok {
		return 0, false, err
	}
	d, err := ParseDWDuration(text)
	if err != nil {
		return 0, false, &PathError{Path: n.Path, Err: err}
	}
	return d, true, nil
}

// DataSize reads an io.dropwizard.util.DataSize in bytes: only text is accepted ("10MB", or
// "10" quoted; a bare 10 is refused, as in Java).
func (n *Node) DataSize() (int64, bool, error) {
	text, ok, err := n.dropwizardText("a size such as 10MB")
	if !ok {
		return 0, false, err
	}
	b, err := ParseDataSize(text)
	if err != nil {
		return 0, false, &PathError{Path: n.Path, Err: err}
	}
	return b, true, nil
}

// dropwizardText returns the text of a string scalar: Dropwizard's Duration and DataSize
// have only a String creator.
func (n *Node) dropwizardText(want string) (string, bool, error) {
	s, ok, err := n.scalarValue(want)
	if !ok {
		return "", false, err
	}
	if s.tok != tokString {
		return "", false, n.errorf("expected %s, not a %s", want, s.describe())
	}
	return s.text, true, nil
}

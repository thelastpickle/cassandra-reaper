package view

// Java member                                        | Go member              | Notes
// RepairRunStatus.roundDoubleNicely                  | roundDoubleNicely      | Same arithmetic: double multiply, Math.round to long (half up, saturating, NaN -> 0), long to float, float divide, widen.
// RepairRunStatus.dateTimeToIso8601                  | dateTimeToIso8601      | ISODateTimeFormat.dateTimeNoMillis() in UTC ("2015-02-20T15:24:45Z"); a zero time stands for null.
// ISODateTimeFormat.dateTimeNoMillis().parseDateTime | isoTime.UnmarshalJSON  | Go's parser also accepts fractional seconds, which Joda rejects.
// Jackson double (Double.toString)                   | appendDouble           | Shortest digits in Java's layout. Java 17 is not always shortest (Java writes Double.MIN_VALUE as 4.9E-324, Go as 5.0E-324); it is for every intensity the API produces. NaN and infinities are JSON strings, as Jackson writes them.
// Jackson string (WriterBasedJsonGenerator)          | appendJacksonString    | Copy of storage.writeJacksonString: no HTML escaping, raw U+2028/U+2029, \u00XX upper-case hex.
// DurationFormatUtils.formatDurationWords(ms, true, false) | formatDurationWords | commons-lang3 3.18.0 (the version in the shaded jar). Negative input throws in Java (a 500); Go clamps it to 0.
// Jackson date in RepairSegment (JodaModule)         | appendEpochMillis      | Dropwizard keeps WRITE_DATES_AS_TIMESTAMPS: epoch milliseconds, null when unset.
// HashSet / HashMap / ConcurrentHashMap iteration    | sorted                 | Deviation: Java writes hash order, Go writes sets as sorted arrays and map keys sorted (see testdata/javaviews/README.md).

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

const isoLayout = "2006-01-02T15:04:05Z07:00"

// roundDoubleNicely is Java's Math.round(x * 10000f) / 10000f: the product is a double, the
// rounded long is converted to float and divided in float, and the float is widened to double.
//
// Java: RepairRunStatus.roundDoubleNicely
func roundDoubleNicely(x float64) float64 {
	return float64(float32(javaMathRound(x*10000)) / float32(10000))
}

// javaMathRound is Math.round(double): nearest long, ties up, NaN to 0, saturating.
func javaMathRound(v float64) int64 {
	switch {
	case math.IsNaN(v):
		return 0
	case v >= math.MaxInt64:
		return math.MaxInt64
	case v <= math.MinInt64:
		return math.MinInt64
	}
	f := math.Floor(v)
	if v-f >= 0.5 {
		f++
	}
	return int64(f)
}

// dateTimeToIso8601 formats t in UTC without milliseconds. A zero t is Java's null and gives "".
//
// Java: RepairRunStatus.dateTimeToIso8601
func dateTimeToIso8601(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(isoLayout)
}

// isoTime is a Joda DateTime written with dateTimeToIso8601, or JSON null when unset.
type isoTime struct {
	t   time.Time
	set bool
}

// newIsoTime returns an isoTime that is unset when t is zero.
func newIsoTime(t time.Time) isoTime {
	return isoTime{t: t, set: !t.IsZero()}
}

func (i isoTime) appendJSON(b []byte) []byte {
	if !i.set {
		return append(b, "null"...)
	}
	return appendJacksonString(b, i.t.UTC().Format(isoLayout))
}

// MarshalJSON writes the ISO string or null.
func (i isoTime) MarshalJSON() ([]byte, error) {
	return i.appendJSON(nil), nil
}

// UnmarshalJSON reads the ISO string or null (Java's setters ignore null).
func (i *isoTime) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*i = isoTime{}
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	t, err := time.Parse(isoLayout, s)
	if err != nil {
		return fmt.Errorf("invalid date %q: %w", s, err)
	}
	*i = isoTime{t: t, set: true}
	return nil
}

// appendDouble writes x as Jackson does with Java's Double.toString: "1.0", "0.75", "1.0E-5",
// "1.0E7"; NaN and infinities as the strings "NaN", "Infinity", "-Infinity".
func appendDouble(b []byte, x float64) []byte {
	switch {
	case math.IsNaN(x):
		return append(b, `"NaN"`...)
	case math.IsInf(x, 1):
		return append(b, `"Infinity"`...)
	case math.IsInf(x, -1):
		return append(b, `"-Infinity"`...)
	case x == 0:
		if math.Signbit(x) {
			return append(b, "-0.0"...)
		}
		return append(b, "0.0"...)
	}
	if a := math.Abs(x); a >= 1e-3 && a < 1e7 {
		s := strconv.FormatFloat(x, 'f', -1, 64)
		b = append(b, s...)
		if !strings.Contains(s, ".") {
			b = append(b, ".0"...)
		}
		return b
	}
	// "1.2345678E+07" -> "1.2345678E7", "1E-05" -> "1.0E-5".
	s := strconv.FormatFloat(x, 'E', -1, 64)
	mant, exp, _ := strings.Cut(s, "E")
	b = append(b, mant...)
	if !strings.Contains(mant, ".") {
		b = append(b, ".0"...)
	}
	b = append(b, 'E')
	if exp[0] == '-' {
		b = append(b, '-')
	}
	return append(b, strings.TrimLeft(exp[1:], "0")...)
}

const upperHex = "0123456789ABCDEF"

// appendJacksonString writes s as a JSON string the way Jackson 2's default generator does: '"'
// and '\' escaped, \b \t \n \f \r short forms, other code points below 0x20 as \u00XX with
// upper-case hex, everything else (including '/', DEL, <>&, U+2028/U+2029 and non-ASCII) as raw
// UTF-8. Invalid UTF-8, which a Java string cannot hold, is written as U+FFFD.
// Same as storage.writeJacksonString.
func appendJacksonString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(s[i:])
			b = utf8.AppendRune(b, r) // RuneError for invalid input
			i += size
			continue
		}
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\b':
			b = append(b, `\b`...)
		case '\t':
			b = append(b, `\t`...)
		case '\n':
			b = append(b, `\n`...)
		case '\f':
			b = append(b, `\f`...)
		case '\r':
			b = append(b, `\r`...)
		default:
			if c < 0x20 {
				b = append(b, '\\', 'u', '0', '0', upperHex[c>>4], upperHex[c&0xF])
			} else {
				b = append(b, c)
			}
		}
		i++
	}
	return append(b, '"')
}

// appendNullableString writes *s, or null.
func appendNullableString(b []byte, s *string) []byte {
	if s == nil {
		return append(b, "null"...)
	}
	return appendJacksonString(b, *s)
}

// appendStringList writes a Java Collection<String>: null for a nil slice, else an array.
func appendStringList(b []byte, l []string) []byte {
	if l == nil {
		return append(b, "null"...)
	}
	b = append(b, '[')
	for i, s := range l {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendJacksonString(b, s)
	}
	return append(b, ']')
}

// appendStringMap writes a Java Map<String, String> with sorted keys (Java: hash order); a nil
// map is written as {} because every Java map written here is initialised.
func appendStringMap(b []byte, m map[string]string) []byte {
	b = append(b, '{')
	for i, k := range sortedKeys(m) {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendJacksonString(b, k)
		b = append(b, ':')
		b = appendJacksonString(b, m[k])
	}
	return append(b, '}')
}

// appendEpochMillis writes a Joda DateTime as Dropwizard's mapper does outside the views: epoch
// milliseconds, or null for a zero time.
func appendEpochMillis(b []byte, t time.Time) []byte {
	if t.IsZero() {
		return append(b, "null"...)
	}
	return strconv.AppendInt(b, t.UnixMilli(), 10)
}

// object writes the members of a JSON object in the order they are added.
type object struct {
	b []byte
	n int
}

func newObject() *object { return &object{b: []byte{'{'}} }

// key writes the separator and "k": for the next value.
func (o *object) key(k string) *object {
	if o.n > 0 {
		o.b = append(o.b, ',')
	}
	o.n++
	o.b = appendJacksonString(o.b, k)
	o.b = append(o.b, ':')
	return o
}

func (o *object) str(k, v string) { o.key(k).b = appendJacksonString(o.b, v) }

func (o *object) nullableStr(k string, v *string) { o.key(k).b = appendNullableString(o.b, v) }

func (o *object) int(k string, v int64) { o.key(k).b = strconv.AppendInt(o.b, v, 10) }

func (o *object) bool(k string, v bool) { o.key(k).b = strconv.AppendBool(o.b, v) }

func (o *object) double(k string, v float64) { o.key(k).b = appendDouble(o.b, v) }

func (o *object) strings(k string, v []string) { o.key(k).b = appendStringList(o.b, v) }

func (o *object) time(k string, v isoTime) { o.key(k).b = v.appendJSON(o.b) }

func (o *object) raw(k string, v []byte) { o.key(k).b = append(o.b, v...) }

func (o *object) bytes() []byte { return append(o.b, '}') }

// formatDurationWords is commons-lang3's DurationFormatUtils.formatDurationWords(ms, true, false)
// (version 3.18.0, in the shaded jar): leading zero days, then hours, then minutes are dropped,
// each only if the one before was, and "1 <unit>s" becomes "1 <unit>". Negative durations, which
// Java rejects with IllegalArgumentException, count as 0.
//
// Java: DurationFormatUtils.formatDurationWords
func formatDurationWords(ms int64) string {
	ms = max(ms, 0)
	days := ms / 86400000
	ms -= days * 86400000
	hours := ms / 3600000
	ms -= hours * 3600000
	minutes := ms / 60000
	ms -= minutes * 60000
	seconds := ms / 1000
	duration := fmt.Sprintf("%d days %d hours %d minutes %d seconds", days, hours, minutes, seconds)

	// suppressLeadingZeroElements: a leading space marks the start, like ^ in a regexp.
	duration = " " + duration
	tmp := strings.Replace(duration, " 0 days", "", 1)
	if len(tmp) != len(duration) {
		duration = tmp
		tmp = strings.Replace(duration, " 0 hours", "", 1)
		if len(tmp) != len(duration) {
			duration = tmp
			duration = strings.Replace(duration, " 0 minutes", "", 1)
		}
	}
	if duration != "" {
		duration = duration[1:]
	}

	// Plurals.
	duration = " " + duration
	duration = strings.Replace(duration, " 1 seconds", " 1 second", 1)
	duration = strings.Replace(duration, " 1 minutes", " 1 minute", 1)
	duration = strings.Replace(duration, " 1 hours", " 1 hour", 1)
	duration = strings.Replace(duration, " 1 days", " 1 day", 1)
	return strings.TrimSpace(duration)
}

// appendUUID writes a UUID as Java's lower-case string; the zero UUID is Java's null.
func appendUUID(b []byte, u core.UUID) []byte {
	if u.IsZero() {
		return append(b, "null"...)
	}
	return appendJacksonString(b, u.String())
}

// appendEnum writes a Java enum by name (its Go String), or null.
func appendEnum[E fmt.Stringer](b []byte, e *E) []byte {
	if e == nil {
		return append(b, "null"...)
	}
	return appendJacksonString(b, (*e).String())
}

// nonNil returns l, or an empty slice when l is nil: a Java set taken from a core object is never
// null.
func nonNil(l []string) []string {
	if l == nil {
		return []string{}
	}
	return l
}

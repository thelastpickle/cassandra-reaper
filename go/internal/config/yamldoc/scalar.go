package yamldoc

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode"
)

// ParseBool, ParseInt and ParseFloat read the text of a REAPER_* variable. They are stricter
// than Jackson: the Node reads below apply Jackson's rules to a parsed file.

// ParseBool reads a boolean: true or false, any case.
func ParseBool(s string) (bool, error) {
	switch t := strings.TrimSpace(s); {
	case strings.EqualFold(t, "true"):
		return true, nil
	case strings.EqualFold(t, "false"):
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean %q: want true or false", s)
}

// ParseInt reads a decimal integer; no hex, underscores or fractions.
func ParseInt(s string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", s)
	}
	return n, nil
}

// ParseFloat reads a decimal floating-point number; NaN, infinities, hex and underscores
// are refused.
func ParseFloat(s string) (float64, error) {
	t := strings.TrimSpace(s)
	for _, r := range t {
		if !strings.ContainsRune("0123456789.eE+-", r) {
			return 0, fmt.Errorf("invalid number %q", s)
		}
	}
	f, err := strconv.ParseFloat(t, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q", s)
	}
	return f, nil
}

// errorf returns a *PathError at n's path.
func (n *Node) errorf(format string, args ...any) error {
	return &PathError{Path: n.Path, Err: fmt.Errorf(format, args...)}
}

// scalarValue returns n's scalar, false for an absent node, and an error for a mapping or a
// sequence.
func (n *Node) scalarValue(want string) (scalar, bool, error) {
	if n.IsAbsent() {
		return scalar{}, false, nil
	}
	if n.Kind != KindScalar {
		return scalar{}, false, n.errorf("expected %s, not a %s", want, n.Kind)
	}
	return n.scalar, true, nil
}

// String is the scalar as Jackson's tree prints it: numbers in Java's format (0x1F is "31",
// 1e3 is "1000.0"), booleans as true or false.
func (s scalar) String() string {
	switch s.tok {
	case tokBool:
		return strconv.FormatBool(s.b)
	case tokInt:
		return s.i.String()
	case tokFloat:
		return javaDoubleString(s.f)
	}
	return s.text
}

// describe names the scalar's type for errors.
func (s scalar) describe() string {
	switch s.tok {
	case tokBool:
		return "boolean " + s.String()
	case tokInt:
		return "integer " + s.String()
	case tokFloat:
		return "number " + s.String()
	case tokBinary:
		return "binary value"
	}
	return strconv.Quote(s.text)
}

// nullText reports whether Jackson binds string text as null for a number or a boolean:
// empty, blank or "null".
func nullText(s string) bool {
	t := javaTrim(s)
	return t == "" || t == "null"
}

// Str reads a string. A number or a boolean reads as Jackson prints it ("yes" is "true",
// 0x1F is "31", 1.50 is "1.5"); an alias reads as the anchor's name.
func (n *Node) Str() (string, bool, error) {
	s, ok, err := n.scalarValue("a string")
	if !ok {
		return "", false, err
	}
	return s.String(), true, nil
}

// Textual reports whether n is a string or a boolean scalar: what Jackson's tree holds as a
// TextNode or a BooleanNode (a number, binary, null or a collection is not).
func (n *Node) Textual() bool {
	return n != nil && n.Kind == KindScalar && (n.scalar.tok == tokString || n.scalar.tok == tokBool)
}

// Int reads a Java int: an integer in range, a number truncated toward zero, or text Java's
// Integer.parseInt reads after trimming. "", blank and "null" text read as null.
func (n *Node) Int() (int, bool, error) {
	v, ok, err := n.integer(32, "int")
	return int(v), ok, err
}

// Long reads a Java long, by Int's rules.
func (n *Node) Long() (int64, bool, error) {
	return n.integer(64, "long")
}

func (n *Node) integer(bits uint, name string) (int64, bool, error) {
	s, ok, err := n.scalarValue("an integer")
	if !ok {
		return 0, false, err
	}
	var v *big.Int
	switch s.tok {
	case tokInt:
		v = s.i
	case tokFloat:
		return n.truncate(s.f, bits, name)
	case tokString:
		if nullText(s.text) {
			return 0, false, nil
		}
		if v, ok = parseJavaInteger(javaTrim(s.text)); !ok {
			return 0, false, n.errorf("invalid integer %q", s.text)
		}
	default:
		return 0, false, n.errorf("expected an integer, not a %s", s.describe())
	}
	lo := new(big.Int).Lsh(big.NewInt(-1), bits-1)                                 // -2^(bits-1)
	hi := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), bits-1), big.NewInt(1)) // 2^(bits-1) - 1
	if v.Cmp(lo) < 0 || v.Cmp(hi) > 0 {
		return 0, false, n.errorf("integer %s out of range of %s", v, name)
	}
	return v.Int64(), true, nil
}

// truncate converts a number to an integer as Jackson does: out of range is an error, the
// fraction is dropped.
func (n *Node) truncate(f float64, bits uint, name string) (int64, bool, error) {
	limit := math.Ldexp(1, int(bits)-1) // 2^31 or 2^63
	maxF := limit - 1                   // (double) Integer.MAX_VALUE; for long it rounds to 2^63
	if f < -limit || f > maxF || math.IsNaN(f) {
		return 0, false, n.errorf("number %s out of range of %s", javaDoubleString(f), name)
	}
	if f >= limit {
		return math.MaxInt64, true, nil // (long) 2^63 saturates in Java
	}
	return int64(f), true, nil
}

// parseJavaInteger reads text as Java's Long.parseLong does: an optional sign, then decimal
// digits of any script.
func parseJavaInteger(t string) (*big.Int, bool) {
	digits := strings.TrimLeft(t, "+-")
	if digits == "" || len(t)-len(digits) > 1 {
		return nil, false
	}
	v := new(big.Int)
	for _, r := range digits {
		d, ok := digitValue(r)
		if !ok {
			return nil, false
		}
		v.Mul(v, big.NewInt(10)).Add(v, big.NewInt(int64(d)))
	}
	if t[0] == '-' {
		v.Neg(v)
	}
	return v, true
}

// digitValue is Character.digit(r, 10): the value of a decimal digit of any script. Unicode
// lays each script's digits out as a run of ten, zero first.
func digitValue(r rune) (int, bool) {
	if !unicode.IsDigit(r) {
		return 0, false
	}
	zero := r
	for unicode.IsDigit(zero - 1) {
		zero--
	}
	return int(r-zero) % 10, true
}

// Bool reads a Java boolean: YAML's boolean words, an integer (0 is false, anything else
// true), or the text true, True, TRUE, false, False, FALSE after trimming. "", blank and
// "null" text read as null.
func (n *Node) Bool() (bool, bool, error) {
	s, ok, err := n.scalarValue("a boolean")
	if !ok {
		return false, false, err
	}
	switch s.tok {
	case tokBool:
		return s.b, true, nil
	case tokInt:
		return s.i.Sign() != 0, true, nil
	case tokString:
		if nullText(s.text) {
			return false, false, nil
		}
		switch javaTrim(s.text) {
		case "true", "True", "TRUE":
			return true, true, nil
		case "false", "False", "FALSE":
			return false, true, nil
		}
		return false, false, n.errorf("invalid boolean %q: want true or false", s.text)
	}
	return false, false, n.errorf("expected a boolean, not a %s", s.describe())
}

// Float reads a Java double: a number, or text Java's Double.parseDouble reads (with NaN,
// Infinity and INF). "", blank and "null" text read as null.
func (n *Node) Float() (float64, bool, error) {
	s, ok, err := n.scalarValue("a number")
	if !ok {
		return 0, false, err
	}
	switch s.tok {
	case tokInt:
		f, _ := new(big.Float).SetInt(s.i).Float64()
		return f, true, nil
	case tokFloat:
		return s.f, true, nil
	case tokString:
		return n.parseFloatText(s.text)
	}
	return 0, false, n.errorf("expected a number, not a %s", s.describe())
}

func (n *Node) parseFloatText(text string) (float64, bool, error) {
	switch text {
	case "NaN":
		return math.NaN(), true, nil
	case "Infinity", "INF", "+Infinity", "+INF":
		return math.Inf(1), true, nil
	case "-Infinity", "-INF":
		return math.Inf(-1), true, nil
	}
	if nullText(text) {
		return 0, false, nil
	}
	f, ok := javaParseDouble(text)
	if !ok {
		return 0, false, n.errorf("invalid number %q", text)
	}
	return f, true, nil
}

// logbackLevels are the names logback's Level.toLevel knows.
var logbackLevels = []string{"ALL", "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "OFF"}

// Level reads a logback level as Dropwizard turns text into one: false (YAML's off) is OFF,
// true (on) is TRACE, a level name in any case and surrounded by spaces is that level, and
// anything else is INFO.
func (n *Node) Level() (string, bool, error) {
	v, ok, err := n.Str()
	if !ok {
		return "", false, err
	}
	switch {
	case strings.EqualFold(v, "false"):
		return "OFF", true, nil
	case strings.EqualFold(v, "true"):
		return "TRACE", true, nil
	}
	in := javaTrim(v)
	for _, l := range logbackLevels {
		if strings.EqualFold(in, l) {
			return l, true, nil
		}
	}
	return "INFO", true, nil
}

// javaDoubleString formats f as Java's Double.toString: decimal between 10^-3 and 10^7,
// computerized scientific notation outside ("1.0E7"), always with a fraction digit. The digits
// are the shortest that identify f, but at least two (the closest two-digit decimal), as Java
// chooses them: 4.9E-324, not 5.0E-324.
func javaDoubleString(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	sign := ""
	if math.Signbit(f) {
		sign, f = "-", -f
	}
	digits, exp := decimalDigits(f, -1)
	if len(digits) == 1 {
		digits, exp = decimalDigits(f, 1)
	}
	if exp >= -3 && exp < 7 {
		return sign + plainDecimal(digits, exp)
	}
	frac := digits[1:]
	if frac == "" {
		frac = "0"
	}
	return sign + digits[:1] + "." + frac + "E" + strconv.Itoa(exp)
}

// decimalDigits returns the significant digits of f > 0, trailing zeros dropped, and the
// decimal exponent of the first one; prec is strconv's precision for the 'e' format.
func decimalDigits(f float64, prec int) (string, int) {
	mant, exp, _ := strings.Cut(strconv.FormatFloat(f, 'e', prec, 64), "e")
	digits := strings.TrimRight(strings.Replace(mant, ".", "", 1), "0")
	if digits == "" {
		digits = "0"
	}
	e, _ := strconv.Atoi(exp)
	return digits, e
}

// plainDecimal writes digits with exponent exp (-3 <= exp < 7) without an exponent.
func plainDecimal(digits string, exp int) string {
	if exp < 0 {
		return "0." + strings.Repeat("0", -exp-1) + digits
	}
	if len(digits) <= exp+1 {
		return digits + strings.Repeat("0", exp+1-len(digits)) + ".0"
	}
	return digits[:exp+1] + "." + digits[exp+1:]
}

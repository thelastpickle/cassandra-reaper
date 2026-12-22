package yamldoc

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// token is the type Jackson's YAML parser gives a scalar.
type token int

const (
	tokString token = iota
	tokNull
	tokBool
	tokInt
	tokFloat
	tokBinary
)

// scalar is a scalar as Jackson's YAML parser typed it.
type scalar struct {
	tok  token
	text string // tokString: the text; tokBinary: the value as Jackson prints it (base64)
	b    bool
	i    *big.Int
	f    float64
}

// SnakeYAML 2.5's implicit resolvers (org.yaml.snakeyaml.resolver.Resolver), which Jackson's
// YAML parser applies to plain scalars.
var (
	boolRE  = regexp.MustCompile(`^(?:yes|Yes|YES|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF)$`)
	floatRE = regexp.MustCompile(`^(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+]?[0-9]+)?` +
		`|[-+]?(?:[0-9][0-9_]*)(?:[eE][-+]?[0-9]+)` +
		`|[-+]?\.[0-9_]+(?:[eE][-+]?[0-9]+)?` +
		`|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*` +
		`|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$`)
	intRE = regexp.MustCompile(`^(?:[-+]?0b_*[0-1][0-1_]*|[-+]?0_*[0-7][0-7_]*|[-+]?(?:0|[1-9][0-9_]*)` +
		`|[-+]?0x_*[0-9a-fA-F][0-9a-fA-F_]*|[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+)$`)
	nullRE = regexp.MustCompile(`^(?:~|null|Null|NULL| )$`)
)

// The resolvers' length limits: longer values are strings.
const (
	shortLimit  = 10
	numberLimit = 1024
)

func str(s string) scalar { return scalar{tok: tokString, text: s} }

// resolve types a scalar as Jackson's YAMLParser._decodeScalar does. tag is the explicit tag,
// "" when there is none; plain is false for quoted and block scalars.
func resolve(value, tag string, plain bool) (scalar, error) {
	if tag == "" || tag == "!" {
		if !plain {
			return str(value), nil
		}
		return resolveImplicit(value)
	}
	switch t := shortTag(tag); {
	case t == "binary":
		return decodeBinary(value)
	case t == "bool":
		if b, ok := matchYAMLBool(value); ok {
			return scalar{tok: tokBool, b: b}, nil
		}
	case value == "":
	case t == "int":
		return decodeNumber(value)
	case t == "float":
		return decodeFloat(value)
	case t == "null":
		return scalar{tok: tokNull}, nil
	}
	return str(value), nil
}

// shortTag strips the YAML namespace from a tag, as Jackson does: "!!int" and
// "tag:yaml.org,2002:int" are "int"; a local tag ("!foo") is kept whole.
func shortTag(tag string) string {
	switch {
	case strings.HasPrefix(tag, "!!"):
		tag = tag[2:]
	case strings.HasPrefix(tag, "tag:yaml.org,2002:"):
		tag = tag[len("tag:yaml.org,2002:"):]
	default:
		return tag
	}
	t, _, _ := strings.Cut(tag, ",")
	return t
}

func resolveImplicit(v string) (scalar, error) {
	if v == "" {
		return scalar{tok: tokNull}, nil
	}
	c := v[0]
	switch {
	case strings.IndexByte("yYnNtTfFoO", c) >= 0 && len(v) <= shortLimit && boolRE.MatchString(v):
		b, _ := matchYAMLBool(v)
		return scalar{tok: tokBool, b: b}, nil
	case strings.IndexByte("-+0123456789", c) >= 0 && len(v) <= numberLimit && intRE.MatchString(v):
		return decodeNumber(v)
	case strings.IndexByte("-+0123456789.", c) >= 0 && len(v) <= numberLimit && floatRE.MatchString(v):
		return decodeFloat(v)
	case strings.IndexByte("~nN", c) >= 0 && len(v) <= shortLimit && nullRE.MatchString(v):
		return scalar{tok: tokNull}, nil
	}
	return str(v), nil
}

// matchYAMLBool is YAMLParser._matchYAMLBoolean: the YAML 1.1 words, any case.
func matchYAMLBool(v string) (bool, bool) {
	switch utf8.RuneCountInString(v) {
	case 1:
		switch v {
		case "y", "Y":
			return true, true
		case "n", "N":
			return false, true
		}
	case 2:
		return foldMatch(v, "on", "no")
	case 3:
		return foldMatch(v, "yes", "off")
	case 4:
		return foldMatch(v, "true", "")
	case 5:
		return foldMatch(v, "", "false")
	}
	return false, false
}

func foldMatch(v, t, f string) (bool, bool) {
	if t != "" && strings.EqualFold(v, t) {
		return true, true
	}
	if f != "" && strings.EqualFold(v, f) {
		return false, true
	}
	return false, false
}

// decodeNumber is YAMLParser._decodeNumberScalar: sign, then 0b binary, 0x hex, 0 octal or
// decimal, underscores ignored. Text it cannot read as a number is a string.
func decodeNumber(v string) (scalar, error) {
	i, neg := 0, false
	switch v[0] {
	case '-':
		i, neg = 1, true
	case '+':
		i = 1
	}
	if i == len(v) {
		return str(v), nil
	}
	if v[i] == '0' {
		i++
		if i == len(v) {
			return scalar{tok: tokInt, i: new(big.Int)}, nil
		}
		switch c := v[i]; {
		case c == 'b' || c == 'B':
			return parseBase(v, v[i+1:], 2, neg)
		case c == 'x' || c == 'X':
			return parseBase(v, v[i+1:], 16, neg)
		case c == '_' || (c >= '0' && c <= '9'):
			return parseBase(v, v[i:], 8, neg)
		}
		return str(v), nil
	}
	underscores := false
	for j := i; j < len(v); j++ {
		if v[j] == '_' {
			underscores = true
		} else if v[j] < '0' || v[j] > '9' {
			return str(v), nil
		}
	}
	clean := v
	if underscores {
		clean = strings.ReplaceAll(strings.TrimPrefix(v, "+"), "_", "")
	}
	n, ok := new(big.Int).SetString(clean, 10)
	if !ok {
		return scalar{}, malformed(v)
	}
	return scalar{tok: tokInt, i: n}, nil
}

func parseBase(v, digits string, base int, neg bool) (scalar, error) {
	n, ok := new(big.Int).SetString(strings.ReplaceAll(digits, "_", ""), base)
	if !ok {
		return scalar{}, malformed(v)
	}
	if neg {
		n.Neg(n)
	}
	return scalar{tok: tokInt, i: n}, nil
}

// decodeFloat is YAMLParser._cleanYamlFloat then Double.parseDouble; text Java cannot parse
// (.inf, .nan, base 60) fails the whole document, as it does in Jackson.
func decodeFloat(v string) (scalar, error) {
	clean := v
	if strings.Contains(v, "_") {
		clean = strings.ReplaceAll(strings.TrimPrefix(v, "+"), "_", "")
	}
	f, ok := javaParseDouble(clean)
	if !ok {
		return scalar{}, malformed(v)
	}
	return scalar{tok: tokFloat, f: f}, nil
}

func malformed(v string) error { return fmt.Errorf("malformed numeric value '%s'", v) }

// decodeBinary is Jackson's !!binary: MIME base64, printed back as standard base64.
func decodeBinary(v string) (scalar, error) {
	clean := strings.Map(func(r rune) rune {
		if r <= ' ' {
			return -1
		}
		return r
	}, v)
	b, err := base64.StdEncoding.DecodeString(clean)
	if err != nil {
		return scalar{}, fmt.Errorf("malformed base64 value '%s'", v)
	}
	return scalar{tok: tokBinary, text: base64.StdEncoding.EncodeToString(b)}, nil
}

// javaDoubleRE is the grammar of Java's Double.parseDouble after trimming.
var javaDoubleRE = regexp.MustCompile(`^([+-]?)(?:(NaN|Infinity)|(` +
	`(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?` +
	`|0[xX](?:[0-9a-fA-F]+\.?|[0-9a-fA-F]*\.[0-9a-fA-F]+)[pP][+-]?[0-9]+)[fFdD]?)$`)

// javaParseDouble parses s as Java's Double.parseDouble does.
func javaParseDouble(s string) (float64, bool) {
	m := javaDoubleRE.FindStringSubmatch(javaTrim(s))
	if m == nil {
		return 0, false
	}
	var f float64
	switch m[2] {
	case "NaN":
		return math.NaN(), true
	case "Infinity":
		f = math.Inf(1)
	default:
		var err error
		// Out of range is ±Inf or 0, as in Java.
		if f, err = strconv.ParseFloat(m[3], 64); err != nil && !errors.Is(err, strconv.ErrRange) {
			return 0, false
		}
	}
	if m[1] == "-" {
		f = -f
	}
	return f, true
}

// javaTrim is Java's String.trim: it strips every character up to and including ' '.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

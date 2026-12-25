package logging

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"
	"unicode"
)

// errorAttr is the attribute that holds a record's error: the throwable of logback's %ex words.
const errorAttr = "error"

// ParsePattern compiles a logback pattern (logFormat) as Dropwizard 5.0.2's DropwizardLayout
// reads it, for an appender whose time zone is zone: %dwTimeZone is replaced by zone's ID first,
// as AbstractAppenderFactory.buildLayout does. A %d without a zone option prints in the system
// zone (time.Local), as in Java. The error names the conversion word, option or position Go
// Reaper does not print as logback does.
func ParsePattern(pattern string, zone *time.Location) (Formatter, error) {
	f, err := parsePattern(pattern, zone, time.Local)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// systemZone is the JVM's system zone, and the marker that stands for it in a pattern where
// %dwTimeZone was replaced for time.Local ("" when it was not).
type systemZone struct {
	loc    *time.Location
	marker string
}

// replace prints the marker in s as the system zone's name.
func (z systemZone) replace(s string) string {
	if z.marker == "" {
		return s
	}
	return strings.ReplaceAll(s, z.marker, z.loc.String())
}

// localZoneMarker stands for the system zone where %dwTimeZone is replaced for time.Local, whose
// name ("Local") is no Java ID: inside a %d zone option it is the system zone itself.
const localZoneMarker = "\uE000"

// parsePattern is ParsePattern with the system zone given.
func parsePattern(pattern string, zone, local *time.Location) (*patternFormatter, error) {
	if zone == nil {
		zone = time.UTC
	}
	id, marker := zone.String(), ""
	if zone == time.Local {
		if strings.Contains(pattern, localZoneMarker) {
			return nil, errors.New("the character U+E000 is not supported by Go Reaper")
		}
		id, marker = localZoneMarker, localZoneMarker
	}
	pattern = strings.ReplaceAll(pattern, "%dwTimeZone", id)
	if pattern == "" {
		return nil, errors.New("the pattern is empty")
	}
	tokens, err := tokenize(pattern)
	if err != nil {
		return nil, err
	}
	return compile(tokens, systemZone{local, marker})
}

// Tokens of logback's TokenStream.
type tokenKind int

const (
	tokLiteral tokenKind = iota
	tokPercent
	tokModifier
	tokKeyword
	tokComposite
	tokOption
	tokRightParen
)

type patToken struct {
	kind    tokenKind
	value   string
	options []string
}

type tokenizerState int

const (
	stateLiteral tokenizerState = iota
	stateModifier
	stateKeyword
	stateOption
	stateRightParen
)

// tokenizer is logback-core 1.5.34's TokenStream (with OptionTokenizer and RegularEscapeUtil),
// over runes: a rune outside the BMP is two Java chars, neither of which is special or part of an
// identifier, so it behaves as one.
type tokenizer struct {
	rs     []rune
	pos    int
	state  tokenizerState
	buf    []rune
	tokens []patToken
}

// tokenize is TokenStream.tokenize.
func tokenize(p string) ([]patToken, error) {
	z := &tokenizer{rs: []rune(p)}
	for z.pos < len(z.rs) {
		c := z.rs[z.pos]
		z.pos++
		var err error
		switch z.state {
		case stateLiteral:
			err = z.literal(c)
		case stateModifier:
			z.modifier(c)
		case stateKeyword:
			err = z.keyword(c)
		case stateOption:
			var opts []string
			if opts, z.pos, err = tokenizeOption(z.rs, z.pos, c); err == nil {
				z.tokens = append(z.tokens, patToken{kind: tokOption, options: opts})
				z.state = stateLiteral
			}
		case stateRightParen:
			err = z.rightParen(c)
		}
		if err != nil {
			return nil, err
		}
	}
	switch z.state {
	case stateLiteral:
		z.add(tokLiteral)
	case stateKeyword:
		z.add(tokKeyword)
	case stateRightParen:
		z.tokens = append(z.tokens, patToken{kind: tokRightParen})
	default: // stateModifier, stateOption
		return nil, errors.New("the pattern ends inside a conversion (a '%' with no word, or a '{' with no '}'): logback prints nothing with it")
	}
	return z.tokens, nil
}

// add ends the buffered token, if any.
func (z *tokenizer) add(kind tokenKind) {
	if len(z.buf) > 0 {
		z.tokens = append(z.tokens, patToken{kind: kind, value: string(z.buf)})
		z.buf = z.buf[:0]
	}
}

// percent starts a conversion.
func (z *tokenizer) percent() {
	z.tokens = append(z.tokens, patToken{kind: tokPercent})
	z.state = stateModifier
}

func (z *tokenizer) literal(c rune) error {
	switch c {
	case '\\':
		return z.escape("%()")
	case '%':
		z.add(tokLiteral)
		z.percent()
	case ')':
		z.add(tokLiteral)
		z.state = stateRightParen
	default:
		z.buf = append(z.buf, c)
	}
	return nil
}

func (z *tokenizer) modifier(c rune) {
	switch {
	case c == '(':
		z.add(tokModifier)
		z.tokens = append(z.tokens, patToken{kind: tokComposite, value: ""})
		z.state = stateLiteral
	case identifierStart(c):
		z.add(tokModifier)
		z.state = stateKeyword
		z.buf = append(z.buf, c)
	default:
		z.buf = append(z.buf, c)
	}
}

func (z *tokenizer) keyword(c rune) error {
	if identifierPart(c) {
		z.buf = append(z.buf, c)
		return nil
	}
	kind := tokKeyword
	if c == '(' {
		kind = tokComposite
	}
	z.add(kind)
	switch c {
	case '{':
		z.state = stateOption
	case '(':
		z.state = stateLiteral
	case '%':
		z.percent()
	case ')':
		z.state = stateRightParen
	case '\\':
		z.state = stateLiteral
		return z.escape("%()")
	default:
		z.buf = append(z.buf, c)
		z.state = stateLiteral
	}
	return nil
}

func (z *tokenizer) rightParen(c rune) error {
	z.tokens = append(z.tokens, patToken{kind: tokRightParen})
	switch c {
	case ')':
	case '{':
		z.state = stateOption
	case '\\':
		z.state = stateLiteral
		return z.escape("%{}")
	default:
		z.buf = append(z.buf, c)
		z.state = stateLiteral
	}
	return nil
}

// escape is RegularEscapeUtil.escape for the escape character just read.
func (z *tokenizer) escape(chars string) error {
	if z.pos >= len(z.rs) {
		return nil // a trailing backslash is dropped
	}
	next := z.rs[z.pos]
	z.pos++
	switch {
	case strings.ContainsRune(chars, next):
		z.buf = append(z.buf, next)
	case next == '_':
	case next == '\\':
		z.buf = append(z.buf, '\\')
	case next == 't':
		z.buf = append(z.buf, '\t')
	case next == 'r':
		z.buf = append(z.buf, '\r')
	case next == 'n':
		z.buf = append(z.buf, '\n')
	default:
		return fmt.Errorf("\\%c at column %d is not a logback escape: logback allows \\\\, \\_, \\%%, \\(, \\), \\t, \\n and \\r, and prints nothing with any other", next, z.pos)
	}
	return nil
}

var errOptionEnd = errors.New("the pattern ends inside a conversion's {options}: logback prints nothing with it")

// tokenizeOption is OptionTokenizer.tokenize: first is the rune after '{', pos the index after
// it. It returns the options and the index after the closing '}'. Its quirk is kept: the loop
// reads a rune only while one follows it, so the pattern's last rune is judged after the loop.
func tokenizeOption(rs []rune, pos int, first rune) ([]string, int, error) {
	const (
		expecting = iota
		raw
		quoted
	)
	n := len(rs)
	var buf []rune
	var opts []string
	state := expecting
	var quote rune
	c := first
	for pos < n {
		switch state {
		case expecting:
			switch c {
			case ' ', '\t', '\r', '\n', ',':
			case '\'', '"':
				state = quoted
				quote = c
			case '}':
				return opts, pos, nil
			default:
				buf = append(buf, c)
				state = raw
			}
		case raw:
			switch c {
			case ',':
				opts = append(opts, javaTrim(string(buf)))
				buf = buf[:0]
				state = expecting
			case '}':
				return append(opts, javaTrim(string(buf))), pos, nil
			default:
				buf = append(buf, c)
			}
		case quoted:
			switch {
			case c == quote:
				opts = append(opts, string(buf))
				buf = buf[:0]
				state = expecting
			case c == '\\': // AsIsEscapeUtil keeps the backslash and the next rune
				if pos < n {
					buf = append(buf, '\\', rs[pos])
					pos++
				}
			default:
				buf = append(buf, c)
			}
		}
		if pos >= n { // the escape above may have read the last rune
			c = 0
			break
		}
		c = rs[pos]
		pos++
	}
	if c == '}' {
		switch state {
		case expecting:
			return opts, pos, nil
		case raw:
			return append(opts, javaTrim(string(buf))), pos, nil
		}
	}
	return nil, 0, errOptionEnd
}

// javaTrim is String.trim: it drops the runes up to U+0020 at both ends.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

// identifierStart and identifierPart are Character.isJavaIdentifierStart and
// isJavaIdentifierPart for one char; a rune outside the BMP is a surrogate pair in Java, and a
// surrogate is neither.
func identifierStart(r rune) bool {
	return r < 0x10000 && (unicode.IsLetter(r) || unicode.In(r, unicode.Nl, unicode.Sc, unicode.Pc))
}

func identifierPart(r rune) bool {
	return identifierStart(r) || r < 0x10000 && (unicode.In(r, unicode.Nd, unicode.Mn, unicode.Mc, unicode.Cf) ||
		r <= 8 || r >= 0x0E && r <= 0x1B || r >= 0x7F && r <= 0x9F)
}

// formatInfo is logback's FormatInfo: a minimum width (padding on the left unless leftPad is
// false) and a maximum (truncating the left end unless leftTruncate is false).
type formatInfo struct {
	min, max              int
	leftPad, leftTruncate bool
}

// maxWidth bounds a minimum width: wider pads would be written for every line.
const maxWidth = 4096

// parseFormatInfo is FormatInfo.valueOf ("5", ".7", "5.7", "-5.-7").
func parseFormatInfo(s string) (*formatInfo, error) {
	fi := &formatInfo{min: math.MinInt32, max: math.MaxInt32, leftPad: true, leftTruncate: true}
	minPart, maxPart, dotted := strings.Cut(s, ".")
	if dotted && maxPart == "" {
		return nil, fmt.Errorf("the format modifier %q ends with '.': Java Reaper fails to start with it", "%"+s)
	}
	bad := fmt.Errorf("the format modifier %q is not a number: Java Reaper fails to start with it", "%"+s)
	if minPart != "" {
		v, ok := javaParseInt(minPart)
		if !ok {
			return nil, bad
		}
		if v >= 0 {
			fi.min = v
		} else {
			fi.min, fi.leftPad = javaNegate(v), false
		}
	}
	if maxPart != "" {
		v, ok := javaParseInt(maxPart)
		if !ok {
			return nil, bad
		}
		if v >= 0 {
			fi.max = v
		} else {
			fi.max, fi.leftTruncate = javaNegate(v), false
		}
		if fi.max < 0 {
			return nil, fmt.Errorf("the format modifier %q has a maximum logback cannot apply", "%"+s)
		}
	}
	if fi.min > maxWidth {
		return nil, fmt.Errorf("the format modifier %q is too wide: Go Reaper pads to at most %d characters", "%"+s, maxWidth)
	}
	return fi, nil
}

// javaNegate is -v for a Java int: -MIN_VALUE overflows to MIN_VALUE, which stays negative.
func javaNegate(v int) int {
	if v == math.MinInt32 {
		return v
	}
	return -v
}

// javaParseInt is Integer.parseInt for ASCII digits.
func javaParseInt(s string) (int, bool) {
	neg := false
	switch {
	case s == "":
		return 0, false
	case s[0] == '-':
		neg, s = true, s[1:]
	case s[0] == '+':
		s = s[1:]
	}
	if s == "" {
		return 0, false
	}
	v := 0
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		v = v*10 + int(s[i]-'0')
		if v > math.MaxInt32+1 {
			return 0, false
		}
	}
	if neg {
		v = -v
	}
	if v > math.MaxInt32 || v < math.MinInt32 {
		return 0, false
	}
	return v, true
}

// write is FormattingConverter.write: s padded or truncated by fi, counting UTF-16 code units.
func (fi *formatInfo) write(b []byte, s string) []byte {
	if fi == nil {
		return append(b, s...)
	}
	n := utf16Len(s)
	switch {
	case n > fi.max:
		return append(b, truncate(s, fi.max, fi.leftTruncate)...)
	case n < fi.min && fi.leftPad:
		return append(appendSpaces(b, fi.min-n), s...)
	case n < fi.min:
		return appendSpaces(append(b, s...), fi.min-n)
	}
	return append(b, s...)
}

func appendSpaces(b []byte, n int) []byte {
	for range n {
		b = append(b, ' ')
	}
	return b
}

// What a converter prints.
type convKind int

const (
	convLiteral convKind = iota
	convLevel
	convDate
	convThread
	convLogger
	convMessage
	convNewline
	convThrowable // %ex and the logback words like it: the error's text
	convPrefixed  // %dwEx and Dropwizard's words like it: the error's lines after "! "
	convNop       // %nopex
)

type converter struct {
	kind convKind
	fi   *formatInfo
	lit  string      // convLiteral
	date *dateFormat // convDate
	abbr int         // convLogger: the abbreviation target, -1 for none
}

// words are the conversion words Go prints, by logback's (and DropwizardLayout's) name.
var words = map[string]convKind{
	"level": convLevel, "le": convLevel, "p": convLevel,
	"d": convDate, "date": convDate,
	"t": convThread, "thread": convThread,
	"logger": convLogger, "lo": convLogger, "c": convLogger,
	"m": convMessage, "msg": convMessage, "message": convMessage,
	"n":  convNewline,
	"ex": convThrowable, "exception": convThrowable, "throwable": convThrowable,
	"xEx": convThrowable, "xException": convThrowable, "xThrowable": convThrowable,
	"rEx": convThrowable, "rootException": convThrowable,
	"dwEx": convPrefixed, "dwException": convPrefixed, "dwThrowable": convPrefixed,
	"dwREx": convPrefixed, "dwRootException": convPrefixed,
	"dwXEx": convPrefixed, "dwXException": convPrefixed, "dwXThrowable": convPrefixed,
	"nopex": convNop, "nopexception": convNop,
}

// compile is logback's Parser and Compiler over the tokens, then EnsureExceptionHandling. As in
// logback, a ')' outside a composite ends the pattern: what follows it is not printed.
func compile(tokens []patToken, sys systemZone) (*patternFormatter, error) {
	f := &patternFormatter{}
	handlesThrowable := false
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		switch t.kind {
		case tokRightParen:
			i = len(tokens)
			continue
		case tokLiteral:
			f.convs = append(f.convs, converter{kind: convLiteral, lit: sys.replace(t.value)})
			continue
		}
		// tokPercent: an optional modifier, then a keyword or a composite (the tokenizer
		// guarantees one follows), then its options.
		i++
		var fi *formatInfo
		if tokens[i].kind == tokModifier {
			var err error
			if fi, err = parseFormatInfo(tokens[i].value); err != nil {
				return nil, err
			}
			i++
		}
		w := tokens[i]
		var opts []string
		if i+1 < len(tokens) && tokens[i+1].kind == tokOption {
			opts = tokens[i+1].options
			i++
		}
		c, err := compileWord(w, opts, sys)
		if err != nil {
			return nil, err
		}
		c.fi = fi
		handlesThrowable = handlesThrowable || c.kind == convThrowable || c.kind == convPrefixed || c.kind == convNop
		f.convs = append(f.convs, c)
	}
	if !handlesThrowable {
		f.convs = append(f.convs, converter{kind: convThrowable})
	}
	for _, c := range f.convs {
		switch c.kind {
		case convMessage:
			f.needs |= needMessage
		case convThread:
			f.needs |= needThread
		case convThrowable, convPrefixed:
			f.needs |= needError
		}
	}
	return f, nil
}

// compileWord is the converter of a conversion word w (a keyword or a composite) and its options.
func compileWord(w patToken, opts []string, sys systemZone) (converter, error) {
	if w.kind == tokComposite {
		if w.value == "" {
			return converter{}, errors.New("%(...) is not supported by Go Reaper")
		}
		return converter{}, fmt.Errorf("%%%s(...) is not supported by Go Reaper", w.value)
	}
	kind, ok := words[w.value]
	if !ok {
		return converter{}, fmt.Errorf("%%%s is not supported by Go Reaper", w.value)
	}
	c := converter{kind: kind, abbr: -1}
	switch {
	case kind == convDate:
		d, err := newDateFormat(opts, sys)
		if err != nil {
			return converter{}, err
		}
		c.date = d
	case kind == convLogger && len(opts) > 0:
		v, ok := javaParseInt(opts[0])
		if !ok {
			return converter{}, fmt.Errorf("%%%s{%s}: the option is not a number (logback reports an error and ignores it)", w.value, opts[0])
		}
		if v >= 0 {
			c.abbr = v
		}
	case (kind == convThrowable || kind == convPrefixed) && len(opts) > 0:
		if o := strings.ToLower(opts[0]); o != "full" && o != "short" {
			if _, ok := javaParseInt(o); !ok {
				return converter{}, fmt.Errorf("%%%s{%s}: the option is not full, short or a number (logback reports an error and ignores it)", w.value, opts[0])
			}
		}
	}
	return c, nil
}

type needs int

const (
	needMessage needs = 1 << iota
	needThread
	needError
)

// patternFormatter formats records with a compiled pattern. It holds no state that Format
// changes, so goroutines share it.
type patternFormatter struct {
	convs []converter
	needs needs
}

// recordParts are what the converters read from a record's attributes.
type recordParts struct {
	thread, err string
	hasErr      bool
	attrs       []slog.Attr // the attributes %msg prints
}

// parts splits r's attributes: the top-level thread and error, and the rest (without logger).
// An attribute with an empty key and a group value is inlined, as slog inlines it.
func (f *patternFormatter) parts(r slog.Record) recordParts {
	p := recordParts{thread: "main"}
	threadSet := false
	var walk func(a slog.Attr)
	walk = func(a slog.Attr) {
		switch a.Key {
		case LoggerAttr:
			return
		case ThreadAttr:
			if !threadSet {
				p.thread, threadSet = a.Value.Resolve().String(), true
			}
			return
		case errorAttr:
			if !p.hasErr {
				p.err, p.hasErr = a.Value.Resolve().String(), true
			}
			return
		case "":
			if v := a.Value.Resolve(); v.Kind() == slog.KindGroup {
				for _, m := range v.Group() {
					walk(m)
				}
				return
			}
		}
		if f.needs&needMessage != 0 {
			p.attrs = append(p.attrs, a)
		}
	}
	r.Attrs(func(a slog.Attr) bool {
		walk(a)
		return true
	})
	return p
}

// Format prints r as the pattern does. logger is the record's logger name, "" for the root
// logger, which logback names ROOT.
func (f *patternFormatter) Format(r slog.Record, logger string) []byte {
	var p recordParts
	if f.needs != 0 {
		p = f.parts(r)
	}
	b := make([]byte, 0, 256)
	for i := range f.convs {
		c := &f.convs[i]
		var s string
		switch c.kind {
		case convLiteral:
			b = append(b, c.lit...) // literals take no modifier
			continue
		case convLevel:
			s = levelName(r.Level)
		case convDate:
			s = string(c.date.format(nil, r.Time))
		case convThread:
			s = p.thread
		case convLogger:
			s = logger
			if s == "" {
				s = "ROOT"
			}
			if c.abbr >= 0 {
				s = abbreviate(s, c.abbr)
			}
		case convMessage:
			s = r.Message + attrsSuffix(p.attrs)
		case convNewline:
			s = "\n"
		case convThrowable:
			if p.hasErr {
				s = p.err + "\n"
			}
		case convPrefixed:
			if p.hasErr {
				s = prefixLines(p.err)
			}
		case convNop:
		}
		b = c.fi.write(b, s)
	}
	return b
}

// levelName is logback's level name for an slog level.
func levelName(l slog.Level) string {
	switch {
	case l < slog.LevelDebug:
		return "TRACE"
	case l < slog.LevelInfo:
		return "DEBUG"
	case l < slog.LevelWarn:
		return "INFO"
	case l < slog.LevelError:
		return "WARN"
	}
	return "ERROR"
}

// prefixLines is Dropwizard's Prefixed*ThrowableProxyConverter shape: each line of the error's
// text after "! " (one leading tab dropped), each ending with a newline.
func prefixLines(text string) string {
	var b strings.Builder
	for line := range strings.SplitSeq(text, "\n") {
		b.WriteString("! ")
		b.WriteString(strings.TrimPrefix(line, "\t"))
		b.WriteByte('\n')
	}
	return b.String()
}

// Sentinels for the built-in attributes attrText drops from slog.TextHandler's output: no
// attribute of a record can hold them by chance.
const (
	sentinelLevel   = slog.Level(math.MinInt32 + 0x12)
	sentinelMessage = "\x00logging.pattern.message\x00"
)

var attrTextOptions = &slog.HandlerOptions{
	Level: slog.Level(math.MinInt32),
	ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
		if len(groups) == 0 {
			switch {
			case a.Key == slog.LevelKey && a.Value.Kind() == slog.KindAny && a.Value.Any() == sentinelLevel,
				a.Key == slog.MessageKey && a.Value.Kind() == slog.KindString && a.Value.String() == sentinelMessage:
				return slog.Attr{}
			}
		}
		return a
	},
}

// attrsSuffix is " key=value" for each attribute, as slog.TextHandler prints them (group
// members as group.key); "" for none.
func attrsSuffix(attrs []slog.Attr) string {
	if len(attrs) == 0 {
		return ""
	}
	r := slog.NewRecord(time.Time{}, sentinelLevel, sentinelMessage, 0)
	r.AddAttrs(attrs...)
	var buf bytes.Buffer
	// TextHandler.Handle fails only when its writer does; a bytes.Buffer never does.
	_ = slog.NewTextHandler(&buf, attrTextOptions).Handle(context.Background(), r)
	out := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if len(out) == 0 {
		return ""
	}
	return " " + string(out)
}

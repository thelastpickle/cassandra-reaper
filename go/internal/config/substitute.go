package config

import (
	"errors"
	"slices"
	"strings"
)

// Substitute fills in ${VAR} and ${VAR:-default} in a configuration file's text as Java Reaper
// does before Jackson reads it: ReaperApplication.initialize wraps the file source in a
// SubstitutingSourceProvider with a non-strict EnvironmentVariableSubstitutor, then wraps that in
// a second one with a strict EnvironmentVariableSubstitutor (Dropwizard 5.0.2, commons-text
// 1.15.0 StringSubstitutor). The non-strict pass runs first and leaves an undefined variable as
// it is; the strict pass then runs over its output and fails on any undefined variable left.
//
// The rules, as the Java captures under testdata/substitution show:
//   - the name runs to the first '}', with no nesting: ${A:-${B}} is ${A:-${B} followed by '}';
//   - ":-" splits off a default, unless "${" comes first in the name; an empty variable is used
//     as it is, not replaced by its default;
//   - "$${" escapes a reference: the pass drops one '$' (only when the reference has its '}'), so
//     $${A} reaches the second pass as ${A} and is filled in there;
//   - a value is inserted verbatim, then substituted again (references inside it, escapes too);
//   - substitution is textual: comments, quotes and keys are not special.
//
// src is the file decoded as Java decodes it: pass the file's bytes through DecodeSource first.
// lookup returns (value, true) for a set variable, also when the value is empty, and ("", false)
// for an unset one; callers pass os.LookupEnv.
//
// On error the result is "". An undefined variable is a *SubstitutionError; a cycle is a plain
// error. Error texts are Java's getMessage(), byte for byte, except a cycle's, which leaves out
// the text being substituted (see cycleError). Never log the result: it holds secrets.
func Substitute(src string, lookup func(string) (string, bool)) (string, error) {
	out, err := (&substitutor{lookup: lookup}).replace(src)
	if err != nil {
		return "", err
	}
	out, err = (&substitutor{lookup: lookup, strict: true}).replace(out)
	if err != nil {
		return "", err
	}
	return out, nil
}

// SubstitutionError is a variable that is not set and has no default, as Dropwizard's
// UndefinedEnvironmentVariableException reports it.
type SubstitutionError struct {
	Name string // the variable's name, as written between "${" and "}" (or ":-")
	msg  string
}

func (e *SubstitutionError) Error() string { return e.msg }

// The settings of Dropwizard's EnvironmentVariableSubstitutor: commons-text's defaults, with
// substitution in variable names off, substitution in values on, and escapes not preserved.
const (
	varPrefix      = "${"
	varSuffix      = "}"
	varEscape      = '$'
	valueDelimiter = ":-"
)

// substitutor is one EnvironmentVariableSubstitutor.
type substitutor struct {
	lookup func(string) (string, bool)
	strict bool // Java: setEnableUndefinedVariableException
}

// replace is StringSubstitutor.replace(String). Java returns the source itself when nothing
// changed, which only saves a copy.
func (s *substitutor) replace(src string) (string, error) {
	buf := []byte(src)
	var prior []string
	if _, err := s.substitute(&buf, 0, len(buf), &prior); err != nil {
		return "", err
	}
	return string(buf), nil
}

// substitute is commons-text's private StringSubstitutor.substitute(builder, offset, length,
// priorVariables), with substitutionInVariables and preserveEscapes false and substitution in
// values on. Positions are byte offsets: every marker is ASCII, so they fall where Java's char
// offsets do. It returns by how many bytes the range grew (Java's altered flag only serves
// replace, so it is left out). prior is the cycle stack: its first entry is the text of the
// top-level call, set at its first variable.
//
// Java: StringSubstitutor.substitute
func (s *substitutor) substitute(buf *[]byte, offset, length int, prior *[]string) (int, error) {
	lengthChange := 0
	bufEnd := offset + length
	pos := offset
	escPos := -1
outer:
	for pos < bufEnd {
		if !hasAt(*buf, pos, bufEnd, varPrefix) {
			pos++
			continue
		}
		if pos > offset && (*buf)[pos-1] == varEscape {
			escPos = pos - 1 // deleted if the variable turns out complete
		}
		startPos := pos
		pos += len(varPrefix)
		for pos < bufEnd {
			if !hasAt(*buf, pos, bufEnd, varSuffix) {
				pos++
				continue
			}
			if escPos >= 0 {
				*buf = slices.Delete(*buf, escPos, escPos+1)
				escPos = -1
				lengthChange--
				bufEnd--
				pos = startPos + 1
				continue outer
			}
			nameExpr := string((*buf)[startPos+len(varPrefix) : pos])
			pos += len(varSuffix)
			change, err := s.resolve(buf, offset, length, startPos, pos, nameExpr, prior)
			if err != nil {
				return 0, err
			}
			pos += change
			bufEnd += change
			lengthChange += change
			break
		}
	}
	return lengthChange, nil
}

// resolve is the part of StringSubstitutor.substitute that resolves the variable written as
// buf[startPos:endPos], whose text between the markers is nameExpr, inside the top-level range
// (offset, length): the cycle check, the lookup, the default, the replacement and its own
// substitution, or the strict error. It returns by how many bytes the buffer grew.
func (s *substitutor) resolve(buf *[]byte, offset, length, startPos, endPos int, nameExpr string,
	prior *[]string,
) (int, error) {
	name, def, hasDef := splitDefault(nameExpr)
	if *prior == nil {
		*prior = []string{midString(*buf, offset, length)}
	}
	if slices.Contains(*prior, name) {
		return 0, cycleError(*prior)
	}
	*prior = append(*prior, name)

	value, ok := s.lookup(name)
	if !ok {
		value, ok = def, hasDef
	}
	if !ok {
		if s.strict {
			return 0, &SubstitutionError{
				Name: name,
				msg:  "Cannot resolve variable '" + name + "' (enableSubstitutionInVariables=false).",
			}
		}
		*prior = (*prior)[:len(*prior)-1]
		return 0, nil
	}
	*buf = slices.Replace(*buf, startPos, endPos, []byte(value)...)
	inner, err := s.substitute(buf, startPos, len(value), prior)
	if err != nil {
		return 0, err
	}
	*prior = (*prior)[:len(*prior)-1]
	return inner + len(value) - (endPos - startPos), nil
}

// hasAt reports whether marker starts at pos and ends by end.
func hasAt(buf []byte, pos, end int, marker string) bool {
	return pos+len(marker) <= end && string(buf[pos:pos+len(marker)]) == marker
}

// splitDefault splits "NAME:-default" at the first ":-", unless "${" comes first.
func splitDefault(expr string) (name, def string, hasDef bool) {
	for i := range len(expr) {
		if strings.HasPrefix(expr[i:], varPrefix) {
			break
		}
		if strings.HasPrefix(expr[i:], valueDelimiter) {
			return expr[:i], expr[i+len(valueDelimiter):], true
		}
	}
	return expr, "", false
}

// midString is TextStringBuilder.midString: length bytes from index, cut at the end of buf.
func midString(buf []byte, index, length int) string {
	return string(buf[index:min(index+length, len(buf))])
}

// cycleError is checkCyclicSubstitution's message without the text: the names on the stack.
//
// Deviation (CFG-02, spec anti-goal): Java prints the text being substituted, which can hold substituted secrets.
// Java's message is "Infinite loop in property interpolation of <text>: A->B"; this one drops
// " of <text>". In the second pass that text is the first pass's output, values included.
func cycleError(prior []string) error {
	return errors.New("Infinite loop in property interpolation: " + strings.Join(prior[1:], "->"))
}

// DecodeSource decodes a configuration file's bytes as Java's new String(bytes, UTF_8) does
// (JDK 17 String.decodeUTF8_UTF16 with replacement), as Dropwizard's SubstitutingSourceProvider
// does before substituting. Valid UTF-8, a BOM included, comes back unchanged; each malformed
// sequence becomes one U+FFFD, where a sequence is cut as Java cuts it, which is not always as
// Go's utf8 package does (an encoded surrogate is one sequence of three bytes, for example), and
// an incomplete sequence at the very end becomes a single U+FFFD.
func DecodeSource(src []byte) string {
	var out strings.Builder
	out.Grow(len(src))
	for sp := 0; sp < len(src); {
		n, valid, last := javaUTF8Step(src, sp)
		if valid {
			out.Write(src[sp : sp+n])
		} else {
			out.WriteString("\uFFFD")
		}
		if last {
			break
		}
		sp += n
	}
	return out.String()
}

// javaUTF8Step is one turn of Java's decoding loop at src[sp]: the sequence's length in bytes,
// whether it is valid (copied as it is) or malformed (one U+FFFD), and whether Java stops there,
// dropping what is left, which it does only for an incomplete sequence at the end.
func javaUTF8Step(src []byte, sp int) (n int, valid, last bool) {
	b1 := src[sp]
	switch {
	case b1 < 0x80:
		return 1, true, false
	case b1>>5 == 0x6 && b1&0x1e != 0: // C2-DF
		if sp+1 < len(src) {
			if notContinuation(src[sp+1]) {
				return 1, false, false
			}
			return 2, true, false
		}
		return 1, false, true
	case b1>>4 == 0xe: // E0-EF
		return javaUTF8Step3(src, sp)
	case b1>>3 == 0x1e: // F0-F7
		return javaUTF8Step4(src, sp)
	default:
		return 1, false, false
	}
}

// javaUTF8Step3 is javaUTF8Step for a lead byte E0-EF.
func javaUTF8Step3(src []byte, sp int) (n int, valid, last bool) {
	b1 := src[sp]
	if sp+2 < len(src) {
		b2, b3 := src[sp+1], src[sp+2]
		switch {
		case isMalformed3_2(b1, b2):
			return 1, false, false
		case notContinuation(b3):
			return 2, false, false
		case b1 == 0xed && b2 >= 0xa0: // an encoded surrogate
			return 3, false, false
		default:
			return 3, true, false
		}
	}
	if sp+1 < len(src) && isMalformed3_2(b1, src[sp+1]) {
		return 1, false, false
	}
	return 1, false, true
}

// javaUTF8Step4 is javaUTF8Step for a lead byte F0-F7.
func javaUTF8Step4(src []byte, sp int) (n int, valid, last bool) {
	b1 := src[sp]
	if sp+3 < len(src) {
		b2, b3, b4 := src[sp+1], src[sp+2], src[sp+3]
		if notContinuation(b2) || notContinuation(b3) || notContinuation(b4) || !isSupplementary(b1, b2) {
			return malformed4(b1, b2, b3), false, false
		}
		return 4, true, false
	}
	if b1 > 0xf4 || sp+1 < len(src) && isMalformed4_2(b1, src[sp+1]) {
		return 1, false, false
	}
	// Java steps over the second byte, then goes on only if the third is not a continuation.
	if sp+2 < len(src) && notContinuation(src[sp+2]) {
		return 2, false, false
	}
	return 1, false, true
}

func notContinuation(b byte) bool { return b&0xc0 != 0x80 }

// isMalformed3_2 is Java's check of the first two bytes of a three-byte sequence.
func isMalformed3_2(b1, b2 byte) bool {
	return b1 == 0xe0 && b2&0xe0 == 0x80 || notContinuation(b2)
}

// isMalformed4_2 is Java's check of the first two bytes of a four-byte sequence.
func isMalformed4_2(b1, b2 byte) bool {
	return b1 == 0xf0 && (b2 < 0x90 || b2 > 0xbf) ||
		b1 == 0xf4 && b2&0xf0 != 0x80 ||
		notContinuation(b2)
}

// isSupplementary reports whether a four-byte sequence of continuation bytes decodes to
// U+10000..U+10FFFF (Java's shortest-form and range check).
func isSupplementary(b1, b2 byte) bool {
	cp := rune(b1&0x07)<<18 | rune(b2&0x3f)<<12
	return cp >= 0x10000 && cp <= 0x10ffff
}

// malformed4 is Java's length of a malformed four-byte sequence: 1, 2 or 3 bytes.
func malformed4(b1, b2, b3 byte) int {
	if b1 > 0xf4 || isMalformed4_2(b1, b2) {
		return 1
	}
	if notContinuation(b3) {
		return 2
	}
	return 3
}

package logging

import (
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// abbreviate is %logger{target}: 0 is logback's ClassNameOnlyAbbreviator (the part after the
// last dot), a positive target its TargetLengthBasedClassNameAbbreviator. Lengths count UTF-16
// code units, as Java's String.length() does.
func abbreviate(name string, target int) string {
	if target == 0 {
		if i := strings.LastIndexByte(name, '.'); i >= 0 {
			return name[i+1:]
		}
		return name
	}
	// TargetLengthBasedClassNameAbbreviator.abbreviate, line by line, over UTF-16 code units.
	s := toUTF16(name)
	inLen := len(s)
	if inLen < target {
		return name
	}
	rightMostDot := -1
	for i := inLen - 1; i >= 0; i-- {
		if s[i] == '.' {
			rightMostDot = i
			break
		}
	}
	if rightMostDot == -1 {
		return name
	}
	lastSegmentLength := inLen - rightMostDot // including the dot
	leftSegmentsTargetLen := max(target-lastSegmentLength, 0)
	leftSegmentsLen := inLen - lastSegmentLength
	maxPossibleTrim := leftSegmentsLen - leftSegmentsTargetLen
	buf := make([]uint16, 0, inLen)
	trimmed := 0
	inDotState := true
	i := 0
	for ; i < rightMostDot; i++ {
		c := s[i]
		if c == '.' {
			if trimmed >= maxPossibleTrim {
				break
			}
			buf = append(buf, c)
			inDotState = true
		} else if inDotState {
			buf = append(buf, c)
			inDotState = false
		} else {
			trimmed++
		}
	}
	return fromUTF16(append(buf, s[i:]...))
}

// utf16Len is Java's String.length() of s: a rune outside the BMP counts two, an invalid byte
// (which Go keeps and Java cannot hold) one.
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		if r >= 0x10000 {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// toUTF16 is s as Java holds it; an invalid byte becomes U+FFFD.
func toUTF16(s string) []uint16 {
	return utf16.Encode([]rune(s))
}

// fromUTF16 is String.getBytes(UTF_8) of u: a surrogate without its pair becomes '?', as Java's
// encoder writes it.
func fromUTF16(u []uint16) string {
	var b strings.Builder
	for i := 0; i < len(u); i++ {
		c := rune(u[i])
		switch {
		case utf16.IsSurrogate(c) && c < 0xDC00 && i+1 < len(u) && u[i+1] >= 0xDC00 && u[i+1] <= 0xDFFF:
			b.WriteRune(utf16.DecodeRune(c, rune(u[i+1])))
			i++
		case utf16.IsSurrogate(c):
			b.WriteByte('?')
		default:
			b.WriteRune(c)
		}
	}
	return b.String()
}

// truncate keeps max UTF-16 code units of s: the right end when left is true (logback's
// default, %.max), the left end otherwise (%.-max).
func truncate(s string, max int, left bool) string {
	if utf8.ValidString(s) && len(s) == utf16Len(s) { // ASCII: one unit per byte
		if left {
			return s[len(s)-max:]
		}
		return s[:max]
	}
	u := toUTF16(s)
	if left {
		return fromUTF16(u[len(u)-max:])
	}
	return fromUTF16(u[:max])
}

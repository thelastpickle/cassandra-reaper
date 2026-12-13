package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// Java field / member                              | Go field / member     | Notes
// JsonParseUtils.writeTokenRangesTxt(List)         | WriteTokenRangesTxt   | Hand-built text, byte-identical to Jackson: [{"start":S,"end":E},...]. Tokens are written as bare JSON integers with big.Int.String(), so values beyond int64 (RandomPartitioner) are exact. nil and empty both give "[]".
// JsonParseUtils.parseRingRangeList(Optional)      | ParseRingRangeList    | Takes a plain string. The SQL NULL column (Java Optional.empty()) belongs to the caller (RGO-10 DAO).
// Jackson property order (start, end)              | WriteTokenRangesTxt   | Fixed in the output format.
// RingRange.isWrapping() with @JsonIgnore          | (none)                | Never written; "wrapping" in input is an unknown property and is rejected, as in Java (the class-level ignoreUnknown does not reach the builder).
// Token as JSON number or JSON string              | ParseRingRangeList    | Both go through ParseRingRange (base 10). Missing, null, fraction, exponent and non-numeric tokens are rejected. Tokens are never decoded through float64/int64.
// "null" input -> null                             | ParseRingRangeList    | Returns (nil, nil). "[]" also returns (nil, nil).
// empty input -> MismatchedInputException          | ParseRingRangeList    | Returns an error.
// Trailing content after first value               | ParseRingRangeList    | Ignored, like Jackson's default.
// Property names are case-sensitive in Jackson     | ParseRingRangeList    | KNOWN DIFFERENCE: encoding/json matches field names case-insensitively, so "START" is accepted in Go but rejected by Java. Not worked around.
// parseReplicas / writeReplicas                    | (not ported)          | The SQLite DAO uses SqliteHelper.toJson for replicas; belongs to RGO-10.
// Logging of parse errors (LOG.error + rethrow)    | returned error        | Errors are wrapped with the prefix "parse token ranges: ".

// WriteTokenRangesTxt serialises ranges in the format Java wrote to the
// repair_segment.token_ranges column.
func WriteTokenRangesTxt(ranges []RingRange) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, r := range ranges {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"start":`)
		b.WriteString(r.Start.String())
		b.WriteString(`,"end":`)
		b.WriteString(r.End.String())
		b.WriteByte('}')
	}
	b.WriteByte(']')
	return b.String()
}

type rawRingRange struct {
	Start json.RawMessage `json:"start"`
	End   json.RawMessage `json:"end"`
}

// tokenText returns the text of a JSON integer literal or JSON string token.
func tokenText(raw json.RawMessage) (string, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return "", fmt.Errorf("missing token")
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", err
		}
		return s, nil
	}
	return string(raw), nil
}

// ParseRingRangeList parses the token_ranges column text. "null" and "[]"
// give (nil, nil); anything malformed is an error.
func ParseRingRangeList(text string) ([]RingRange, error) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.DisallowUnknownFields()
	var raw []rawRingRange
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("parse token ranges: %w", err)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]RingRange, 0, len(raw))
	for _, rr := range raw {
		s, err := tokenText(rr.Start)
		if err != nil {
			return nil, fmt.Errorf("parse token ranges: start: %w", err)
		}
		e, err := tokenText(rr.End)
		if err != nil {
			return nil, fmt.Errorf("parse token ranges: end: %w", err)
		}
		r, err := ParseRingRange(s, e)
		if err != nil {
			return nil, fmt.Errorf("parse token ranges: %w", err)
		}
		out = append(out, r)
	}
	return out, nil
}

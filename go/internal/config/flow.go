package config

import (
	"errors"
	"fmt"
	"strings"
)

// FlowEntry is one key/value pair of a YAML flow map, in source order.
type FlowEntry struct{ Key, Value string }

// ParseFlowList reads a one-level YAML flow sequence such as `[ks1, ks2]` or `["a","b"]`.
// "[]" gives an empty, non-nil slice. A value that is not a flow sequence is an error:
// Dropwizard's mapper does not accept a single value as an array.
func ParseFlowList(s string) ([]string, error) {
	items, err := flowItems(s, '[', ']')
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		v, err := flowScalar(it)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// ParseFlowMap reads a one-level YAML flow mapping such as `{a.b: DEBUG, "c": INFO}`.
// "{}" gives an empty, non-nil slice. A value that is itself a flow collection is kept as
// its raw text.
func ParseFlowMap(s string) ([]FlowEntry, error) {
	items, err := flowItems(s, '{', '}')
	if err != nil {
		return nil, err
	}
	out := make([]FlowEntry, 0, len(items))
	for _, it := range items {
		k, v, err := splitFlowEntry(it)
		if err != nil {
			return nil, err
		}
		key, err := flowScalar(k)
		if err != nil {
			return nil, err
		}
		val := strings.TrimSpace(v)
		if !strings.HasPrefix(val, "{") && !strings.HasPrefix(val, "[") {
			if val, err = flowScalar(val); err != nil {
				return nil, err
			}
		}
		out = append(out, FlowEntry{Key: key, Value: val})
	}
	return out, nil
}

// flowItems checks that s is one flow collection delimited by open/close and splits its
// content on top-level commas. A trailing comma is allowed, as in YAML.
func flowItems(s string, open, close byte) ([]string, error) {
	t := strings.TrimSpace(s)
	if len(t) < 2 || t[0] != open {
		return nil, fmt.Errorf("invalid flow collection %q: must start with %q", s, open)
	}
	end, err := scanFlow(t, 0)
	if err != nil {
		return nil, fmt.Errorf("invalid flow collection %q: %w", s, err)
	}
	if t[end] != close {
		return nil, fmt.Errorf("invalid flow collection %q: mismatched brackets", s)
	}
	if end != len(t)-1 {
		return nil, fmt.Errorf("invalid flow collection %q: text after closing %q", s, close)
	}
	var items []string
	inner := t[1:end]
	start := 0
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '\'', '"':
			j, err := skipQuoted(inner, i)
			if err != nil {
				return nil, fmt.Errorf("invalid flow collection %q: %w", s, err)
			}
			i = j
		case '[', '{':
			j, err := scanFlow(inner, i)
			if err != nil {
				return nil, fmt.Errorf("invalid flow collection %q: %w", s, err)
			}
			i = j
		case ',':
			items = append(items, inner[start:i])
			start = i + 1
		}
	}
	if last := inner[start:]; strings.TrimSpace(last) != "" {
		items = append(items, last) // a trailing comma leaves an empty tail, which YAML allows
	}
	for _, it := range items {
		if strings.TrimSpace(it) == "" {
			return nil, fmt.Errorf("invalid flow collection %q: empty entry", s)
		}
	}
	return items, nil
}

// scanFlow returns the index of the bracket closing the one at s[i].
func scanFlow(s string, i int) (int, error) {
	depth := 0
	for ; i < len(s); i++ {
		switch s[i] {
		case '\'', '"':
			j, err := skipQuoted(s, i)
			if err != nil {
				return 0, err
			}
			i = j
		case '[', '{':
			depth++
		case ']', '}':
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return 0, errors.New("unbalanced brackets")
}

// skipQuoted returns the index of the quote closing the one at s[i].
func skipQuoted(s string, i int) (int, error) {
	q := s[i]
	for j := i + 1; j < len(s); j++ {
		switch {
		case q == '"' && s[j] == '\\':
			j++
		case s[j] == q && q == '\'' && j+1 < len(s) && s[j+1] == '\'':
			j++
		case s[j] == q:
			return j, nil
		}
	}
	return 0, errors.New("unterminated quoted scalar")
}

// splitFlowEntry splits "key: value" at the first top-level ": " (or a trailing ":").
func splitFlowEntry(it string) (string, string, error) {
	for i := 0; i < len(it); i++ {
		switch it[i] {
		case '\'', '"':
			j, err := skipQuoted(it, i)
			if err != nil {
				return "", "", err
			}
			i = j
		case ':':
			if i+1 == len(it) || it[i+1] == ' ' || it[i+1] == '\t' {
				return it[:i], it[i+1:], nil
			}
		}
	}
	return "", "", fmt.Errorf("invalid flow map entry %q: missing \": \"", strings.TrimSpace(it))
}

// flowScalar trims a plain scalar or unquotes a quoted one.
func flowScalar(raw string) (string, error) {
	t := strings.TrimSpace(raw)
	if t == "" || (t[0] != '\'' && t[0] != '"') {
		return t, nil
	}
	end, err := skipQuoted(t, 0)
	if err != nil {
		return "", fmt.Errorf("invalid scalar %q: %w", t, err)
	}
	if end != len(t)-1 {
		return "", fmt.Errorf("invalid scalar %q: text after closing quote", t)
	}
	body := t[1:end]
	if t[0] == '\'' {
		return strings.ReplaceAll(body, "''", "'"), nil
	}
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c != '\\' {
			b.WriteByte(c)
			continue
		}
		i++
		switch body[i] {
		case '"', '\\', '/':
			b.WriteByte(body[i])
		case 'n':
			b.WriteByte('\n')
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		case '0':
			b.WriteByte(0)
		default:
			return "", fmt.Errorf("invalid scalar %q: unsupported escape \\%c", t, body[i])
		}
	}
	return b.String(), nil
}

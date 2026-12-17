package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
)

// viewMaskedKeys are the keys of internal/api/view whose values differ between two servers by
// nature: times (ISO strings, or epoch millis for segments), the duration and ETA of a run,
// the last event, and token ranges (a unit test checks they still exist in the views).
var viewMaskedKeys = []string{
	// RepairRunStatus / RepairScheduleStatus
	"creation_time", "start_time", "end_time", "pause_time", "current_time",
	"estimated_time_of_arrival", "next_activation", "duration", "last_event",
	// RepairSegment
	"startTime", "endTime", "baseRange", "tokenRanges",
}

// DefaultMaskedKeys are replaced by "<masked>" wherever they appear, whatever their value: the
// view keys above and the JWT of POST /login.
var DefaultMaskedKeys = append([]string{"token"}, viewMaskedKeys...)

// DefaultUnorderedKeys hold set-valued arrays: Java writes them in hash order, Go sorted
// (RGO-37), or Java's order changes between requests (errors, RGO-40).
var DefaultUnorderedKeys = []string{
	"column_families", "nodes", "datacenters", "blacklisted_tables", "seed_hosts",
	"endpointNames", "errors",
}

const (
	uuidPlaceholder = "<uuid>"
	timePlaceholder = "<time>"
	maskPlaceholder = "<masked>"
)

var (
	uuidRE = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	// ISO-8601 date-time as Joda (Java) and Go write it: seconds and fraction optional, Z or an
	// offset (with or without colon) or none.
	timeRE = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)?$`)
)

// MaskUUIDs replaces every UUID in s with <uuid>.
func MaskUUIDs(s string) string { return uuidRE.ReplaceAllString(s, uuidPlaceholder) }

func toSet(lists ...[]string) map[string]bool {
	m := map[string]bool{}
	for _, l := range lists {
		for _, k := range l {
			m[k] = true
		}
	}
	return m
}

type normalizer struct {
	masked, unordered, ignored map[string]bool
}

// NormalizeJSON parses body and returns a tree in which UUIDs, times and masked keys are
// replaced by placeholders, numbers have one canonical spelling, ignored keys are gone and
// unordered arrays are sorted. It fails if body is not one JSON value.
func NormalizeJSON(body []byte, opts CompareOpts) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid JSON: data after the top-level value")
	}
	masked := toSet(DefaultMaskedKeys)
	for _, k := range opts.UnmaskKeys {
		delete(masked, k)
	}
	for _, k := range opts.MaskKeys {
		masked[k] = true
	}
	n := normalizer{
		masked:    masked,
		unordered: toSet(DefaultUnorderedKeys, opts.UnorderedKeys),
		ignored:   toSet(opts.IgnoreKeys),
	}
	v = n.value(v)
	if arr, ok := v.([]any); ok && opts.UnorderedRoot {
		sortCanonical(arr)
	}
	return v, nil
}

func (n normalizer) value(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			switch {
			case n.ignored[k]:
				delete(t, k)
			case n.masked[k]:
				t[k] = maskPlaceholder
			default:
				e = n.value(e)
				if arr, ok := e.([]any); ok && n.unordered[k] {
					sortCanonical(arr)
				}
				t[k] = e
			}
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = n.value(e)
		}
		return t
	case string:
		if timeRE.MatchString(t) {
			return timePlaceholder
		}
		return MaskUUIDs(t)
	case json.Number:
		return canonicalNumber(t)
	default:
		return v
	}
}

// canonicalNumber spells a number by value, so 3, 3.0 and 3e0 are the same.
func canonicalNumber(n json.Number) json.Number {
	f, _, err := big.ParseFloat(string(n), 10, 512, big.ToNearestEven)
	if err != nil {
		return n
	}
	return json.Number(f.Text('g', -1))
}

func sortCanonical(arr []any) {
	keys := make(map[int]string, len(arr))
	idx := make([]int, len(arr))
	for i := range arr {
		idx[i] = i
		keys[i] = Canonical(arr[i])
	}
	sort.SliceStable(idx, func(a, b int) bool { return keys[idx[a]] < keys[idx[b]] })
	sorted := make([]any, len(arr))
	for i, j := range idx {
		sorted[i] = arr[j]
	}
	copy(arr, sorted)
}

// Canonical renders a normalised tree as indented JSON with sorted keys and no HTML escaping.
func Canonical(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return fmt.Sprintf("<unencodable: %v>", err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func isJSON(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}

// setHeaders hold comma-separated lists compared as sets.
var setHeaders = map[string]bool{
	"Allow":                         true,
	"Access-Control-Allow-Methods":  true,
	"Access-Control-Allow-Headers":  true,
	"Access-Control-Expose-Headers": true,
}

// NormalizeHeaders returns the compared headers of h: Content-Type (lower-cased, no spaces),
// Location (path and query, UUIDs masked), Allow and every Access-Control-* header, plus extra.
// Several values of one header are joined with commas; the list headers are sorted.
func NormalizeHeaders(h http.Header, extra []string) map[string]string {
	want := map[string]bool{"Content-Type": true, "Location": true, "Allow": true}
	for _, e := range extra {
		want[http.CanonicalHeaderKey(e)] = true
	}
	out := map[string]string{}
	for name, vals := range h {
		name = http.CanonicalHeaderKey(name)
		if !want[name] && !strings.HasPrefix(name, "Access-Control-") {
			continue
		}
		v := strings.Join(vals, ",")
		switch {
		case name == "Content-Type":
			v = strings.ToLower(strings.ReplaceAll(v, " ", ""))
		case name == "Location":
			if u, err := url.Parse(v); err == nil {
				v = u.RequestURI()
			}
			v = MaskUUIDs(v)
		case setHeaders[name]:
			parts := strings.Split(v, ",")
			for i := range parts {
				parts[i] = strings.TrimSpace(parts[i])
			}
			sort.Strings(parts)
			v = strings.Join(parts, ",")
		}
		out[name] = v
	}
	return out
}

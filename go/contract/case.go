package contract

import "net/url"

// Request is one HTTP call. Path, Query values, Form values and JSON string values may hold
// {{name}} placeholders, replaced per server with values captured earlier (see Capture).
type Request struct {
	Method string // default GET
	Path   string // e.g. /cluster/{{cluster}}
	Query  url.Values
	// Form, when set, is sent as application/x-www-form-urlencoded.
	Form url.Values
	// JSON, when set (and Form is not), is marshalled and sent as application/json.
	JSON any
	// Header adds or overrides request headers (Authorization and Origin are set by the runner).
	Header map[string]string
	// NoAuth sends no Authorization header.
	NoAuth bool
	// Capture stores values of this server's JSON response: variable name → dotted path
	// ("id", "0.id", "nodes.2"). The response must be 2xx.
	Capture map[string]string
}

// Case is one contract check: Setup runs against each server first (only capture and status
// < 400 are checked), then Request runs against both and the answers are compared.
type Case struct {
	Name    string
	Setup   []Request
	Request Request
	Compare CompareOpts
}

// TextMode says how a non-JSON body is compared.
type TextMode int

const (
	// TextExact compares the bodies byte for byte.
	TextExact TextMode = iota
	// TextMaskUUIDs replaces UUIDs with <uuid> before comparing.
	TextMaskUUIDs
)

// CompareOpts tunes how one case compares the two responses.
type CompareOpts struct {
	// StatusOnly compares the status code and nothing else.
	StatusOnly bool
	// Headers lists headers to compare in addition to the default ones (see NormalizeHeaders).
	Headers []string
	// UnorderedKeys are object keys whose array values are compared as sets, in addition to
	// DefaultUnorderedKeys.
	UnorderedKeys []string
	// UnorderedRoot compares a root array as a set.
	UnorderedRoot bool
	// IgnoreKeys are deleted wherever they appear before comparing.
	IgnoreKeys []string
	// MaskKeys are replaced by "<masked>" wherever they appear, in addition to DefaultMaskedKeys.
	MaskKeys []string
	// Text is the comparison of non-JSON bodies.
	Text TextMode
	// ExpectDifferent, when set, checks Go's answer against an expectation and only records
	// Java's.
	ExpectDifferent *Different
}

// Different is a recorded, intended difference between Java and Go.
type Different struct {
	Reason string // e.g. "dropped: snapshots"
	Go     Expect
}

// Expect is what the Go server must answer. A zero Status is not checked; an empty Body is not
// checked, otherwise it is compared after the same normalisation as a Java body.
type Expect struct {
	Status int
	Body   string
}

// DroppedEndpoints are the path prefixes of Java features the Go server does not serve
// (RGO-42): Go answers 404 where Java answers.
var DroppedEndpoints = []string{
	"/snapshot", "/diag_event", "/node/tpstats", "/node/dropped",
	"/node/clientRequestLatencies", "/node/compactions",
}

// Dropped returns the expectation for a call to a dropped endpoint: 404 from Go.
func Dropped(reason string) *Different {
	return &Different{Reason: "dropped: " + reason, Go: Expect{Status: 404}}
}

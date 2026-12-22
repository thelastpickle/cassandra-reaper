package view

import (
	"math"
	"testing"
)

// Boundary cases for mutants that survived the ported tests.

func TestJavaMathRound_tiesAndLimit(t *testing.T) {
	if got := javaMathRound(2.5); got != 3 {
		t.Errorf("round(2.5) = %d, want 3", got)
	}
	if got := javaMathRound(-2.5); got != -2 {
		t.Errorf("round(-2.5) = %d, want -2 (Java rounds ties up)", got)
	}
	if got := javaMathRound(math.Exp2(63)); got != math.MaxInt64 {
		t.Errorf("round(2^63) = %d, want MaxInt64", got)
	}
}

func TestAppendJacksonString_loneContinuationByte(t *testing.T) {
	if got := string(appendJacksonString(nil, "\x80")); got != "\"�\"" {
		t.Errorf("got %q", got)
	}
}

func TestProcessEndpointStates_statusStartingWithComma(t *testing.T) {
	info := processEndpointStates("127.0.0.1", []map[string]string{
		{"ENDPOINT_IP": "127.0.0.1", "IS_ALIVE": "true", "STATUS": ",123"},
	})
	var states []EndpointState
	for _, racks := range info.Endpoints {
		for _, ss := range racks {
			states = append(states, ss...)
		}
	}
	if len(states) != 1 {
		t.Fatalf("%d endpoints, want 1", len(states))
	}
	if states[0].Status != " - UP" {
		t.Errorf("status = %q, want %q", states[0].Status, " - UP")
	}
}

func TestParseJavaDouble_malformedAndOutOfRange(t *testing.T) {
	if _, err := parseJavaDouble("abc"); err == nil {
		t.Error("abc accepted")
	}
	if got, err := parseJavaDouble("1e400"); err != nil || !math.IsInf(got, 1) {
		t.Errorf("1e400 = %v, %v; want +Inf, nil", got, err)
	}
}

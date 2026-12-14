package config

import "testing"

func TestParseScalars(t *testing.T) {
	bools := map[string]bool{"true": true, "TRUE": true, "False": false, " false ": false}
	for in, want := range bools {
		got, err := parseBool(in)
		if err != nil || got != want {
			t.Errorf("parseBool(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"yes", "1", "", "on"} {
		if _, err := parseBool(in); err == nil {
			t.Errorf("parseBool(%q): want error", in)
		}
	}

	ints := map[string]int{"64": 64, " 64 ": 64, "-1": -1, "0": 0}
	for in, want := range ints {
		got, err := parseInt(in)
		if err != nil || got != want {
			t.Errorf("parseInt(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"0x10", "1.5", "1_000", "", "abc"} {
		if _, err := parseInt(in); err == nil {
			t.Errorf("parseInt(%q): want error", in)
		}
	}

	floats := map[string]float64{"0.9": 0.9, "1": 1, "1e-1": 0.1, " 0.5 ": 0.5}
	for in, want := range floats {
		got, err := parseFloat(in)
		if err != nil || got != want {
			t.Errorf("parseFloat(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"abc", "", "NaN", "Inf", "0x1p-2", "1_0"} {
		if _, err := parseFloat(in); err == nil {
			t.Errorf("parseFloat(%q): want error", in)
		}
	}
}

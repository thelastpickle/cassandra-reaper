package yamldoc

import "testing"

func TestParseScalars(t *testing.T) {
	bools := map[string]bool{"true": true, "TRUE": true, "False": false, " false ": false}
	for in, want := range bools {
		got, err := ParseBool(in)
		if err != nil || got != want {
			t.Errorf("ParseBool(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"yes", "1", "", "on"} {
		if _, err := ParseBool(in); err == nil {
			t.Errorf("ParseBool(%q): want error", in)
		}
	}

	ints := map[string]int{"64": 64, " 64 ": 64, "-1": -1, "0": 0}
	for in, want := range ints {
		got, err := ParseInt(in)
		if err != nil || got != want {
			t.Errorf("ParseInt(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"0x10", "1.5", "1_000", "", "abc"} {
		if _, err := ParseInt(in); err == nil {
			t.Errorf("ParseInt(%q): want error", in)
		}
	}

	floats := map[string]float64{"0.9": 0.9, "1": 1, "1e-1": 0.1, " 0.5 ": 0.5}
	for in, want := range floats {
		got, err := ParseFloat(in)
		if err != nil || got != want {
			t.Errorf("ParseFloat(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"abc", "", "NaN", "Inf", "0x1p-2", "1_0"} {
		if _, err := ParseFloat(in); err == nil {
			t.Errorf("ParseFloat(%q): want error", in)
		}
	}
}

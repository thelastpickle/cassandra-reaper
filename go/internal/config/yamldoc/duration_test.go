package yamldoc

import (
	"testing"
	"time"
)

func TestParseISODuration(t *testing.T) {
	ok := []struct {
		in   string
		want time.Duration
	}{
		{"PT15S", 15 * time.Second},
		{"PT10M", 10 * time.Minute},
		{"PT1H", time.Hour},
		{"P1D", 24 * time.Hour},
		{"P1DT2H", 26 * time.Hour},
		{"PT0.5S", 500 * time.Millisecond},
		{"PT1.000000001S", time.Second + time.Nanosecond},
		{"PT1,5S", 1500 * time.Millisecond},
		{"PT-0.5S", -500 * time.Millisecond},
		{"PT-1.5S", -1500 * time.Millisecond},
		{"-PT1H", -time.Hour},
		{"+PT1H", time.Hour},
		{"pt15s", 15 * time.Second},
		{"PT1H-30M", 30 * time.Minute},
		{"-P1DT-1H", -23 * time.Hour},
		{"PT0S", 0},
	}
	for _, c := range ok {
		got, err := ParseISODuration(c.in)
		if err != nil {
			t.Errorf("ParseISODuration(%q): unexpected error %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("ParseISODuration(%q) = %v, want %v", c.in, got, c.want)
		}
	}
	for _, in := range []string{"", "PT", "P", "P1W", "P1M", "P1Y", "15s", "PT1.5H", "PT9999999999H", "PT1.0000000001S", " PT1H", "P1DT", "PT1S1M"} {
		if got, err := ParseISODuration(in); err == nil {
			t.Errorf("ParseISODuration(%q) = %v, want error", in, got)
		}
	}
}

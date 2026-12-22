package yamldoc

import "testing"

// errText is the text of err, or "" for nil, so that two results can be compared by error text.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// FuzzParseISODuration checks that ParseISODuration never panics on the configured duration text
// and that the same input gives the same value and the same error text twice.
func FuzzParseISODuration(f *testing.F) {
	for _, s := range []string{
		"PT15S", "PT10M", "PT1H", "P1D", "P1DT2H", "PT0.5S", "PT1.000000001S", "PT1,5S", "PT-0.5S",
		"-PT1H", "+PT1H", "pt15s", "PT1H-30M", "-P1DT-1H", "PT0S",
		"", "PT", "P", "P1W", "P1M", "P1Y", "15s", "PT1.5H", "PT9999999999H", "PT1.0000000001S",
		" PT1H", "P1DT", "PT1S1M",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d1, err1 := ParseISODuration(s)
		d2, err2 := ParseISODuration(s)
		if d1 != d2 || errText(err1) != errText(err2) {
			t.Fatalf("ParseISODuration(%q) = (%v, %v) then (%v, %v)", s, d1, err1, d2, err2)
		}
	})
}

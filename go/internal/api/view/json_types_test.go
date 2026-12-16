package view

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// golden reads testdata/javaviews/<name>.json, written by ViewGoldenFixture.java.
func golden(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "javaviews", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Port of RepairRunStatusTest.testRoundIntensity: the Java inputs are float literals.
func TestRepairRunStatus_testRoundIntensity(t *testing.T) {
	for i := 0; i <= 10; i++ {
		in := float64(float32(float64(i) / 10))
		delta := 0.00001
		if i == 0 {
			delta = 0
		}
		if got := roundDoubleNicely(in); math.Abs(got-in) > delta {
			t.Errorf("roundDoubleNicely(%v) = %v", in, got)
		}
	}
}

// Port of RepairRunStatusTest.testDateTimeToIso8601.
func TestRepairRunStatus_testDateTimeToIso8601(t *testing.T) {
	dateTime := time.Date(2015, 2, 20, 15, 24, 45, 0, time.UTC)
	if got := dateTimeToIso8601(dateTime); got != "2015-02-20T15:24:45Z" {
		t.Errorf("dateTimeToIso8601 = %q", got)
	}
}

// The inputs of ViewGoldenFixture.DOUBLES, in order.
var fixtureDoubles = []float64{
	0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0, 0.12345678, 1.0e-5, 1.0e-4, 0.001, 0.0011, 100.0, 1.5,
	123456.789, 9999999.0, 1.0e7, 1.2345678e7, 1.0e21, -0.5, math.Copysign(0, -1), math.SmallestNonzeroFloat64, math.MaxFloat64,
}

// knownNotShortest are doubles whose Java 17 Double.toString is not the shortest representation.
// Go writes the shortest one: a documented deviation (none of them is a value the API produces;
// see intensities.json).
var knownNotShortest = map[float64]string{math.SmallestNonzeroFloat64: "4.9E-324"}

func TestJavaDoubleGoldenGoExtra(t *testing.T) {
	var g struct {
		Values, Rounded, Special []json.RawMessage
	}
	if err := json.Unmarshal(golden(t, "doubles"), &g); err != nil {
		t.Fatal(err)
	}
	if len(g.Values) != len(fixtureDoubles) || len(g.Rounded) != len(fixtureDoubles) {
		t.Fatalf("golden has %d/%d values, test has %d", len(g.Values), len(g.Rounded), len(fixtureDoubles))
	}
	for i, x := range fixtureDoubles {
		want := string(g.Values[i])
		if got := string(appendDouble(nil, x)); got != want {
			if knownNotShortest[x] == want {
				t.Logf("known deviation: %v is %s in Java 17, %s in Go", x, want, got)
			} else {
				t.Errorf("appendDouble(%v) = %s, want %s", x, got, want)
			}
		}
		if got, want := string(appendDouble(nil, roundDoubleNicely(x))), string(g.Rounded[i]); got != want {
			t.Errorf("appendDouble(roundDoubleNicely(%v)) = %s, want %s", x, got, want)
		}
	}
	for i, x := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got, want := string(appendDouble(nil, x)), string(g.Special[i]); got != want {
			t.Errorf("appendDouble(%v) = %s, want %s", x, got, want)
		}
	}
}

// Every intensity the API accepts: Java 17 writes them in their shortest form (the golden lists
// none that it does not), which is what Go writes.
func TestIntensitiesGoExtra(t *testing.T) {
	var g struct {
		Checked     int               `json:"checked"`
		NotShortest []json.RawMessage `json:"not_shortest"`
	}
	if err := json.Unmarshal(golden(t, "intensities"), &g); err != nil {
		t.Fatal(err)
	}
	if g.Checked != 10001 || len(g.NotShortest) != 0 {
		t.Fatalf("intensities golden: checked %d, not shortest %d", g.Checked, len(g.NotShortest))
	}
	for k := 0; k <= 10000; k++ {
		r := roundDoubleNicely(float64(k) / 10000)
		s := string(appendDouble(nil, r))
		back, err := strconv.ParseFloat(s, 64)
		if err != nil || back != r {
			t.Fatalf("intensity %d: %s does not parse back to %v", k, s, r)
		}
	}
}

func TestFormatDurationWordsGoExtra(t *testing.T) {
	var g [][2]json.RawMessage
	if err := json.Unmarshal(golden(t, "durations"), &g); err != nil {
		t.Fatal(err)
	}
	if len(g) == 0 {
		t.Fatal("empty durations golden")
	}
	for _, c := range g {
		ms, err := strconv.ParseInt(string(c[0]), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		var want string
		if err := json.Unmarshal(c[1], &want); err != nil {
			t.Fatal(err)
		}
		if got := formatDurationWords(ms); got != want {
			t.Errorf("formatDurationWords(%d) = %q, want %q", ms, got, want)
		}
	}
	// Review focus 3, and the negative clamp (Java throws IllegalArgumentException).
	for ms, want := range map[int64]string{
		0: "0 seconds", 59999: "59 seconds", 3600000: "1 hour 0 minutes 0 seconds",
		86401000: "1 day 0 hours 0 minutes 1 second", 11000: "11 seconds",
		1260000: "21 minutes 0 seconds", -5000: "0 seconds",
	} {
		if got := formatDurationWords(ms); got != want {
			t.Errorf("formatDurationWords(%d) = %q, want %q", ms, got, want)
		}
	}
}

func TestIsoTimeGoExtra(t *testing.T) {
	var unset isoTime
	if b, err := json.Marshal(unset); err != nil || string(b) != "null" {
		t.Errorf("unset isoTime = %s, %v", b, err)
	}
	if b, err := json.Marshal(newIsoTime(time.Time{})); err != nil || string(b) != "null" {
		t.Errorf("zero isoTime = %s, %v", b, err)
	}
	// Milliseconds are dropped; any zone is written in UTC.
	in := time.Date(2026, 12, 16, 11, 0, 0, 123e6, time.FixedZone("x", 3600))
	b, err := json.Marshal(newIsoTime(in))
	if err != nil || string(b) != `"2026-12-16T10:00:00Z"` {
		t.Fatalf("isoTime = %s, %v", b, err)
	}
	var back isoTime
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !back.set || !back.t.Equal(in.Truncate(time.Second)) {
		t.Errorf("round trip = %+v", back)
	}
	var null isoTime
	if err := json.Unmarshal([]byte("null"), &null); err != nil || null.set {
		t.Errorf("null round trip = %+v, %v", null, err)
	}
	if err := json.Unmarshal([]byte(`"yesterday"`), &null); err == nil {
		t.Error("bad date accepted")
	}
}

func TestAppendJacksonStringGoExtra(t *testing.T) {
	got := string(appendJacksonString(nil, "<b>&\"q\"\\ é \n\x01\x1f\x7f/\b\f\r\t\xff"))
	want := "\"<b>&\\\"q\\\"\\\\ é \\n\\u0001\\u001F\x7f/\\b\\f\\r\\t�\""
	if got != want {
		t.Errorf("appendJacksonString = %s, want %s", got, want)
	}
}

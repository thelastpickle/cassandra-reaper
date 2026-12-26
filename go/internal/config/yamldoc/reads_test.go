package yamldoc

import (
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"
)

// valueOf parses "v: <text>" and returns the node of v.
func valueOf(t *testing.T, text string) *Node {
	t.Helper()
	return mustParse(t, "v: "+text+"\n").Get("v")
}

// TestDWDuration follows io.dropwizard.util.Duration.parse (5.0.2): pattern (\d+)\s*(\S+), the
// whole text, units case-sensitive; toNanoseconds saturates.
func TestDWDuration(t *testing.T) {
	ok := map[string]time.Duration{
		"30s": 30 * time.Second, "30 seconds": 30 * time.Second, "1 minute": time.Minute, "1m": time.Minute,
		"2 days": 48 * time.Hour, "10 ns": 10, "5us": 5 * time.Microsecond, "5 microseconds": 5 * time.Microsecond,
		"7ms": 7 * time.Millisecond, "1 millisecond": time.Millisecond, "3 mins": 3 * time.Minute, "1 min": time.Minute,
		"2h": 2 * time.Hour, "1 hour": time.Hour, "3d": 72 * time.Hour, "1 day": 24 * time.Hour, "1 second": time.Second,
		"1 nanosecond": 1, "2 nanoseconds": 2, "1 microsecond": time.Microsecond, "4 milliseconds": 4 * time.Millisecond,
		"30\ts": 30 * time.Second, "30\v s": 30 * time.Second, "0s": 0, "1 hours": time.Hour,
		"9223372036854775807 days": math.MaxInt64, "106752 days": math.MaxInt64, "106751 days": 106751 * 24 * time.Hour,
	}
	for in, want := range ok {
		got, err := ParseDWDuration(in)
		if err != nil || got != want {
			t.Errorf("ParseDWDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"10", "10 parsecs", "-1s", " 30s", "30s ", "30S", "1 MINUTE", "1.5s", "1_000s", "",
		"9223372036854775808 s", "30s\n", "s", "١s"} {
		if got, err := ParseDWDuration(in); err == nil {
			t.Errorf("ParseDWDuration(%q) = %v; want error", in, got)
		}
	}
}

// TestDataSize follows io.dropwizard.util.DataSize.parse and DataSizeUnit (5.0.2): pattern
// (\d+)\s*(\S*), units case-insensitive, no unit is bytes; toBytes overflows as Java's long does.
func TestDataSize(t *testing.T) {
	ok := map[string]int64{
		"10MB": 10_000_000, "10 MiB": 10_485_760, "100 KiB": 102_400, "1KB": 1000, "1kb": 1000, "1 byte": 1, "0B": 0,
		"10": 10, "10 bytes": 10, "1 K": 1000, "2 kilobytes": 2000, "1 kilobyte": 1000, "1 kibibyte": 1024,
		"2 kibibytes": 2048, "1M": 1_000_000, "1 megabyte": 1e6, "2 megabytes": 2e6, "1 mebibyte": 1 << 20,
		"2 mebibytes": 2 << 20, "1G": 1e9, "1GB": 1e9, "1GiB": 1 << 30, "1 gigabyte": 1e9, "1 gigabytes": 1e9,
		"1 gibibyte": 1 << 30, "1 gibibytes": 1 << 30, "1T": 1e12, "1TB": 1e12, "1TiB": 1 << 40, "1 terabyte": 1e12,
		"1 terabytes": 1e12, "1 tebibyte": 1 << 40, "1 tebibytes": 1 << 40, "1P": 1e15, "1PB": 1e15,
		"1PiB": 1 << 50, "1 petabyte": 1e15, "1 petabytes": 1e15, "1 pebibyte": 1 << 50, "1 pebibytes": 1 << 50,
		"10mB": 10_000_000, "10\tMB": 10_000_000, "10  MB": 10_000_000, "1 KIBIBYTE": 1024, "1 kibibytes": 1024,
		"1 kilobytes": 1000, "1 b": 1,
		// toBytes is (count * bits) / 8 in Java's long, which wraps.
		"9223372036854775807 B":  -1,
		"9223372036854775807 PB": -1_000_000_000_000_000,
	}
	for in, want := range ok {
		got, err := ParseDataSize(in)
		if err != nil || got != want {
			t.Errorf("ParseDataSize(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"10 XB", "-1MB", " 10MB", "10MB ", "", "1.5MB", "9223372036854775808 B", "MB", "10 M B"} {
		if got, err := ParseDataSize(in); err == nil {
			t.Errorf("ParseDataSize(%q) = %v; want error", in, got)
		}
	}
}

// Every read reports a nil or null node as not present, with no error.
func TestTypedReads_absent(t *testing.T) {
	null := valueOf(t, "~")
	for _, n := range []*Node{nil, null} {
		if v, ok, err := n.Str(); v != "" || ok || err != nil {
			t.Errorf("Str = %q %v %v", v, ok, err)
		}
		if v, ok, err := n.Int(); v != 0 || ok || err != nil {
			t.Errorf("Int = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.Long(); v != 0 || ok || err != nil {
			t.Errorf("Long = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.Float(); v != 0 || ok || err != nil {
			t.Errorf("Float = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.Bool(); v || ok || err != nil {
			t.Errorf("Bool = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.Level(); v != "" || ok || err != nil {
			t.Errorf("Level = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.ISODuration(); v != 0 || ok || err != nil {
			t.Errorf("ISODuration = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.DWDuration(); v != 0 || ok || err != nil {
			t.Errorf("DWDuration = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.DataSize(); v != 0 || ok || err != nil {
			t.Errorf("DataSize = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.StringList(); v != nil || ok || err != nil {
			t.Errorf("StringList = %v %v %v", v, ok, err)
		}
		if v, ok, err := n.StringMap(); v != nil || ok || err != nil {
			t.Errorf("StringMap = %v %v %v", v, ok, err)
		}
	}
	// Jackson binds "", blank and "null" text as null for numbers and booleans.
	for _, text := range []string{`""`, `" "`, `"null"`, `" null "`} {
		n := valueOf(t, text)
		if _, ok, err := n.Int(); ok || err != nil {
			t.Errorf("Int(%s) present", text)
		}
		if _, ok, err := n.Long(); ok || err != nil {
			t.Errorf("Long(%s) present", text)
		}
		if _, ok, err := n.Float(); ok || err != nil {
			t.Errorf("Float(%s) present", text)
		}
		if _, ok, err := n.Bool(); ok || err != nil {
			t.Errorf("Bool(%s) present", text)
		}
	}
	for _, text := range []string{`""`, `" "`} {
		if _, ok, err := valueOf(t, text).ISODuration(); ok || err != nil {
			t.Errorf("ISODuration(%s) present", text)
		}
	}
}

func wantPathErr(t *testing.T, what string, err error, path string) {
	t.Helper()
	var pe *PathError
	if !errors.As(err, &pe) || pe.Path != path {
		t.Errorf("%s: err = %v, want a *PathError at %q", what, err, path)
	}
}

func TestTypedReads_kindErrors(t *testing.T) {
	root := mustParse(t, "m: {a: 1}\ns: [x]\nv: x\nb: true\nf: 1.5\ni: 5\nbin: !!binary aGk=\nl: [x, {a: 1}]\nmm: {a: [1]}\n")
	for _, k := range []string{"m", "s"} {
		n := root.Get(k)
		_, _, err := n.Str()
		wantPathErr(t, k+" Str", err, k)
		_, _, err = n.Int()
		wantPathErr(t, k+" Int", err, k)
		_, _, err = n.Long()
		wantPathErr(t, k+" Long", err, k)
		_, _, err = n.Float()
		wantPathErr(t, k+" Float", err, k)
		_, _, err = n.Bool()
		wantPathErr(t, k+" Bool", err, k)
		_, _, err = n.Level()
		wantPathErr(t, k+" Level", err, k)
		_, _, err = n.ISODuration()
		wantPathErr(t, k+" ISODuration", err, k)
		_, _, err = n.DWDuration()
		wantPathErr(t, k+" DWDuration", err, k)
		_, _, err = n.DataSize()
		wantPathErr(t, k+" DataSize", err, k)
	}
	_, _, err := root.Get("v").StringList()
	wantPathErr(t, "scalar StringList", err, "v")
	_, _, err = root.Get("m").StringList()
	wantPathErr(t, "mapping StringList", err, "m")
	_, _, err = root.Get("l").StringList()
	wantPathErr(t, "item StringList", err, "l.[1]")
	_, _, err = root.Get("v").StringMap()
	wantPathErr(t, "scalar StringMap", err, "v")
	_, _, err = root.Get("s").StringMap()
	wantPathErr(t, "sequence StringMap", err, "s")
	_, _, err = root.Get("mm").StringMap()
	wantPathErr(t, "value StringMap", err, "mm.a")

	for _, k := range []string{"b", "bin"} {
		_, _, err = root.Get(k).Int()
		wantPathErr(t, k+" Int", err, k)
		_, _, err = root.Get(k).Long()
		wantPathErr(t, k+" Long", err, k)
		_, _, err = root.Get(k).Float()
		wantPathErr(t, k+" Float", err, k)
		_, _, err = root.Get(k).ISODuration()
		wantPathErr(t, k+" ISODuration", err, k)
	}
	for _, k := range []string{"f", "bin"} {
		_, _, err = root.Get(k).Bool()
		wantPathErr(t, k+" Bool", err, k)
	}
	for _, k := range []string{"b", "f", "i", "bin"} {
		_, _, err = root.Get(k).DWDuration()
		wantPathErr(t, k+" DWDuration", err, k)
		_, _, err = root.Get(k).DataSize()
		wantPathErr(t, k+" DataSize", err, k)
	}
	if s, _, _ := root.Get("bin").Str(); s != "aGk=" {
		t.Errorf("binary Str = %q", s)
	}
}

func TestTypedReads_values(t *testing.T) {
	ints := map[string]int64{"5": 5, "0x1F": 31, "010": 8, "1_000": 1000, "1.9": 1, "-1.9": -1, "1e3": 1000,
		`" 5"`: 5, `"+5"`: 5, `"-5"`: -5, `"010"`: 10, `"５"`: 5, `"٣"`: 3, "0b101": 5, "-2147483648": math.MinInt32}
	for text, want := range ints {
		n := valueOf(t, text)
		if v, ok, err := n.Int(); !ok || err != nil || int64(v) != want {
			t.Errorf("Int(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
		if v, ok, err := n.Long(); !ok || err != nil || v != want {
			t.Errorf("Long(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
	}
	for _, text := range []string{"2147483648", "-2147483649", "2147483647.5", "-2147483648.5", "1e400", `"2147483648"`, `"9999999999"`} {
		if v, _, err := valueOf(t, text).Int(); err == nil {
			t.Errorf("Int(%s) = %v; want error", text, v)
		}
	}
	longs := map[string]int64{"2147483648": 2147483648, "9223372036854775807": math.MaxInt64, `"9223372036854775807"`: math.MaxInt64,
		"-9223372036854775808": math.MinInt64, "9.223372036854775807e18": math.MaxInt64, "-9.223372036854775808e18": math.MinInt64}
	for text, want := range longs {
		if v, ok, err := valueOf(t, text).Long(); !ok || err != nil || v != want {
			t.Errorf("Long(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
	}
	for _, text := range []string{"9223372036854775808", "1e19", "-1e19", `"9223372036854775808"`, `"1.0"`, `"0x1F"`, `"- 5"`, `"+"`, `"-"`, "abc", "1:30"} {
		if v, _, err := valueOf(t, text).Long(); err == nil {
			t.Errorf("Long(%s) = %v; want error", text, v)
		}
	}
	bools := map[string]bool{"yes": true, "Off": false, "1": true, "0": false, "-1": true, "0x0": false, `"True"`: true,
		`" false "`: false, "y": false}
	for text, want := range bools {
		v, ok, err := valueOf(t, text).Bool()
		if text == "y" {
			if err == nil {
				t.Errorf("Bool(y) = %v; want error", v)
			}
			continue
		}
		if !ok || err != nil || v != want {
			t.Errorf("Bool(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
	}
	floats := map[string]float64{"1": 1, ".5": .5, `"0x1p-1"`: .5, `"0.5d"`: .5, `"Infinity"`: math.Inf(1), `"-INF"`: math.Inf(-1),
		`"+INF"`: math.Inf(1), `"+Infinity"`: math.Inf(1), `"INF"`: math.Inf(1), `"-Infinity"`: math.Inf(-1), "1e400": math.Inf(1),
		`"1e400"`: math.Inf(1), "99999999999999999999": 1e20, `"-0.5F"`: -.5, `" .5 "`: .5}
	for text, want := range floats {
		if v, ok, err := valueOf(t, text).Float(); !ok || err != nil || v != want {
			t.Errorf("Float(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
	}
	if v, _, _ := valueOf(t, `"NaN"`).Float(); !math.IsNaN(v) {
		t.Errorf("Float(NaN) = %v", v)
	}
	for _, text := range []string{`"abc"`, `"1e"`, `"NaNd"`, `"0x10"`, `"1_0"`, "true"} {
		if v, _, err := valueOf(t, text).Float(); err == nil {
			t.Errorf("Float(%s) = %v; want error", text, v)
		}
	}
}

func TestStr(t *testing.T) {
	cases := map[string]string{
		"123": "123", "true": "true", "yes": "true", "Off": "false", "1.50": "1.5", "0x1F": "31", "1e3": "1000.0",
		"1_000": "1000", "010": "8", "+5": "5", "-0": "0", "1.0": "1.0", "1e400": "Infinity", "-1e400": "-Infinity",
		"1e-5": "1.0E-5", "1e7": "1.0E7", "1e6": "1000000.0", "123456789.123": "1.23456789123E8", "1e22": "1.0E22",
		"99999999999999999999": "99999999999999999999", "-0.0": "-0.0", "0.000123": "1.23E-4", "0.001": "0.001",
		"2.5e-3": "0.0025", "4.9e-324": "4.9E-324", "1.7976931348623157e308": "1.7976931348623157E308",
		"''": "", "'yes'": "yes", "!!str 0x10": "0x10", "!!int 0x10": "16", "!!float 1": "1.0", "!!bool yes": "true",
		"!!foo bar": "bar", "2001-12-14": "2001-12-14", "1:30": "1:30", "nULL": "nULL", "<<": "<<", "!!binary aGk=": "aGk=",
		"!!bool maybe": "maybe", "!!int 12abc": "12abc", "!!int _1": "1", "!!int ''": "", "!!float 1_0.5": "10.5",
		"!!int 0o7": "0o7", "!!int 0b11": "3", "!!int -0x10": "-16", "!!null ''": "", `!<tag:yaml.org,2002:int> 7`: "7",
		"!!bool ſo": "ſo", "!!bool N": "false", "!!bool Y": "true", "!!bool ON": "true", "!!bool nO": "false", "!!bool OFF": "false",
		"!!bool yES": "true", "!!bool tRUE": "true", "!!bool FaLsE": "false", "00": "0", "!!int 0_7": "7", "-010": "-8",
		"!!binary 'aG k=\n'": "aGk=", "0x" + strings.Repeat("1", 1022): bigHex(1022), "0x" + strings.Repeat("1", 1023): "0x" + strings.Repeat("1", 1023),
		"1." + strings.Repeat("0", 1022): "1.0", "1." + strings.Repeat("0", 1023): "1." + strings.Repeat("0", 1023),
	}
	for text, want := range cases {
		if v, ok, err := valueOf(t, text).Str(); !ok || err != nil || v != want {
			t.Errorf("Str(%s) = %q %v %v; want %q", text, v, ok, err, want)
		}
	}
}

// bigHex is the decimal value of n hex digits 1.
func bigHex(n int) string {
	v, _ := new(big.Int).SetString(strings.Repeat("1", n), 16)
	return v.String()
}

func TestJavaDoubleString(t *testing.T) {
	if got := javaDoubleString(math.Copysign(0, -1)); got != "-0.0" {
		t.Errorf("javaDoubleString(-0) = %q", got)
	}
	cases := map[float64]string{0: "0.0", 1: "1.0", 5e-324: "4.9E-324", 1e23: "1.0E23", 0.3: "0.3", 100: "100.0",
		1234567: "1234567.0", 0.00123: "0.00123", 1e-3 * 0.999: "9.99E-4", -2.5e-7: "-2.5E-7", 0.001: "0.001", 0.0001: "1.0E-4",
		9999999: "9999999.0", 1e7: "1.0E7", -1e7: "-1.0E7", math.NaN(): "NaN", math.Inf(1): "Infinity", math.Inf(-1): "-Infinity",
		1.5e300: "1.5E300", 123.456: "123.456"}
	for f, want := range cases {
		if got := javaDoubleString(f); got != want {
			t.Errorf("javaDoubleString(%v) = %q; want %q", f, got, want)
		}
	}
}

func TestLevel(t *testing.T) {
	cases := map[string]string{"DEBUG": "DEBUG", "debug": "DEBUG", "OFF": "OFF", "off": "OFF", "bogus": "INFO", "false": "OFF",
		"on": "TRACE", "true": "TRACE", "warn": "WARN", "1": "INFO", "ALL": "ALL", "Warn": "WARN", `" debug"`: "DEBUG",
		`"off"`: "OFF", `""`: "INFO", "trace": "TRACE", "Error": "ERROR", `"WARNING"`: "INFO", "yes": "TRACE", "n": "INFO",
		"0x10": "INFO", "info": "INFO", `" false"`: "INFO", `"False"`: "OFF", `"TRUE"`: "TRACE"}
	for text, want := range cases {
		if v, ok, err := valueOf(t, text).Level(); !ok || err != nil || v != want {
			t.Errorf("Level(%s) = %q %v %v; want %q", text, v, ok, err, want)
		}
	}
}

func TestISODuration(t *testing.T) {
	cases := map[string]time.Duration{"PT10S": 10 * time.Second, "P1D": 24 * time.Hour, "10": 10 * time.Second,
		"pt10s": 10 * time.Second, "PT1.5S": 1500 * time.Millisecond, "-PT1S": -time.Second, "1.5": 1500 * time.Millisecond,
		"-10": -10 * time.Second, "1e3": 1000 * time.Second, "0x10": 16 * time.Second, `" PT10S "`: 10 * time.Second,
		"P106751D": 106751 * 24 * time.Hour, "P106752D": math.MaxInt64, "-P106752D": math.MinInt64, "PT-0.5S": -500 * time.Millisecond,
		"9223372036854775807": math.MaxInt64, "1e30": math.MaxInt64, "-1e30": math.MinInt64, "0.1": 100 * time.Millisecond,
		"1.0000000001": time.Second, "-1.5": -1500 * time.Millisecond, "P+1D": 24 * time.Hour, "P1DT1H": 25 * time.Hour,
		"PT2562047788015215H30M7S": math.MaxInt64, "1e64": math.MaxInt64, "1e65": 0, "-1e65": 0}
	for text, want := range cases {
		if v, ok, err := valueOf(t, text).ISODuration(); !ok || err != nil || v != want {
			t.Errorf("ISODuration(%s) = %v %v %v; want %v", text, v, ok, err, want)
		}
	}
	for _, text := range []string{"10s", "P1W", `"10"`, `"1.5"`, "PT0.0000000001S", `"abc"`, "9223372036854775808", "1e400",
		"PT2562047788015216H", "P106751991167301D", "true"} {
		if v, _, err := valueOf(t, text).ISODuration(); err == nil {
			t.Errorf("ISODuration(%s) = %v; want error", text, v)
		}
	}
}

func TestCollections(t *testing.T) {
	root := mustParse(t, "a: [x, 1, true, ~, 1.5, '']\nb: []\nm: {k1: v, k2: 1, k3: ~}\nn: {}\n")
	l, ok, err := root.Get("a").StringList()
	if !ok || err != nil || strings.Join(l, "|") != "x|1|true||1.5|" {
		t.Errorf("StringList = %q %v %v", l, ok, err)
	}
	if l, ok, err := root.Get("b").StringList(); !ok || err != nil || l == nil || len(l) != 0 {
		t.Errorf("empty StringList = %#v %v %v", l, ok, err)
	}
	m, ok, err := root.Get("m").StringMap()
	if !ok || err != nil || len(m) != 3 || m[0].Key != "k1" || m[1].Node.Value != "1" || m[2].Node.Kind != KindNull {
		t.Errorf("StringMap = %+v %v %v", m, ok, err)
	}
	if m, ok, err := root.Get("n").StringMap(); !ok || err != nil || m == nil || len(m) != 0 {
		t.Errorf("empty StringMap = %#v %v %v", m, ok, err)
	}
}

// Textual is Jackson's JsonNode.isTextual() || isBoolean(): what DefaultLoggingFactory takes as
// a logger's level string.
func TestTextual(t *testing.T) {
	root, err := Parse([]byte("s: DEBUG\nq: '5'\nb: off\ny: yes\ni: 5\nf: 1.5\nn: ~\nm: {}\nl: []\nbin: !!binary aGk=\nt: !!str 5\n"))
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]bool{
		"s": true, "q": true, "b": true, "y": true, "t": true,
		"i": false, "f": false, "n": false, "m": false, "l": false, "bin": false,
	} {
		if got := root.Get(key).Textual(); got != want {
			t.Errorf("%s: Textual = %v, want %v", key, got, want)
		}
	}
	if (*Node)(nil).Textual() {
		t.Error("nil: Textual = true")
	}
}

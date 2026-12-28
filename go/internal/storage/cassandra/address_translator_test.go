package cassandra

import (
	"net"
	"strings"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

var _ gocql.AddressTranslator = (*MultiIPPerNodeTranslator)(nil)

func TestMultiIpPerNodeAddressTranslatorFactory_isDiscoverable(t *testing.T) {
	t.Skip("Java: commented out; the factory is not discoverable (CAS-03)")
}

func TestMultiIpPerNodeAddressTranslatorFactory_shouldReturnSameAddressWhenNoEntryFound(t *testing.T) {
	translator, err := NewMultiIPPerNodeTranslator(nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := net.ParseIP("123.2.23.109")
	gotIP, gotPort := translator.Translate(addr, 9042)
	if !gotIP.Equal(addr) || gotPort != 9042 {
		t.Errorf("Translate = %v:%d, want %v:9042", gotIP, gotPort, addr)
	}
}

func TestMultiIpPerNodeAddressTranslatorFactory_shouldReturnNewAddressWhenMatchFound(t *testing.T) {
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{{From: "1.1.1.1", To: "2.2.2.2"}})
	if err != nil {
		t.Fatal(err)
	}
	gotIP, gotPort := translator.Translate(net.ParseIP("1.1.1.1"), 9042)
	if !gotIP.Equal(net.ParseIP("2.2.2.2")) || gotPort != 9042 {
		t.Errorf("Translate = %v:%d, want 2.2.2.2:9042", gotIP, gotPort)
	}
}

func TestMultiIPPerNodeTranslator_duplicateFrom(t *testing.T) {
	_, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{
		{From: "1.1.1.1", To: "2.2.2.2"}, {From: "1.1.1.1", To: "3.3.3.3"},
	})
	if err == nil || err.Error() != "Invalid mapping specified - some mappings are defined multiple times" {
		t.Errorf("err = %v, want Java's duplicate mapping error", err)
	}
}

func TestMultiIPPerNodeTranslator_logsInit(t *testing.T) {
	buf := captureLog(t)
	if _, err := NewMultiIPPerNodeTranslator(nil); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Errorf("logged without translations: %s", buf)
	}
	if _, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{
		{From: "1.1.1.2", To: "2.2.2.3"}, {From: "1.1.1.1", To: "2.2.2.2"},
	}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "level=INFO") ||
		!strings.Contains(out, `"Initialised cassandra address translator {1.1.1.1=2.2.2.2, 1.1.1.2=2.2.2.3}"`) ||
		!strings.Contains(out, "logger="+multiIPPerNodeAddressTranslatorLogger) {
		t.Errorf("log = %q", out)
	}
}

func TestMultiIPPerNodeTranslator_logsTranslation(t *testing.T) {
	buf := captureLog(t)
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{
		{From: "1.1.1.1", To: "2.2.2.2"}, {From: "::1", To: "::2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	translator.Translate(net.ParseIP("1.1.1.1"), 9042)
	translator.Translate(net.ParseIP("::1"), 9043)
	out := buf.String()
	for _, want := range []string{
		`"Performed cassandra address translation from 1.1.1.1 to /2.2.2.2:9042"`,
		`"Performed cassandra address translation from ::1 to /[::2]:9043"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
	if !strings.Contains(out, "level=DEBUG") {
		t.Errorf("translations not at DEBUG: %s", out)
	}
}

func TestMultiIPPerNodeTranslator_hostname(t *testing.T) {
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{
		{From: "1.1.1.1", To: "localhost"},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotIP, gotPort := translator.Translate(net.ParseIP("1.1.1.1"), 9042)
	if !gotIP.IsLoopback() || gotPort != 9042 {
		t.Errorf("Translate = %v:%d, want a loopback address:9042", gotIP, gotPort)
	}
}

func TestMultiIPPerNodeTranslator_unresolvable(t *testing.T) {
	buf := captureLog(t)
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{
		{From: "1.1.1.1", To: "no-such-host.invalid"},
	})
	if err != nil {
		t.Fatal(err)
	}
	translator.lookupIP = func(host string) ([]net.IP, error) {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	gotIP, gotPort := translator.Translate(net.ParseIP("1.1.1.1"), 9042)
	if !gotIP.Equal(net.ParseIP("1.1.1.1")) || gotPort != 9042 {
		t.Errorf("Translate = %v:%d, want the address unchanged", gotIP, gotPort)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "no-such-host.invalid") {
		t.Errorf("log = %q, want a WARN naming the host", buf)
	}
}

// A lookup that finds no address, without an error, keeps the address too.
func TestMultiIPPerNodeTranslator_noAddress(t *testing.T) {
	buf := captureLog(t)
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{{From: "1.1.1.1", To: "empty.invalid"}})
	if err != nil {
		t.Fatal(err)
	}
	translator.lookupIP = func(string) ([]net.IP, error) { return nil, nil }
	gotIP, gotPort := translator.Translate(net.ParseIP("1.1.1.1"), 9042)
	if !gotIP.Equal(net.ParseIP("1.1.1.1")) || gotPort != 9042 {
		t.Errorf("Translate = %v:%d, want the address unchanged", gotIP, gotPort)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "empty.invalid") {
		t.Errorf("log = %q, want a WARN naming the host", buf)
	}
}

func TestJavaHostAddress(t *testing.T) {
	for in, want := range map[string]string{
		"1.1.1.1":        "1.1.1.1",
		"::1":            "0:0:0:0:0:0:0:1",
		"fe80::ab:1":     "fe80:0:0:0:0:0:ab:1",
		"::ffff:1.2.3.4": "1.2.3.4",
	} {
		if got := javaHostAddress(net.ParseIP(in)); got != want {
			t.Errorf("javaHostAddress(%s) = %q, want %q", in, got, want)
		}
	}
}

func TestMultiIPPerNodeTranslator_javaIPv6Form(t *testing.T) {
	translator, err := NewMultiIPPerNodeTranslator([]config.AddressTranslation{{From: "0:0:0:0:0:0:0:1", To: "::2"}})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := translator.Translate(net.ParseIP("::1"), 9042); !got.Equal(net.ParseIP("::2")) {
		t.Errorf("Translate(::1) = %v, want ::2", got)
	}
}

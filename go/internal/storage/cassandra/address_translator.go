package cassandra

// Java member                                              | Go member                                  | Notes
// MultiIpPerNodeAddressTranslatorFactory                   | dropped: NewSession builds the translator from config.Cassandra.AddressTranslations | The factory's static list is the config's list; always empty today, Java cannot bind type multiIpPerNode (CAS-03).
// MultiIpPerNodeAddressTranslatorFactory.AddressTranslation | config.AddressTranslation                 |
// MultiIpPerNodeAddressTranslator                          | MultiIPPerNodeTranslator                   | gocql.AddressTranslator.
// MultiIpPerNodeAddressTranslator()                        | NewMultiIPPerNodeTranslator                | Same duplicate error and INFO line; the map is printed in key order (Java prints HashMap order).
// MultiIpPerNodeAddressTranslator.translate                | MultiIPPerNodeTranslator.Translate         | Matches the address as Java's getHostAddress writes it (IPv6 uncompressed) or as Go writes it (compressed). A hostname "to" is resolved at each call, as new InetSocketAddress(to, port) does; when it does not resolve the address is kept and a WARN logged (Java would hand the driver an unresolved address).
// MultiIpPerNodeAddressTranslator.close                    | dropped: nothing to close                  |

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// multiIPPerNodeAddressTranslatorLogger is the Java logger name of MultiIpPerNodeAddressTranslator.
const multiIPPerNodeAddressTranslatorLogger = "io.cassandrareaper.storage.cassandra.network.MultiIpPerNodeAddressTranslator"

// MultiIPPerNodeTranslator maps the broadcast addresses a cluster advertises to the addresses
// Reaper reaches the nodes at, from a fixed list.
type MultiIPPerNodeTranslator struct {
	translations map[string]string // from → to
	lookupIP     func(host string) ([]net.IP, error)
}

// NewMultiIPPerNodeTranslator returns the translator for translations; each From must be unique.
//
// Java: MultiIpPerNodeAddressTranslator()
func NewMultiIPPerNodeTranslator(translations []config.AddressTranslation) (*MultiIPPerNodeTranslator, error) {
	t := &MultiIPPerNodeTranslator{translations: map[string]string{}, lookupIP: net.LookupIP}
	if len(translations) == 0 {
		return t, nil
	}
	for _, tr := range translations {
		t.translations[tr.From] = tr.To
	}
	if len(t.translations) != len(translations) {
		//lint:ignore ST1005 Java's exception message, verbatim
		return nil, errors.New("Invalid mapping specified - some mappings are defined multiple times")
	}
	keys := make([]string, 0, len(t.translations))
	for from := range t.translations {
		keys = append(keys, from)
	}
	slices.Sort(keys)
	entries := make([]string, len(keys))
	for i, from := range keys {
		entries[i] = from + "=" + t.translations[from]
	}
	logging.For(multiIPPerNodeAddressTranslatorLogger).Info(
		fmt.Sprintf("Initialised cassandra address translator {%s}", strings.Join(entries, ", ")))
	return t, nil
}

// Translate returns the address addr is mapped to, with the same port, or addr unchanged.
//
// Java: MultiIpPerNodeAddressTranslator.translate
func (t *MultiIPPerNodeTranslator) Translate(addr net.IP, port int) (net.IP, int) {
	from := javaHostAddress(addr)
	to, ok := t.translations[from]
	if !ok {
		from = addr.String()
		if to, ok = t.translations[from]; !ok {
			return addr, port
		}
	}
	log := logging.For(multiIPPerNodeAddressTranslatorLogger)
	ip, hostname := net.ParseIP(to), ""
	if ip == nil {
		ips, err := t.lookupIP(to)
		if err != nil || len(ips) == 0 {
			log.Warn(fmt.Sprintf("Cannot resolve %s, the translation of %s: keeping %s", to, from, from), "error", err)
			return addr, port
		}
		ip, hostname = ips[0], to
	}
	// InetSocketAddress.toString: hostname/address:port, IPv6 in brackets.
	log.Debug(fmt.Sprintf("Performed cassandra address translation from %s to %s/%s",
		from, hostname, net.JoinHostPort(ip.String(), strconv.Itoa(port))))
	return ip, port
}

// javaHostAddress is ip as Java's InetAddress.getHostAddress writes it: IPv4 dotted, IPv6 as
// eight groups of lower-case hex without leading zeros and without "::" compression.
func javaHostAddress(ip net.IP) string {
	if v4 := ip.To4(); v4 != nil || len(ip) != net.IPv6len {
		return ip.String()
	}
	groups := make([]string, 8)
	for i := range groups {
		groups[i] = strconv.FormatUint(uint64(ip[2*i])<<8|uint64(ip[2*i+1]), 16)
	}
	return strings.Join(groups, ":")
}

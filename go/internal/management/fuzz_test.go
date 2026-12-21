package management

import (
	"reflect"
	"testing"
)

// FuzzParseVersion checks that parseVersion never panics on a Cassandra version string reported
// by a node and that the same input gives the same version and the same error text twice.
func FuzzParseVersion(f *testing.F) {
	for _, s := range []string{
		"4.0.0", "3.11.17", "4.1.5", "5.0-beta1", "4.0.0-beta1", "4.0-rc1", "4.0-a-b", "4.0+b1",
		"4.0~x", "4.0.0-SNAPSHOT", "4.0.0.1", "4.0",
		"foo", "4", "4.0.0.0.0", "99999999999.0", "4.0-", "4.0+", "", " 4.0", "4.99999999999",
		"4.0.99999999999", "4.0.0.99999999999",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		v1, err1 := parseVersion(s)
		v2, err2 := parseVersion(s)
		var e1, e2 string
		if err1 != nil {
			e1 = err1.Error()
		}
		if err2 != nil {
			e2 = err2.Error()
		}
		if !reflect.DeepEqual(v1, v2) || e1 != e2 {
			t.Fatalf("parseVersion(%q) = (%+v, %v) then (%+v, %v)", s, v1, err1, v2, err2)
		}
	})
}

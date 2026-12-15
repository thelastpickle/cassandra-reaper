package javahash

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
)

type hashOrderSet struct {
	Name              string            `json:"name"`
	Kind              string            `json:"kind"`
	Keys              []json.RawMessage `json:"keys"`
	Hashes            []int32           `json:"hashes"`
	HashMap           []int             `json:"hashmap"`
	HashMapCapacity   []int             `json:"hashmap_capacity"`
	ConcurrentHashMap []int             `json:"concurrent_hashmap"`
}

func loadHashOrders(t *testing.T) []hashOrderSet {
	t.Helper()
	raw, err := os.ReadFile("../service/testdata/runservice/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		HashOrders []hashOrderSet `json:"hash_orders"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.HashOrders) < 60 {
		t.Fatalf("fixture has %d hash order sets, want >= 60", len(f.HashOrders))
	}
	return f.HashOrders
}

// keyHash hashes a fixture key the way Java did: String.hashCode or List.hashCode.
func keyHash(t *testing.T, raw json.RawMessage) int32 {
	t.Helper()
	if strings.HasPrefix(string(raw), "[") {
		var l []string
		if err := json.Unmarshal(raw, &l); err != nil {
			t.Fatal(err)
		}
		return ListHash(l)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return StringHash(s)
}

func TestStringHash(t *testing.T) {
	n := 0
	for _, set := range loadHashOrders(t) {
		if set.Kind == "tokens" || set.Kind == "replicas" {
			continue
		}
		for i, k := range set.Keys {
			if got := keyHash(t, k); got != set.Hashes[i] {
				t.Fatalf("%s key %s: StringHash = %d, Java %d", set.Name, k, got, set.Hashes[i])
			}
			n++
		}
	}
	if n == 0 {
		t.Fatal("no string keys checked")
	}
	if got := StringHash(""); got != 0 {
		t.Errorf(`StringHash("") = %d, want 0`, got)
	}
}

func TestListHash(t *testing.T) {
	n := 0
	for _, set := range loadHashOrders(t) {
		if set.Kind != "tokens" && set.Kind != "replicas" {
			continue
		}
		for i, k := range set.Keys {
			if got := keyHash(t, k); got != set.Hashes[i] {
				t.Fatalf("%s key %s: ListHash = %d, Java %d", set.Name, k, got, set.Hashes[i])
			}
			n++
		}
	}
	if n == 0 {
		t.Fatal("no list keys checked")
	}
	if got := ListHash(nil); got != 1 {
		t.Errorf("ListHash(nil) = %d, want 1", got)
	}
}

func checkOrders(t *testing.T, what string, fn func(set hashOrderSet) ([]int, error), want func(set hashOrderSet) []int) {
	t.Helper()
	for _, set := range loadHashOrders(t) {
		got, err := fn(set)
		if errors.Is(err, ErrTreeified) {
			// Only the hand-built colliding sets may fill a bin; random sets never should.
			if !strings.HasPrefix(set.Name, "collide-") {
				t.Errorf("%s %s: unexpected ErrTreeified", what, set.Name)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s %s: %v", what, set.Name, err)
		}
		if !slices.Equal(got, want(set)) {
			t.Errorf("%s %s: order\n got %v\nwant %v", what, set.Name, got, want(set))
		}
	}
}

func TestHashMapOrder(t *testing.T) {
	checkOrders(t, "HashMap",
		func(s hashOrderSet) ([]int, error) { return HashMapOrder(s.Hashes) },
		func(s hashOrderSet) []int { return s.HashMap })
}

func TestHashMapOrderWithCapacity(t *testing.T) {
	checkOrders(t, "HashMap(n)",
		func(s hashOrderSet) ([]int, error) { return HashMapOrderWithCapacity(s.Hashes, len(s.Hashes)) },
		func(s hashOrderSet) []int { return s.HashMapCapacity })
}

func TestConcurrentHashMapOrder(t *testing.T) {
	checkOrders(t, "ConcurrentHashMap",
		func(s hashOrderSet) ([]int, error) { return ConcurrentHashMapOrder(s.Hashes) },
		func(s hashOrderSet) []int { return s.ConcurrentHashMap })
}

// Review Focus 2: 9 and 12 keys that share bin 0 of a 16-slot default HashMap. The 9th put
// makes HashMap.treeifyBin resize (table < 64) instead of treeifying. Java's order is in the
// fixture; ConcurrentHashMap reports ErrTreeified there (tryPresize is not emulated).
func TestHashMapOrder_smallTableBinResizesGoExtra(t *testing.T) {
	seen := 0
	for _, set := range loadHashOrders(t) {
		if !strings.HasPrefix(set.Name, "collide-") {
			continue
		}
		seen++
		got, err := HashMapOrder(set.Hashes)
		if err != nil {
			t.Fatalf("%s: %v", set.Name, err)
		}
		if !slices.Equal(got, set.HashMap) {
			t.Errorf("%s: got %v, Java %v", set.Name, got, set.HashMap)
		}
		if _, err := ConcurrentHashMapOrder(set.Hashes); !errors.Is(err, ErrTreeified) {
			t.Errorf("%s: ConcurrentHashMapOrder err = %v, want ErrTreeified", set.Name, err)
		}
	}
	if seen != 2 {
		t.Fatalf("found %d collide sets, want 2", seen)
	}
}

func TestHashMapOrderWithCapacity_negativeGoExtra(t *testing.T) {
	if _, err := HashMapOrderWithCapacity(nil, -1); err == nil {
		t.Fatal("want error for negative capacity")
	}
}

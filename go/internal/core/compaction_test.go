package core

import (
	"encoding/json"
	"testing"
)

func TestCompactionStats_JSONNames(t *testing.T) {
	pending := 42
	stats := CompactionStats{
		PendingCompactions: &pending,
		ActiveCompactions: []Compaction{{
			ID: "foo", Type: "Validation", Keyspace: "ks", Table: "t",
			Progress: 64, Total: 128, Unit: "unit",
		}},
	}
	got, err := json.Marshal(stats)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"pendingCompactions":42,"activeCompactions":[{"id":"foo","type":"Validation","keyspace":"ks","table":"t","progress":64,"total":128,"unit":"unit"}]}`
	if string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestCompactionStats_EmptyPendingIsNull(t *testing.T) {
	got, err := json.Marshal(CompactionStats{ActiveCompactions: []Compaction{}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"pendingCompactions":null,"activeCompactions":[]}`; string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

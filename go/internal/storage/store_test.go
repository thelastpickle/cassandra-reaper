package storage

import "testing"

// The SQLite storage is a Store.
var _ Store = (*Storage)(nil)

func TestAsDistributed_sqliteIsNot(t *testing.T) {
	s := newStorageT(t, "", nil)
	d, ok := AsDistributed(s)
	if ok || d != nil {
		t.Fatalf("AsDistributed(SQLite) = (%v, %v), want (nil, false)", d, ok)
	}
}

func TestAsDistributed_nil(t *testing.T) {
	d, ok := AsDistributed(nil)
	if ok || d != nil {
		t.Fatalf("AsDistributed(nil) = (%v, %v), want (nil, false)", d, ok)
	}
}

// fakeDistributed is a Store that is also a Distributed. No method is called on it.
type fakeDistributed struct {
	*Storage
	Distributed
}

func TestAsDistributed_implementation(t *testing.T) {
	f := &fakeDistributed{}
	d, ok := AsDistributed(f)
	if !ok {
		t.Fatal("AsDistributed(Distributed store) = false, want true")
	}
	if got, isFake := d.(*fakeDistributed); !isFake || got != f {
		t.Fatalf("AsDistributed returned %v, want the store itself", d)
	}
}

func TestOpType_javaNames(t *testing.T) {
	if string(OpStreaming) != "streaming" {
		t.Errorf("OpStreaming = %q, want %q", OpStreaming, "streaming")
	}
	if string(OpCompaction) != "compaction" {
		t.Errorf("OpCompaction = %q, want %q", OpCompaction, "compaction")
	}
}

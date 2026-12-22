package core

import (
	"testing"
	"time"
)

func TestParseUUID_Canonical(t *testing.T) {
	const s = "123e4567-e89b-12d3-a456-426614174000"
	u, err := ParseUUID(s)
	if err != nil {
		t.Fatal(err)
	}
	if u.String() != s {
		t.Fatalf("got %s", u.String())
	}
}

func TestParseUUID_JavaLenientForms(t *testing.T) {
	cases := map[string]string{
		"123E4567-E89B-12D3-A456-426614174000": "123e4567-e89b-12d3-a456-426614174000",
		"1-2-3-4-5":                            "00000001-0002-0003-0004-000000000005",
	}
	for in, want := range cases {
		u, err := ParseUUID(in)
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if u.String() != want {
			t.Errorf("%q: got %s want %s", in, u.String(), want)
		}
	}
}

func TestParseUUID_Rejects(t *testing.T) {
	for _, in := range []string{
		"", "123e4567e89b12d3a456426614174000", "1-2-3-4", "1-2-3-4-5-6", "g-2-3-4-5",
		"1--3-4-5", "123456789-2-3-4-5", "123e4567-e89b-12d3-a456-4266141740000", "+1-2-3-4-5", "1-12345-3-4-5",
	} {
		if _, err := ParseUUID(in); err == nil {
			t.Errorf("%q: expected error", in)
		}
	}
}

func TestUUID_CompareMatchesJavaSignedOrder(t *testing.T) {
	a := MustParseUUID("80000000-0000-0000-0000-000000000000")
	z := MustParseUUID("00000000-0000-0000-0000-000000000000")
	if a.Compare(z) != -1 || z.Compare(a) != 1 {
		t.Error("msb signed order wrong")
	}
	b := MustParseUUID("00000000-0000-0000-8000-000000000000")
	c := MustParseUUID("00000000-0000-0000-0000-000000000001")
	if b.Compare(c) != -1 {
		t.Error("lsb signed order wrong")
	}
	if a.Compare(a) != 0 {
		t.Error("self compare")
	}
}

func TestUUID_IsZero(t *testing.T) {
	if !(UUID{}).IsZero() {
		t.Error("zero")
	}
	if MustParseUUID("1-2-3-4-5").IsZero() {
		t.Error("nonzero")
	}
}

func TestNewTimeUUID(t *testing.T) {
	seen := map[UUID]bool{}
	var prev uint64
	for i := 0; i < 10_000; i++ {
		u := NewTimeUUID()
		if seen[u] {
			t.Fatal("duplicate")
		}
		seen[u] = true
		if u[6]>>4 != 1 {
			t.Fatal("version")
		}
		if u[8]&0xC0 != 0x80 {
			t.Fatal("variant")
		}
		low := uint64(u[0])<<24 | uint64(u[1])<<16 | uint64(u[2])<<8 | uint64(u[3])
		mid := uint64(u[4])<<8 | uint64(u[5])
		hi := (uint64(u[6])<<8 | uint64(u[7])) & 0x0FFF
		ts := hi<<48 | mid<<32 | low
		if ts <= prev {
			t.Fatalf("timestamp not increasing at %d", i)
		}
		prev = ts
	}
}

// Uuids.unixTimestamp: the v1 timestamp 0x1e5_12f1_883fd090 (136536192286970000 ticks of
// 100 ns since 1582-10-15) / 10000 - 12219292800000 = 1434326428697 ms (2015-06-15).
func TestUUID_UnixTimestamp(t *testing.T) {
	u := MustParseUUID("883fd090-12f1-11e5-94c5-03d4762e50b7")
	if got := u.UnixTimestamp(); got != 1434326428697 {
		t.Fatalf("UnixTimestamp = %d, want 1434326428697", got)
	}
	// NewTimeUUID adds one tick when the clock has not moved, so after TestNewTimeUUID's 10,000
	// calls its timestamps can run ahead of the clock by up to a millisecond: allow a second.
	before := time.Now().UnixMilli()
	n := NewTimeUUID().UnixTimestamp()
	after := time.Now().UnixMilli() + 1000
	if n < before || n > after {
		t.Fatalf("NewTimeUUID().UnixTimestamp() = %d, want within [%d, %d]", n, before, after)
	}
}

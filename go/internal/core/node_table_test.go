package core

import "testing"

func TestNode_String(t *testing.T) {
	if got := (Node{ClusterName: "c", Hostname: "h"}).String(); got != "h@c" {
		t.Errorf("got %q", got)
	}
	if got := (Node{Hostname: "h"}).String(); got != "h" {
		t.Errorf("got %q", got)
	}
}

func TestTable_DefaultCompactionStrategy(t *testing.T) {
	tb := NewTable("t", "")
	if tb.CompactionStrategy != "UNKNOWN" {
		t.Errorf("got %q", tb.CompactionStrategy)
	}
	if got := tb.String(); got != "{name=t, compactionStrategy=UNKNOWN}" {
		t.Errorf("got %q", got)
	}
	if got := NewTable("t", "LCS").CompactionStrategy; got != "LCS" {
		t.Errorf("got %q", got)
	}
}

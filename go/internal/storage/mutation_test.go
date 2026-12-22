package storage

import (
	"reflect"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func TestWriteJacksonString_spaceAndLoneByte(t *testing.T) {
	cases := map[string]string{
		"a b":  "\"a b\"",
		"\x80": "\"�\"",
	}
	for in, want := range cases {
		var b strings.Builder
		writeJacksonString(&b, in)
		if got := b.String(); got != want {
			t.Errorf("writeJacksonString(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestReplicaLockManager_releaseOneOfTwoSegments(t *testing.T) {
	e := newLockEnv()
	a, b := core.NewTimeUUID(), core.NewTimeUUID()
	if !e.m.LockRunningRepairsForNodes(e.runID, a, []string{"r1"}) {
		t.Fatal("lock A = false, want true")
	}
	if !e.m.LockRunningRepairsForNodes(e.runID, b, []string{"r2"}) {
		t.Fatal("lock B = false, want true")
	}
	if !e.m.ReleaseRunningRepairsForNodes(e.runID, a, []string{"r1"}) {
		t.Fatal("release A = false, want true")
	}
	if got, want := e.m.GetLockedSegmentsForRun(e.runID), []core.UUID{b}; !reflect.DeepEqual(got, want) {
		t.Fatalf("locked segments = %v, want %v", got, want)
	}
}

package management

import "testing"

func TestParseProgressEventType(t *testing.T) {
	names := []string{"START", "PROGRESS", "ERROR", "ABORT", "SUCCESS", "COMPLETE", "NOTIFICATION"}
	for i, name := range names {
		got, err := ParseProgressEventType(name)
		if err != nil {
			t.Fatalf("ParseProgressEventType(%q): %v", name, err)
		}
		if int(got) != i {
			t.Errorf("ParseProgressEventType(%q) = %d, want ordinal %d", name, got, i)
		}
		if got.String() != name {
			t.Errorf("String() = %q, want %q", got.String(), name)
		}
	}
	for _, bad := range []string{"start", "TOTALLY_UNKNOWN_STATUS_XYZ", ""} {
		if _, err := ParseProgressEventType(bad); err == nil {
			t.Errorf("ParseProgressEventType(%q): want error", bad)
		}
	}
	if s := ProgressEventType(42).String(); s != "ProgressEventType(42)" {
		t.Errorf("out of range String() = %q", s)
	}
}

func TestRepairStatusHandlerFunc(t *testing.T) {
	var gotNo int
	var gotProgress *ProgressEventType
	var gotMessage string
	var h RepairStatusHandler = RepairStatusHandlerFunc(
		func(n int, p *ProgressEventType, m string, _ CassandraManagementProxy) {
			gotNo, gotProgress, gotMessage = n, p, m
		})
	start := ProgressEventStart
	h.Handle(7, &start, "msg", nil)
	if gotNo != 7 || gotProgress == nil || *gotProgress != ProgressEventStart || gotMessage != "msg" {
		t.Errorf("Handle delivered %d %v %q", gotNo, gotProgress, gotMessage)
	}
}

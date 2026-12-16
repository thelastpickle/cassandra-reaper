package api

// Ports of EditableRepairScheduleValidatorTest and NullOrNotBlankValidatorTest, plus the Go
// decoder of the PATCH body (Jackson's coercions, checked against the live Java, see the RGO-40
// plan) and the 422 writer.

import (
	"fmt"
	"math"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func ptr[T any](v T) *T { return &v }

func TestEditableRepairScheduleValidator_testEditableRepairScheduleWithAllNulls(t *testing.T) {
	violations := validateEditableRepairSchedule(core.EditableRepairSchedule{})
	// We should expect a violation because none of the fields are present
	if len(violations) == 0 {
		t.Error("no violation")
	}
}

func TestEditableRepairScheduleValidator_testEditableRepairScheduleWithOneValid(t *testing.T) {
	violations := validateEditableRepairSchedule(core.EditableRepairSchedule{
		RepairParallelism: ptr(core.RepairParallelismSequential),
	})
	if len(violations) != 0 {
		t.Errorf("violations: %v", violations)
	}
}

func TestEditableRepairScheduleValidator_testEditableRepairScheduleWithInvalidOwner(t *testing.T) {
	violations := validateEditableRepairSchedule(core.EditableRepairSchedule{Owner: ptr("")})
	if !slices.Contains(violations, "owner must not be empty if it is provided") {
		t.Errorf("no owner violation: %v", violations)
	}
}

func TestNullOrNotBlankValidator_testNullFieldValidation(t *testing.T) {
	if !isNullOrNotBlank(nil) {
		t.Error("null refused")
	}
}

func TestNullOrNotBlankValidator_testEmptyFieldValidation(t *testing.T) {
	if isNullOrNotBlank(ptr("")) {
		t.Error("empty accepted")
	}
}

func TestNullOrNotBlankValidator_blankGoExtra(t *testing.T) {
	for s, want := range map[string]bool{" ": false, "\t\n": false, "\x01": false, " a ": true, " ": true} {
		if got := isNullOrNotBlank(&s); got != want {
			t.Errorf("isNullOrNotBlank(%q) = %v, want %v", s, got, want)
		}
	}
}

func TestEditableRepairScheduleValidator_messagesGoExtra(t *testing.T) {
	const atLeastOne = "The request body must contain at least one valid field value"
	for _, tc := range []struct {
		name string
		e    core.EditableRepairSchedule
		want []string
	}{
		{"none", core.EditableRepairSchedule{}, []string{atLeastOne}},
		{"threshold and adaptive only", core.EditableRepairSchedule{PercentUnrepairedThreshold: ptr(10), Adaptive: ptr(true)}, []string{atLeastOne}},
		{"blank owner", core.EditableRepairSchedule{Owner: ptr("  ")}, []string{"owner must not be empty if it is provided"}},
		{"ranges", core.EditableRepairSchedule{Intensity: ptr(2.0), DaysBetween: ptr(32), SegmentCountPerNode: ptr(-1), PercentUnrepairedThreshold: ptr(100)}, []string{
			"daysBetween must be less than or equal to 31",
			"intensity must be less than or equal to 1",
			"percentUnrepairedThreshold must be less than or equal to 99",
			"segmentCountPerNode must be greater than or equal to 0",
		}},
		{"lower bounds", core.EditableRepairSchedule{Intensity: ptr(-0.1), DaysBetween: ptr(-1), SegmentCountPerNode: ptr(1001), PercentUnrepairedThreshold: ptr(-2)}, []string{
			"daysBetween must be greater than or equal to 0",
			"intensity must be greater than or equal to 0",
			"percentUnrepairedThreshold must be greater than or equal to -1",
			"segmentCountPerNode must be less than or equal to 1000",
		}},
		{"bounds ok", core.EditableRepairSchedule{Intensity: ptr(0.0), DaysBetween: ptr(31), SegmentCountPerNode: ptr(1000), PercentUnrepairedThreshold: ptr(-1)}, nil},
		{"intensity one", core.EditableRepairSchedule{Intensity: ptr(1.0)}, nil},
		{"intensity nan", core.EditableRepairSchedule{Intensity: ptr(math.NaN())}, []string{
			"intensity must be greater than or equal to 0", "intensity must be less than or equal to 1"}},
		{"intensity negative zero", core.EditableRepairSchedule{Intensity: ptr(math.Copysign(0, -1))}, []string{"intensity must be greater than or equal to 0"}},
		{"intensity infinity", core.EditableRepairSchedule{Intensity: ptr(math.Inf(1))}, []string{"intensity must be less than or equal to 1"}},
		{"everything", core.EditableRepairSchedule{Owner: ptr(" "), DaysBetween: ptr(40)}, []string{
			"daysBetween must be less than or equal to 31", "owner must not be empty if it is provided"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := validateEditableRepairSchedule(tc.e); !slices.Equal(got, tc.want) {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestEditableRepairSchedule_decodeGoExtra(t *testing.T) {
	type e = core.EditableRepairSchedule
	par := core.RepairParallelismParallel
	dc := core.RepairParallelismDatacenterAware
	for _, tc := range []struct {
		body   string
		want   e
		isNull bool
		bad    bool // Jackson's "Unable to process JSON"
	}{
		{body: "", isNull: true},
		{body: "  \n", isNull: true},
		{body: "null", isNull: true},
		{body: " null ", isNull: true},
		{body: "{}", want: e{}},
		{body: `{"owner":" bob ","intensity":0.5,"scheduled_days_between":5,"segment_count_per_node":10,"repair_parallelism":"PARALLEL","adaptive":true,"percent_unrepaired_threshold":10}`,
			want: e{Owner: ptr(" bob "), Intensity: ptr(0.5), DaysBetween: ptr(5), SegmentCountPerNode: ptr(10), RepairParallelism: &par, Adaptive: ptr(true), PercentUnrepairedThreshold: ptr(10)}},
		// unknown and differently cased names are ignored; the last duplicate wins
		{body: `{"owner":"x","foo":1,"daysBetween":5,"OWNER":"y","bar":{"a":[1]}}`, want: e{Owner: ptr("x")}},
		{body: `{"owner":"a","owner":"b"}`, want: e{Owner: ptr("b")}},
		// owner: scalars become their text
		{body: `{"owner":1}`, want: e{Owner: ptr("1")}},
		{body: `{"owner":1.5}`, want: e{Owner: ptr("1.5")}},
		{body: `{"owner":true}`, want: e{Owner: ptr("true")}},
		{body: `{"owner":null}`, want: e{}},
		{body: `{"owner":"été"}`, want: e{Owner: ptr("été")}},
		{body: `{"owner":{"a":1}}`, bad: true},
		{body: `{"owner":[1]}`, bad: true},
		// integers
		{body: `{"scheduled_days_between":"5"}`, want: e{DaysBetween: ptr(5)}},
		{body: `{"scheduled_days_between":" 6"}`, want: e{DaysBetween: ptr(6)}},
		{body: `{"scheduled_days_between":"+7"}`, want: e{DaysBetween: ptr(7)}},
		{body: `{"scheduled_days_between":"007"}`, want: e{DaysBetween: ptr(7)}},
		{body: `{"scheduled_days_between":"-0"}`, want: e{DaysBetween: ptr(0)}},
		{body: `{"scheduled_days_between":""}`, want: e{}},
		{body: `{"scheduled_days_between":"  "}`, want: e{}},
		{body: `{"scheduled_days_between":null}`, want: e{}},
		{body: `{"scheduled_days_between":5.5}`, want: e{DaysBetween: ptr(5)}},
		{body: `{"scheduled_days_between":2.9}`, want: e{DaysBetween: ptr(2)}},
		{body: `{"scheduled_days_between":-1.5}`, want: e{DaysBetween: ptr(-1)}},
		{body: `{"segment_count_per_node":-0.5}`, want: e{SegmentCountPerNode: ptr(0)}},
		{body: `{"scheduled_days_between":1e1}`, want: e{DaysBetween: ptr(10)}},
		{body: `{"scheduled_days_between":1.0E0}`, want: e{DaysBetween: ptr(1)}},
		{body: `{"scheduled_days_between":-2147483648}`, want: e{DaysBetween: ptr(math.MinInt32)}},
		{body: `{"percent_unrepaired_threshold":"5"}`, want: e{PercentUnrepairedThreshold: ptr(5)}},
		{body: `{"scheduled_days_between":2147483648}`, bad: true},
		{body: `{"scheduled_days_between":2147483648.0}`, bad: true},
		{body: `{"scheduled_days_between":"5.5"}`, bad: true},
		{body: `{"scheduled_days_between":"1e1"}`, bad: true},
		{body: `{"scheduled_days_between":"0x10"}`, bad: true},
		{body: `{"scheduled_days_between":true}`, bad: true},
		{body: `{"scheduled_days_between":[5]}`, bad: true},
		{body: `{"scheduled_days_between":{}}`, bad: true},
		// intensity
		{body: `{"intensity":1}`, want: e{Intensity: ptr(1.0)}},
		{body: `{"intensity":5e-1}`, want: e{Intensity: ptr(0.5)}},
		{body: `{"intensity":"0.5"}`, want: e{Intensity: ptr(0.5)}},
		{body: `{"intensity":"  0.5 "}`, want: e{Intensity: ptr(0.5)}},
		{body: `{"intensity":"1e-1"}`, want: e{Intensity: ptr(0.1)}},
		{body: `{"intensity":"1."}`, want: e{Intensity: ptr(1.0)}},
		{body: `{"intensity":".5"}`, want: e{Intensity: ptr(0.5)}},
		{body: `{"intensity":"Infinity"}`, want: e{Intensity: ptr(math.Inf(1))}},
		{body: `{"intensity":"-Infinity"}`, want: e{Intensity: ptr(math.Inf(-1))}},
		{body: `{"intensity":""}`, want: e{}},
		{body: `{"intensity":null}`, want: e{}},
		{body: `{"intensity":"0x1p-1"}`, bad: true},
		{body: `{"intensity":"0.5d"}`, bad: true},
		{body: `{"intensity":"abc"}`, bad: true},
		{body: `{"intensity":true}`, bad: true},
		// adaptive: a primitive setter, so null is false
		{body: `{"adaptive":"true"}`, want: e{Adaptive: ptr(true)}},
		{body: `{"adaptive":"TRUE"}`, want: e{Adaptive: ptr(true)}},
		{body: `{"adaptive":" true "}`, want: e{Adaptive: ptr(true)}},
		{body: `{"adaptive":"false"}`, want: e{Adaptive: ptr(false)}},
		{body: `{"adaptive":1}`, want: e{Adaptive: ptr(true)}},
		{body: `{"adaptive":2}`, want: e{Adaptive: ptr(true)}},
		{body: `{"adaptive":0}`, want: e{Adaptive: ptr(false)}},
		{body: `{"adaptive":null}`, want: e{Adaptive: ptr(false)}},
		{body: `{"adaptive":""}`, want: e{Adaptive: ptr(false)}},
		{body: `{"adaptive":"yes"}`, bad: true},
		{body: `{"adaptive":1.5}`, bad: true},
		{body: `{"adaptive":[true]}`, bad: true},
		// repair_parallelism: name or wire name, any case, trimmed
		{body: `{"repair_parallelism":"parallel"}`, want: e{RepairParallelism: &par}},
		{body: `{"repair_parallelism":" Parallel"}`, want: e{RepairParallelism: &par}},
		{body: `{"repair_parallelism":"dc_parallel"}`, want: e{RepairParallelism: &dc}},
		{body: `{"repair_parallelism":"DATACENTER_AWARE"}`, want: e{RepairParallelism: &dc}},
		{body: `{"repair_parallelism":null}`, want: e{}},
		{body: `{"repair_parallelism":"nope"}`, bad: true},
		{body: `{"repair_parallelism":""}`, bad: true},
		{body: `{"repair_parallelism":true}`, bad: true},
		{body: `{"repair_parallelism":0}`, bad: true},
		// malformed documents
		{body: `{"owner":"me"`, bad: true},
		{body: `{"owner":"me",}`, bad: true},
		{body: `{"owner":"me"} x`, bad: true},
		{body: `{"owner":"me"}{}`, bad: true},
		{body: `{"owner":"me"}/* c */`, bad: true},
		{body: `{'owner':'me'}`, bad: true},
		{body: `[{"owner":"me"}]`, bad: true},
		{body: `"x"`, bad: true},
		{body: `1`, bad: true},
		{body: ` {"owner":"me"} `, want: e{Owner: ptr("me")}},
	} {
		t.Run(tc.body, func(t *testing.T) {
			got, isNull, err := decodeEditableRepairSchedule([]byte(tc.body))
			if tc.bad {
				if err == nil {
					t.Errorf("accepted: %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if isNull != tc.isNull {
				t.Errorf("isNull = %v", isNull)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got  %s\nwant %s", fmtEditable(got), fmtEditable(tc.want))
			}
		})
	}
}

// fmtEditable prints the supplied fields of e.
func fmtEditable(e core.EditableRepairSchedule) string {
	s := "{"
	add := func(name string, set bool, v func() any) {
		if set {
			s += fmt.Sprintf(" %s=%v", name, v())
		}
	}
	add("owner", e.Owner != nil, func() any { return fmt.Sprintf("%q", *e.Owner) })
	add("parallelism", e.RepairParallelism != nil, func() any { return *e.RepairParallelism })
	add("intensity", e.Intensity != nil, func() any { return *e.Intensity })
	add("days", e.DaysBetween != nil, func() any { return *e.DaysBetween })
	add("segments", e.SegmentCountPerNode != nil, func() any { return *e.SegmentCountPerNode })
	add("threshold", e.PercentUnrepairedThreshold != nil, func() any { return *e.PercentUnrepairedThreshold })
	add("adaptive", e.Adaptive != nil, func() any { return *e.Adaptive })
	return s + " }"
}

func TestEditableRepairSchedule_decodeNaNGoExtra(t *testing.T) {
	got, _, err := decodeEditableRepairSchedule([]byte(`{"intensity":"NaN"}`))
	if err != nil || got.Intensity == nil || !math.IsNaN(*got.Intensity) {
		t.Errorf("%s %v", fmtEditable(got), err)
	}
}

func TestErrors_writeValidationErrorsGoExtra(t *testing.T) {
	rec := httptest.NewRecorder()
	writeValidationErrors(rec, []string{"a \"b\"", "c<d>"})
	if rec.Code != 422 || rec.Header().Get("Content-Type") != "application/json" ||
		rec.Body.String() != `{"errors":["a \"b\"","c<d>"]}` {
		t.Errorf("%d %q %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body)
	}
}

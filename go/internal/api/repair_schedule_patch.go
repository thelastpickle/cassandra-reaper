package api

// The PATCH /repair_schedule/{id} body: Jackson's reading of EditableRepairSchedule and the bean
// validation Dropwizard runs on it (@NotNull @Valid).
//
// Java member                                  | Go member                        | Notes
// EditableRepairSchedule (Jackson)             | decodeEditableRepairSchedule     | Coercions checked against the live Java (RGO-40 plan, decision 6).
// NullOrNotBlankValidator.isValid              | isNullOrNotBlank                 |
// EditableRepairScheduleValidator.isValid      | isValidEditableRepairSchedule    |
// @Min/@Max on the fields                      | validateEditableRepairSchedule   | Hibernate Validator's MinValidatorForDouble etc.
// JerseyViolationExceptionMapper               | validateEditableRepairSchedule, writeValidationErrors | 422 {"errors":[…]}.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// errUnprocessableJSON is any body Jackson refuses; the handler answers Dropwizard's
// 400 {"code":400,"message":"Unable to process JSON"}.
var errUnprocessableJSON = errors.New("unable to process JSON")

// decodeEditableRepairSchedule reads a PATCH body the way Jackson reads EditableRepairSchedule.
// isNull is true for an empty body or JSON null (Jersey's null entity). Unknown properties are
// ignored (FAIL_ON_UNKNOWN_PROPERTIES is off) and names are case-sensitive; of duplicate names
// the last wins. Scalars are coerced as Jackson does:
//   - owner: a string, or the text of a number or boolean;
//   - integers: a number (a fraction is truncated toward zero; outside int32 fails) or a
//     trimmed decimal string; an empty string is null;
//   - intensity: a number or a trimmed decimal string (NaN and Infinity accepted, no hex or
//     f/d suffix); an empty string is null;
//   - adaptive: a boolean, an integer (non-zero is true) or "true"/"false" in any case; null and
//     "" are false (Java's setter takes a primitive boolean);
//   - repair_parallelism: the enum name or its wire name (dc_parallel), any case, trimmed.
//
// Anything else is errUnprocessableJSON.
func decodeEditableRepairSchedule(body []byte) (e core.EditableRepairSchedule, isNull bool, err error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return e, true, nil
	}
	if trimmed[0] != '{' {
		return e, false, errUnprocessableJSON
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil {
		return e, false, errUnprocessableJSON
	}
	if dec.InputOffset() != int64(len(trimmed)) {
		return e, false, errUnprocessableJSON // trailing content
	}
	for name, raw := range fields {
		var ferr error
		switch name {
		case "owner":
			e.Owner, ferr = jacksonString(raw)
		case "repair_parallelism":
			e.RepairParallelism, ferr = jacksonRepairParallelism(raw)
		case "intensity":
			e.Intensity, ferr = jacksonDouble(raw)
		case "scheduled_days_between":
			e.DaysBetween, ferr = jacksonInteger(raw)
		case "segment_count_per_node":
			e.SegmentCountPerNode, ferr = jacksonInteger(raw)
		case "percent_unrepaired_threshold":
			e.PercentUnrepairedThreshold, ferr = jacksonInteger(raw)
		case "adaptive":
			var b bool
			b, ferr = jacksonPrimitiveBoolean(raw)
			e.Adaptive = &b
		}
		if ferr != nil {
			return core.EditableRepairSchedule{}, false, errUnprocessableJSON
		}
	}
	return e, false, nil
}

// jsonKind is the JSON type of a raw value: '"', 'n' (null), 'b' (boolean), '0' (number), '{'
// or '['.
func jsonKind(raw json.RawMessage) byte {
	switch c := raw[0]; c {
	case '"', '{', '[':
		return c
	case 'n':
		return 'n'
	case 't', 'f':
		return 'b'
	}
	return '0'
}

// javaTrim is Java's String.trim: it removes leading and trailing characters <= ' '.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

// jsonStringValue unquotes a raw JSON string.
func jsonStringValue(raw json.RawMessage) (string, error) {
	var s string
	err := json.Unmarshal(raw, &s)
	return s, err
}

// jacksonString is a String property: scalars become their text, null is nil.
func jacksonString(raw json.RawMessage) (*string, error) {
	switch jsonKind(raw) {
	case 'n':
		return nil, nil
	case '"':
		s, err := jsonStringValue(raw)
		return &s, err
	case '0', 'b':
		s := string(raw)
		return &s, nil
	}
	return nil, errUnprocessableJSON
}

// isJSONIntegerLiteral reports a JSON number without fraction or exponent.
func isJSONIntegerLiteral(lit string) bool { return !strings.ContainsAny(lit, ".eE") }

// jacksonInteger is an Integer property.
func jacksonInteger(raw json.RawMessage) (*int, error) {
	switch jsonKind(raw) {
	case 'n':
		return nil, nil
	case '0':
		lit := string(raw)
		if isJSONIntegerLiteral(lit) {
			n, err := strconv.ParseInt(lit, 10, 32)
			if err != nil {
				return nil, errUnprocessableJSON
			}
			i := int(n)
			return &i, nil
		}
		f, err := strconv.ParseFloat(lit, 64)
		if err != nil || f < math.MinInt32 || f > math.MaxInt32 {
			return nil, errUnprocessableJSON
		}
		i := int(math.Trunc(f))
		return &i, nil
	case '"':
		s, err := jsonStringValue(raw)
		if err != nil {
			return nil, err
		}
		s = javaTrim(s)
		if s == "" {
			return nil, nil
		}
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return nil, errUnprocessableJSON
		}
		i := int(n)
		return &i, nil
	}
	return nil, errUnprocessableJSON
}

// jacksonDecimal is the decimal text Jackson's string-to-double conversion accepts.
var jacksonDecimal = regexp.MustCompile(`^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)

// jacksonDouble is a Double property.
func jacksonDouble(raw json.RawMessage) (*float64, error) {
	switch jsonKind(raw) {
	case 'n':
		return nil, nil
	case '0':
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return nil, errUnprocessableJSON
		}
		return &f, nil
	case '"':
		s, err := jsonStringValue(raw)
		if err != nil {
			return nil, err
		}
		s = javaTrim(s)
		var f float64
		switch {
		case s == "":
			return nil, nil
		case s == "NaN":
			f = math.NaN()
		case s == "Infinity" || s == "INF":
			f = math.Inf(1)
		case s == "-Infinity" || s == "-INF":
			f = math.Inf(-1)
		case jacksonDecimal.MatchString(s):
			f, err = strconv.ParseFloat(s, 64)
			if err != nil && !errors.Is(err, strconv.ErrRange) {
				return nil, errUnprocessableJSON
			}
		default:
			return nil, errUnprocessableJSON
		}
		return &f, nil
	}
	return nil, errUnprocessableJSON
}

// jacksonPrimitiveBoolean is a property with a primitive boolean setter.
func jacksonPrimitiveBoolean(raw json.RawMessage) (bool, error) {
	switch jsonKind(raw) {
	case 'n':
		return false, nil
	case 'b':
		return string(raw) == "true", nil
	case '0':
		lit := string(raw)
		if !isJSONIntegerLiteral(lit) {
			return false, errUnprocessableJSON
		}
		return strings.Trim(lit, "-0") != "", nil
	case '"':
		s, err := jsonStringValue(raw)
		if err != nil {
			return false, err
		}
		switch s = javaTrim(s); {
		case s == "":
			return false, nil
		case strings.EqualFold(s, "true"):
			return true, nil
		case strings.EqualFold(s, "false"):
			return false, nil
		}
	}
	return false, errUnprocessableJSON
}

// jacksonRepairParallelism is the RepairParallelism property: Jackson matches the constant name
// or its toString (the wire name), case-insensitively.
func jacksonRepairParallelism(raw json.RawMessage) (*core.RepairParallelism, error) {
	switch jsonKind(raw) {
	case 'n':
		return nil, nil
	case '"':
		s, err := jsonStringValue(raw)
		if err != nil {
			return nil, err
		}
		s = javaTrim(s)
		for _, p := range []core.RepairParallelism{core.RepairParallelismSequential, core.RepairParallelismParallel, core.RepairParallelismDatacenterAware} {
			if strings.EqualFold(s, p.String()) || strings.EqualFold(s, p.Name()) {
				return &p, nil
			}
		}
	}
	return nil, errUnprocessableJSON
}

// isNullOrNotBlank is the @NullOrNotBlank check: null, or not empty once trimmed.
//
// Java: NullOrNotBlankValidator.isValid
func isNullOrNotBlank(value *string) bool {
	return value == nil || len(javaTrim(*value)) > 0
}

// isValidEditableRepairSchedule is the class-level check: at least one of owner, parallelism,
// intensity, days between and segment count is supplied (adaptive and the threshold don't count).
//
// Java: EditableRepairScheduleValidator.isValid
func isValidEditableRepairSchedule(e core.EditableRepairSchedule) bool {
	return e.Owner != nil ||
		e.RepairParallelism != nil ||
		e.Intensity != nil ||
		e.DaysBetween != nil ||
		e.SegmentCountPerNode != nil
}

// validateEditableRepairSchedule returns Dropwizard's messages for every constraint e violates,
// "<property> <message>" for a field and "The request body <message>" for the class, sorted.
//
// Java's order is the iteration order of Hibernate's violation HashSet, which changes from one
// request to the next (checked on the live Java); Go sorts the messages so its answer is stable.
func validateEditableRepairSchedule(e core.EditableRepairSchedule) []string {
	var msgs []string
	if !isNullOrNotBlank(e.Owner) {
		msgs = append(msgs, "owner must not be empty if it is provided")
	}
	if e.Intensity != nil {
		// Hibernate compares doubles with Double.compare, so -0.0 < 0, and NaN fails both.
		x := *e.Intensity
		if math.IsNaN(x) || x < 0 || (x == 0 && math.Signbit(x)) {
			msgs = append(msgs, "intensity must be greater than or equal to 0")
		}
		if math.IsNaN(x) || x > 1 {
			msgs = append(msgs, "intensity must be less than or equal to 1")
		}
	}
	checkInt := func(name string, v *int, minimum, maximum int) {
		switch {
		case v == nil:
		case *v < minimum:
			msgs = append(msgs, fmt.Sprintf("%s must be greater than or equal to %d", name, minimum))
		case *v > maximum:
			msgs = append(msgs, fmt.Sprintf("%s must be less than or equal to %d", name, maximum))
		}
	}
	checkInt("daysBetween", e.DaysBetween, 0, 31)
	checkInt("segmentCountPerNode", e.SegmentCountPerNode, 0, 1000)
	checkInt("percentUnrepairedThreshold", e.PercentUnrepairedThreshold, -1, 99)
	if !isValidEditableRepairSchedule(e) {
		msgs = append(msgs, "The request body must contain at least one valid field value")
	}
	slices.Sort(msgs)
	return msgs
}

// validationErrors is Dropwizard's ValidationErrorMessage.
type validationErrors struct {
	Errors []string `json:"errors"`
}

// writeValidationErrors answers Dropwizard's 422 for bean-validation failures:
// {"errors":[…]} with Content-Type application/json.
func writeValidationErrors(w http.ResponseWriter, msgs []string) {
	body, _ := marshalJSON(validationErrors{Errors: msgs}) // cannot fail
	writeBody(w, http.StatusUnprocessableEntity, "application/json", body)
}

package view

// Java member                            | Go member                  | Notes
// RepairSegment (serialised by getters)  | RepairSegmentJSON          | GET /repair_run/{id}/segments returns the core objects; Jackson writes the getters in this order.
// getId, getRunId, getRepairUnitId       | id, runId, repairUnitId    | Zero UUID is null.
// getTokenRange (Segment)                | tokenRange                 | baseRange, tokenRanges, replicas; RingRange as start, end (isWrapping is @JsonIgnore). Tokens are JSON integers of any size; a nil token is null.
// getStartToken, getEndToken             | (none)                     | @JsonIgnore.
// getFailCount, getState                 | failCount, state           | State by name.
// getCoordinatorHost                     | coordinatorHost            | "" is null.
// getStartTime, getEndTime (Joda)        | startTime, endTime         | Epoch milliseconds (Dropwizard keeps WRITE_DATES_AS_TIMESTAMPS), null when unset.
// getReplicas (ConcurrentHashMap)        | replicas                   | Sorted keys (Java: hash order); nil is {}.
// getHostID                              | hostID                     | Zero UUID is null.

import (
	"math/big"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// RepairSegmentJSON writes a core.RepairSegment as Java's Jackson does.
type RepairSegmentJSON struct {
	Segment core.RepairSegment
}

// NewRepairSegmentJSON wraps seg for the segments endpoint.
func NewRepairSegmentJSON(seg core.RepairSegment) RepairSegmentJSON {
	return RepairSegmentJSON{Segment: seg}
}

// MarshalJSON writes the getters in Jackson's order.
func (r RepairSegmentJSON) MarshalJSON() ([]byte, error) {
	s := r.Segment
	o := newObject()
	o.raw("id", appendUUID(nil, s.ID))
	o.raw("runId", appendUUID(nil, s.RunID))
	o.raw("repairUnitId", appendUUID(nil, s.RepairUnitID))
	o.raw("tokenRange", appendSegment(nil, s.TokenRange))
	o.int("failCount", int64(s.FailCount))
	o.str("state", s.State.String())
	if s.CoordinatorHost == "" {
		o.raw("coordinatorHost", []byte("null"))
	} else {
		o.str("coordinatorHost", s.CoordinatorHost)
	}
	o.raw("startTime", appendEpochMillis(nil, s.StartTime))
	o.raw("endTime", appendEpochMillis(nil, s.EndTime))
	o.raw("replicas", appendStringMap(nil, s.Replicas))
	o.raw("hostID", appendUUID(nil, s.HostID))
	return o.bytes(), nil
}

// Java: Segment (getBaseRange, getTokenRanges, getReplicas)
func appendSegment(b []byte, s core.Segment) []byte {
	o := newObject()
	o.raw("baseRange", appendRingRange(nil, s.BaseRange))
	tr := []byte{'['}
	for i, r := range s.TokenRanges {
		if i > 0 {
			tr = append(tr, ',')
		}
		tr = appendRingRange(tr, r)
	}
	o.raw("tokenRanges", append(tr, ']'))
	o.raw("replicas", appendStringMap(nil, s.Replicas))
	return append(b, o.bytes()...)
}

// Java: RingRange (getStart, getEnd)
func appendRingRange(b []byte, r core.RingRange) []byte {
	o := newObject()
	o.raw("start", appendBigInt(nil, r.Start))
	o.raw("end", appendBigInt(nil, r.End))
	return append(b, o.bytes()...)
}

func appendBigInt(b []byte, x *big.Int) []byte {
	if x == nil {
		return append(b, "null"...)
	}
	return x.Append(b, 10)
}

package view

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func TestPercentRepairedMetric_jsonGoExtra(t *testing.T) {
	id := core.MustParseUUID("75cd6050-f95b-11f1-8eb2-f95e190d5177")
	got, err := marshalNoEscape(NewPercentRepairedMetrics([]core.PercentRepairedMetric{
		{Cluster: "c", Node: "127.0.0.1", RepairScheduleID: id, KeyspaceName: "ks", TableName: "t<1>", PercentRepaired: 42},
		{Cluster: "c", Node: "n2"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"cluster":"c","node":"127.0.0.1","repairScheduleId":"75cd6050-f95b-11f1-8eb2-f95e190d5177","keyspaceName":"ks","tableName":"t<1>","percentRepaired":42},` +
		`{"cluster":"c","node":"n2","repairScheduleId":null,"keyspaceName":"","tableName":"","percentRepaired":0}]`
	if string(got) != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got, _ := marshalNoEscape(NewPercentRepairedMetrics(nil)); string(got) != "[]" {
		t.Errorf("empty: %s", got)
	}
}

// marshalNoEscape encodes v as api.writeJSON does: no HTML escaping, no trailing newline.
func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	err := enc.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), err
}

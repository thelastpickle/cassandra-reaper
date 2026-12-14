package mgmtapi

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestNewClient_nilHTTPClient(t *testing.T) {
	c, err := NewClient("http://127.0.0.1:8080", nil)
	if err == nil || c != nil {
		t.Fatalf("NewClient(nil) = %v, %v; want nil, error", c, err)
	}
}

func TestNewClient_config(t *testing.T) {
	hc := &http.Client{}
	c, err := NewClient("https://10.0.0.1:8080", hc)
	if err != nil {
		t.Fatal(err)
	}
	cfg := c.GetConfig()
	if cfg.HTTPClient != hc {
		t.Error("HTTPClient is not the caller's client")
	}
	if len(cfg.Servers) != 1 || cfg.Servers[0].URL != "https://10.0.0.1:8080" {
		t.Errorf("Servers = %+v", cfg.Servers)
	}
	if cfg.UserAgent != "cassandra-reaper-go" {
		t.Errorf("UserAgent = %q", cfg.UserAgent)
	}
}

func TestNewClient_usesCallerTransport(t *testing.T) {
	var gotUA string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.UserAgent()
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "4.0.11")
	}))
	defer srv.Close()
	ctx := context.Background()

	// The server's own client trusts its certificate: the request goes through.
	c, err := NewClient(srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	v, _, err := c.DefaultAPI.GetReleaseVersion(ctx).Execute()
	if err != nil {
		t.Fatalf("with the server's client: %v", err)
	}
	if v != "4.0.11" || gotUA != "cassandra-reaper-go" {
		t.Errorf("version %q, user agent %q", v, gotUA)
	}

	// A plain client does not trust it: the TLS handshake fails, proving the
	// caller's transport is the one used.
	c, err = NewClient(srv.URL, &http.Client{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = c.DefaultAPI.GetReleaseVersion(ctx).Execute()
	var unknownAuthority x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuthority) {
		t.Fatalf("with a plain client: err = %v, want x509.UnknownAuthorityError", err)
	}
}

// wireServer answers one expected request with a canned response and records the request.
type wireServer struct {
	t           *testing.T
	method      string
	path        string
	query       map[string]string
	contentType string
	response    string
	body        []byte // request body received
}

func (s *wireServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != s.method || r.URL.Path != s.path {
		s.t.Errorf("request %s %s, want %s %s", r.Method, r.URL.Path, s.method, s.path)
	}
	q := map[string]string{}
	for k, v := range r.URL.Query() {
		q[k] = v[0]
	}
	if len(q) != 0 || len(s.query) != 0 {
		if !reflect.DeepEqual(q, s.query) {
			s.t.Errorf("query = %v, want %v", q, s.query)
		}
	}
	s.body, _ = io.ReadAll(r.Body)
	w.Header().Set("Content-Type", s.contentType)
	_, _ = io.WriteString(w, s.response)
}

func newWireClient(t *testing.T, s *wireServer) *APIClient {
	t.Helper()
	s.t = t
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClient_wireShapes(t *testing.T) {
	ctx := context.Background()

	t.Run("GetEndpointStates", func(t *testing.T) {
		// The server wraps the rows in a JAX-RS Entity serialized by Jackson, so MediaType's
		// wildcard flags arrive as booleans (the spec says string).
		s := &wireServer{method: "GET", path: "/api/v0/metadata/endpoints", contentType: "application/json",
			response: `{"entity":[{"ENDPOINT_IP":"10.0.0.1","DC":"dc1","IS_LOCAL":"true","RELEASE_VERSION":"4.0.11"},` +
				`{"ENDPOINT_IP":"10.0.0.2","DC":"dc2","IS_LOCAL":"false"}],"variant":{"language":null,"mediaType":{"type":"application","subtype":"json","parameters":{},"wildcardType":false,"wildcardSubtype":false},"encoding":null,"languageString":null},"annotations":[],"mediaType":{"type":"application","subtype":"json","parameters":{},"wildcardType":false,"wildcardSubtype":false},"language":null,"encoding":null}`}
		got, _, err := newWireClient(t, s).DefaultAPI.GetEndpointStates(ctx).Execute()
		if err != nil {
			t.Fatal(err)
		}
		want := []map[string]string{
			{"ENDPOINT_IP": "10.0.0.1", "DC": "dc1", "IS_LOCAL": "true", "RELEASE_VERSION": "4.0.11"},
			{"ENDPOINT_IP": "10.0.0.2", "DC": "dc2", "IS_LOCAL": "false"},
		}
		if !reflect.DeepEqual(got.Entity, want) {
			t.Errorf("entity = %v", got.Entity)
		}
	})

	t.Run("GetRangeToEndpointMapV2", func(t *testing.T) {
		s := &wireServer{method: "GET", path: "/api/v2/tokens/rangetoendpoint",
			query: map[string]string{"keyspaceName": "ks1"}, contentType: "application/json",
			response: `{"token_range_to_endpoints":[` +
				`{"tokens":[-9223372036854775808,-3074457345618258603],"endpoints":["10.0.0.1","10.0.0.2"]},` +
				`{"tokens":[-3074457345618258603,9223372036854775807],"endpoints":["10.0.0.2"]}]}`}
		got, _, err := newWireClient(t, s).DefaultAPI.GetRangeToEndpointMapV2(ctx).KeyspaceName("ks1").Execute()
		if err != nil {
			t.Fatal(err)
		}
		r := got.TokenRangeToEndpoints
		if len(r) != 2 {
			t.Fatalf("ranges = %v", r)
		}
		// Exact int64 values: a float64 detour would lose the low digits.
		if !slices.Equal(r[0].Tokens, []int64{-9223372036854775808, -3074457345618258603}) ||
			!slices.Equal(r[1].Tokens, []int64{-3074457345618258603, 9223372036854775807}) {
			t.Errorf("tokens = %v, %v", r[0].Tokens, r[1].Tokens)
		}
		if !slices.Equal(r[0].Endpoints, []string{"10.0.0.1", "10.0.0.2"}) || !slices.Equal(r[1].Endpoints, []string{"10.0.0.2"}) {
			t.Errorf("endpoints = %v, %v", r[0].Endpoints, r[1].Endpoints)
		}
	})

	t.Run("PutRepairV2", func(t *testing.T) {
		s := &wireServer{method: "PUT", path: "/api/v2/repairs", contentType: "application/json",
			response: `{"repair_id":"repair-1234"}`}
		req := NewRepairRequest("ks1")
		req.SetTables([]string{"t1", "t2"})
		req.SetFullRepair(true)
		req.SetAssociatedTokens([]RingRange{{Start: -9223372036854775808, End: 42}})
		req.SetRepairParallelism("dc_parallel")
		req.SetDatacenters([]string{"dc1"})
		req.SetRepairThreadCount(2)
		got, _, err := newWireClient(t, s).DefaultAPI.PutRepairV2(ctx).RepairRequest(*req).Execute()
		if err != nil {
			t.Fatal(err)
		}
		if got.RepairId != "repair-1234" {
			t.Errorf("repair_id = %q", got.RepairId)
		}
		var sent map[string]json.RawMessage
		if err := json.Unmarshal(s.body, &sent); err != nil {
			t.Fatalf("body %s: %v", s.body, err)
		}
		want := map[string]string{
			"keyspace":            `"ks1"`,
			"tables":              `["t1","t2"]`,
			"full_repair":         `true`,
			"associated_tokens":   `[{"end":42,"start":-9223372036854775808}]`,
			"repair_parallelism":  `"dc_parallel"`,
			"datacenters":         `["dc1"]`,
			"repair_thread_count": `2`,
		}
		if len(sent) != len(want) {
			t.Errorf("body keys = %s", s.body)
		}
		for k, v := range want {
			if string(sent[k]) != v {
				t.Errorf("body %s = %s, want %s", k, sent[k], v)
			}
		}
	})

	t.Run("PutRepairV2_onlyKeyspace", func(t *testing.T) {
		s := &wireServer{method: "PUT", path: "/api/v2/repairs", contentType: "application/json",
			response: `{"repair_id":"r"}`}
		if _, _, err := newWireClient(t, s).DefaultAPI.PutRepairV2(ctx).RepairRequest(*NewRepairRequest("ks1")).Execute(); err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(s.body)) != `{"keyspace":"ks1"}` {
			t.Errorf("body = %s", s.body)
		}
	})

	t.Run("GetJobStatus", func(t *testing.T) {
		s := &wireServer{method: "GET", path: "/api/v0/ops/executor/job",
			query: map[string]string{"job_id": "repair-1234"}, contentType: "application/json",
			response: `{"id":"repair-1234","type":"repair","status":"COMPLETED","submit_time":"1700000000000","end_time":"1700000005000",` +
				`"error":null,"status_changes":[{"status":"COMPLETE","change_time":"1700000005000","message":"done"}]}`}
		got, _, err := newWireClient(t, s).DefaultAPI.GetJobStatus(ctx).JobId("repair-1234").Execute()
		if err != nil {
			t.Fatal(err)
		}
		if got.GetId() != "repair-1234" || got.GetStatus() != "COMPLETED" || got.GetType() != "repair" ||
			got.GetSubmitTime() != "1700000000000" || got.GetEndTime() != "1700000005000" {
			t.Errorf("job = %+v", got)
		}
		// The server writes submit_time, end_time and change_time as JSON strings (Jackson
		// ToStringSerializer); see httpproxy/testdata/job_status_repair.json.
		if len(got.StatusChanges) != 1 || got.StatusChanges[0].GetChangeTime() != "1700000005000" ||
			got.StatusChanges[0].GetStatus() != "COMPLETE" || got.StatusChanges[0].GetMessage() != "done" {
			t.Errorf("status_changes = %+v", got.StatusChanges)
		}
	})

	t.Run("GetReleaseVersion", func(t *testing.T) {
		s := &wireServer{method: "GET", path: "/api/v0/metadata/versions/release", contentType: "text/plain",
			response: "4.0.11"}
		got, _, err := newWireClient(t, s).DefaultAPI.GetReleaseVersion(ctx).Execute()
		if err != nil {
			t.Fatal(err)
		}
		if got != "4.0.11" {
			t.Errorf("version = %q", got)
		}
	})
}

// defaultAPISurface lists the operations Reaper calls. If a regeneration drops one, this file
// stops compiling.
type defaultAPISurface interface {
	DeleteRepairsV2(ctx context.Context) ApiDeleteRepairsV2Request
	GetCompactions(ctx context.Context) ApiGetCompactionsRequest
	GetEndpointStates(ctx context.Context) ApiGetEndpointStatesRequest
	GetJobStatus(ctx context.Context) ApiGetJobStatusRequest
	GetRangeToEndpointMapV2(ctx context.Context) ApiGetRangeToEndpointMapV2Request
	GetReleaseVersion(ctx context.Context) ApiGetReleaseVersionRequest
	ListKeyspaces(ctx context.Context) ApiListKeyspacesRequest
	ListTables(ctx context.Context) ApiListTablesRequest
	ListTablesV1(ctx context.Context) ApiListTablesV1Request
	PutRepairV2(ctx context.Context) ApiPutRepairV2Request
}

func TestClient_compileSurface(t *testing.T) {
	c, err := NewClient("http://127.0.0.1:8080", &http.Client{})
	if err != nil {
		t.Fatal(err)
	}
	var _ defaultAPISurface = c.DefaultAPI
}

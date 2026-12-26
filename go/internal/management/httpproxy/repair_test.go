package httpproxy

// Port of HttpCassandraManagementProxyTest's trigger, poller and notification cases, then the
// plan's review-focus cases. Java swaps a repair's executor for a direct one so the handler runs
// on the test thread; here the handler runs on the repair's own goroutine and the tests wait for
// it with flush (a task queued behind every earlier one).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
)

const waitTimeout = 5 * time.Second

// repairAPI is an httptest.Server for PUT /api/v2/repairs and GET /api/v0/ops/executor/job.
// Its responses can change between poll passes; every setter and the recorded state are locked.
type repairAPI struct {
	t   *testing.T
	srv *httptest.Server

	mu        sync.Mutex
	putResp   response
	putBodies [][]byte
	jobs      map[string]response
	jobCalls  []string
	jobTimes  []time.Time
	onJob     func(jobID string) // called before answering, without the lock
}

func newRepairAPI(t *testing.T) *repairAPI {
	t.Helper()
	a := &repairAPI{t: t, jobs: map[string]response{}}
	a.repairID("repair-1")
	a.srv = httptest.NewServer(http.HandlerFunc(a.serve))
	t.Cleanup(a.srv.Close)
	return a
}

func (a *repairAPI) serve(w http.ResponseWriter, r *http.Request) {
	var resp response
	switch {
	case r.Method == http.MethodPut && r.URL.Path == "/api/v2/repairs":
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		a.mu.Lock()
		a.putBodies = append(a.putBodies, buf.Bytes())
		resp = a.putResp
		a.mu.Unlock()
	case r.Method == http.MethodGet && r.URL.Path == "/api/v0/ops/executor/job":
		jobID := r.URL.Query().Get("job_id")
		a.mu.Lock()
		a.jobCalls = append(a.jobCalls, jobID)
		a.jobTimes = append(a.jobTimes, time.Now())
		hook := a.onJob
		a.mu.Unlock()
		if hook != nil {
			hook(jobID)
		}
		a.mu.Lock()
		var ok bool
		resp, ok = a.jobs[jobID]
		a.mu.Unlock()
		if !ok {
			a.t.Errorf("unexpected job status request for %q", jobID)
			http.NotFound(w, r)
			return
		}
	default:
		a.t.Errorf("unexpected request %s %s", r.Method, r.URL)
		http.NotFound(w, r)
		return
	}
	if resp.contentType != "" {
		w.Header().Set("Content-Type", resp.contentType)
	}
	w.WriteHeader(resp.status)
	_, _ = w.Write(resp.body)
}

func jsonResponse(t *testing.T, v any) response {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return response{status: http.StatusOK, contentType: "application/json", body: b}
}

// repairID makes PUT /api/v2/repairs answer {"repair_id": id}.
func (a *repairAPI) repairID(id string) {
	a.putRaw(jsonResponse(a.t, map[string]string{"repair_id": id}))
}

func (a *repairAPI) putRaw(r response) {
	a.mu.Lock()
	a.putResp = r
	a.mu.Unlock()
}

func (a *repairAPI) job(jobID string, job any) {
	a.jobRaw(jobID, jsonResponse(a.t, job))
}

func (a *repairAPI) jobRaw(jobID string, r response) {
	a.mu.Lock()
	a.jobs[jobID] = r
	a.mu.Unlock()
}

func (a *repairAPI) setOnJob(f func(string)) {
	a.mu.Lock()
	a.onJob = f
	a.mu.Unlock()
}

func (a *repairAPI) lastBody() []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.putBodies) == 0 {
		a.t.Fatal("no PUT /api/v2/repairs request")
	}
	return a.putBodies[len(a.putBodies)-1]
}

func (a *repairAPI) jobCallCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.jobCalls)
}

func (a *repairAPI) jobCallsFor(jobID string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, c := range a.jobCalls {
		if c == jobID {
			n++
		}
	}
	return n
}

func (a *repairAPI) proxy() *Proxy {
	a.t.Helper()
	c, err := mgmtapi.NewClient(a.srv.URL, a.srv.Client())
	if err != nil {
		a.t.Fatal(err)
	}
	return New("localhost", c, nil)
}

// statusJob is a Job payload with the given id and status changes.
func statusJob(id string, statuses ...string) map[string]any {
	changes := make([]map[string]string, 0, len(statuses))
	for _, s := range statuses {
		changes = append(changes, map[string]string{"status": s, "message": ""})
	}
	return map[string]any{"id": id, "status_changes": changes}
}

type event struct {
	repairNo int
	progress *management.ProgressEventType
	message  string
	proxy    management.CassandraManagementProxy
}

// recorder is a RepairStatusHandler that records its calls.
type recorder struct {
	mu     sync.Mutex
	events []event
}

func (r *recorder) Handle(repairNo int, progress *management.ProgressEventType, message string, proxy management.CassandraManagementProxy) {
	r.mu.Lock()
	r.events = append(r.events, event{repairNo, progress, message, proxy})
	r.mu.Unlock()
}

func (r *recorder) calls() []event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]event(nil), r.events...)
}

// flush waits until every notification already queued for repairNo has been handled.
func flush(t *testing.T, p *Proxy, repairNo int) {
	t.Helper()
	p.mu.Lock()
	e := p.repairStatusExecutors[repairNo]
	p.mu.Unlock()
	if e == nil {
		t.Fatalf("no executor for repair %d", repairNo)
	}
	done := make(chan struct{})
	if err := e.submit(func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(waitTimeout):
		t.Fatalf("repair %d notifications not handled in time", repairNo)
	}
}

func notificationCount(t *testing.T, p *Proxy, jobID string) int {
	t.Helper()
	p.mu.Lock()
	tr := p.jobTracker[jobID]
	p.mu.Unlock()
	if tr == nil {
		t.Fatalf("job %s not tracked", jobID)
	}
	return int(tr.latestNotificationCount.Load())
}

func trackedSizes(p *Proxy) (jobs, handlers, executors int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.jobTracker), len(p.repairStatusHandlers), len(p.repairStatusExecutors)
}

// captureLogs collects slog output for the rest of the test.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	loggingtest.Capture(t, slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return buf
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) requireContains(t *testing.T, s string) {
	t.Helper()
	if !strings.Contains(b.String(), s) {
		t.Errorf("logs do not contain %q:\n%s", s, b.String())
	}
}

func rng(start, end int64) core.RingRange {
	return core.RingRange{Start: big.NewInt(start), End: big.NewInt(end)}
}

// trigger is triggerRepair with the arguments every Java case uses: keyspace "ks", PARALLEL,
// tables {"table"}, no datacenters, 1 thread.
func trigger(t *testing.T, p *Proxy, repairType core.RepairType, h management.RepairStatusHandler, tokens []core.RingRange) int {
	t.Helper()
	n, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, []string{"table"}, repairType, nil, h, tokens, 1)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func requireJSONEqual(t *testing.T, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("body %s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("body = %s\nwant   %s", got, want)
	}
}

// Verify all the maps are correctly updated in the triggerRepair and removeRepairHandler which
// get called from other classes
func TestHttpCassandraManagementProxy_testRepairProcessMapHandlers(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-123456789")
	p := api.proxy()

	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, &recorder{}, nil)

	if repairNo != 123456789 {
		t.Errorf("repairNo = %d", repairNo)
	}
	jobs, handlers, executors := trackedSizes(p)
	if jobs != 1 || handlers != 1 || executors != 1 {
		t.Errorf("sizes = %d %d %d, want 1 1 1", jobs, handlers, executors)
	}
	if n := notificationCount(t, p, fmt.Sprintf("repair-%d", repairNo)); n != 0 {
		t.Errorf("latestNotificationCount = %d", n)
	}
	p.mu.Lock()
	_, ok := p.repairStatusHandlers[repairNo]
	p.mu.Unlock()
	if !ok {
		t.Error("handler not registered under repairNo")
	}

	p.RemoveRepairStatusHandler(repairNo)
	if jobs, handlers, executors := trackedSizes(p); jobs != 0 || handlers != 0 || executors != 0 {
		t.Errorf("sizes after removal = %d %d %d, want 0 0 0", jobs, handlers, executors)
	}
}

func TestHttpCassandraManagementProxy_testTriggerRepairTokenRanges(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-123456789")
	p := api.proxy()
	tokens := []core.RingRange{rng(-10, 10)}

	trigger(t, p, core.RepairTypeIncremental, &recorder{}, tokens)
	requireJSONEqual(t, api.lastBody(), `{"keyspace":"ks","repair_parallelism":"parallel","tables":["table"],
		"full_repair":false,"repair_thread_count":1,"associated_tokens":[]}`)

	trigger(t, p, core.RepairTypeSubrangeIncremental, &recorder{}, tokens)
	requireJSONEqual(t, api.lastBody(), `{"keyspace":"ks","repair_parallelism":"parallel","tables":["table"],
		"full_repair":false,"repair_thread_count":1,"associated_tokens":[{"start":-10,"end":10}]}`)
}

func TestHttpCassandraManagementProxy_testNotificationsTracker(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-123456789")
	p := api.proxy()
	h := &recorder{}

	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	requireJSONEqual(t, api.lastBody(), `{"keyspace":"ks","repair_parallelism":"parallel","tables":["table"],
		"full_repair":true,"repair_thread_count":1,"associated_tokens":[]}`)

	api.job("repair-123456789", statusJob("repair-123456789", "START"))
	p.notificationsTracker(ctx)
	flush(t, p, repairNo)

	jobID := fmt.Sprintf("repair-%d", repairNo)
	if jobs, _, _ := trackedSizes(p); jobs != 1 {
		t.Errorf("jobTracker size = %d", jobs)
	}
	if n := notificationCount(t, p, jobID); n != 1 {
		t.Errorf("latestNotificationCount = %d, want 1", n)
	}
	if n := api.jobCallCount(); n != 1 {
		t.Errorf("getJobStatus calls = %d, want 1", n)
	}
	if n := len(h.calls()); n != 1 {
		t.Errorf("handler calls = %d, want 1", n)
	}

	api.job("repair-123456789", statusJob("repair-123456789", "START", "COMPLETE"))
	p.notificationsTracker(ctx)
	flush(t, p, repairNo)
	if n := notificationCount(t, p, jobID); n != 2 {
		t.Errorf("latestNotificationCount = %d, want 2", n)
	}
	calls := h.calls()
	if len(calls) != 2 {
		t.Fatalf("handler calls = %d, want 2", len(calls))
	}
	// Java's dispatchNotification arguments: handle(repairNo, Optional.of(progressType), message, this).
	for i, want := range []management.ProgressEventType{management.ProgressEventStart, management.ProgressEventComplete} {
		c := calls[i]
		if c.repairNo != repairNo || c.progress == nil || *c.progress != want || c.message != "" || c.proxy != management.CassandraManagementProxy(p) {
			t.Errorf("call %d = %+v, want progress %v", i, c, want)
		}
	}
}

// Reproduces the cleanup race: the poller commits to a jobTracker entry then blocks on the HTTP
// response; concurrently, RemoveRepairStatusHandler removes the executor. When the poller resumes,
// the executor lookup finds nothing. The pass must return normally, and a later repair must still
// get its notifications.
func TestHttpCassandraManagementProxy_testNotificationsTrackerSurvivesRaceWithRemoveHandler(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-999")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	api.job("repair-999", statusJob("repair-999", "START"))

	pollerReady := make(chan struct{})
	cleanupDone := make(chan struct{})
	var once sync.Once
	api.setOnJob(func(jobID string) {
		if jobID == "repair-999" {
			once.Do(func() { close(pollerReady) })
			<-cleanupDone
		}
	})

	pollerPanic := make(chan any, 1)
	pollerDone := make(chan struct{})
	go func() {
		defer close(pollerDone)
		defer func() { pollerPanic <- recover() }()
		p.notificationsTracker(ctx)
	}()
	go func() {
		<-pollerReady
		p.RemoveRepairStatusHandler(repairNo)
		close(cleanupDone)
	}()

	select {
	case <-pollerDone:
	case <-time.After(waitTimeout):
		t.Fatal("poller still running")
	}
	if r := <-pollerPanic; r != nil {
		t.Fatalf("notificationsTracker panicked: %v", r)
	}
	if n := len(h.calls()); n != 0 {
		t.Errorf("removed repair's handler called %d times", n)
	}

	// Confirm the tracker still delivers events correctly on a subsequent invocation.
	api.setOnJob(nil)
	api.repairID("repair-1000")
	h2 := &recorder{}
	repairNo2 := trigger(t, p, core.RepairTypeSubrangeFull, h2, nil)
	api.job("repair-1000", statusJob("repair-1000", "START"))
	p.notificationsTracker(ctx)
	flush(t, p, repairNo2)
	if n := len(h2.calls()); n != 1 {
		t.Errorf("second handler calls = %d, want 1", n)
	}
}

// When the Management API returns a Job whose statusChanges list is null, the poller logs a
// warning and skips that entry.
func TestHttpCassandraManagementProxy_testNotificationsTrackerSkipsJobWithNullStatusChanges(t *testing.T) {
	logs := captureLogs(t)
	api := newRepairAPI(t)
	api.repairID("repair-111")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	api.job("repair-111", map[string]any{"id": "repair-111", "status_changes": nil})

	p.notificationsTracker(ctx)
	flush(t, p, repairNo)

	if n := len(h.calls()); n != 0 {
		t.Errorf("handler calls = %d, want 0", n)
	}
	if n := notificationCount(t, p, "repair-111"); n != 0 {
		t.Errorf("latestNotificationCount = %d, want 0", n)
	}
	logs.requireContains(t, "Job returned null statusChanges in notificationsTracker, skipping")
	logs.requireContains(t, "jobId=repair-111")
}

// An unknown status is skipped with a warning, the count advances past it, and the next
// notification is dispatched normally.
func TestHttpCassandraManagementProxy_testNotificationsTrackerSkipsUnknownProgressEventType(t *testing.T) {
	logs := captureLogs(t)
	api := newRepairAPI(t)
	api.repairID("repair-222")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	api.job("repair-222", statusJob("repair-222", "TOTALLY_UNKNOWN_STATUS_XYZ", "START"))

	p.notificationsTracker(ctx)
	flush(t, p, repairNo)

	if n := notificationCount(t, p, "repair-222"); n != 2 {
		t.Errorf("notification count must advance past both notifications: %d", n)
	}
	calls := h.calls()
	if len(calls) != 1 || *calls[0].progress != management.ProgressEventStart {
		t.Errorf("only the START notification should reach the handler: %+v", calls)
	}
	logs.requireContains(t, "Unknown ProgressEventType, skipping")
	logs.requireContains(t, "status=TOTALLY_UNKNOWN_STATUS_XYZ")
}

// A job whose id does not start with "repair-" (or is too short) is skipped with a warning.
func TestHttpCassandraManagementProxy_testNotificationsTrackerSkipsMalformedJobId(t *testing.T) {
	logs := captureLogs(t)
	api := newRepairAPI(t)
	api.repairID("repair-333")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)

	for _, id := range []any{"bad", "repair-", "xrepair-1", nil} {
		job := statusJob("", "START")
		job["id"] = id
		api.job("repair-333", job)
		p.notificationsTracker(ctx)
	}
	flush(t, p, repairNo)

	if n := len(h.calls()); n != 0 {
		t.Errorf("handler calls = %d, want 0", n)
	}
	if n := notificationCount(t, p, "repair-333"); n != 0 {
		t.Errorf("latestNotificationCount = %d, want 0", n)
	}
	logs.requireContains(t, "Job has malformed id in notificationsTracker, skipping")
	logs.requireContains(t, "id=bad")
	logs.requireContains(t, "id=null")
}

func TestTriggerRepair_javaBodies(t *testing.T) {
	two63 := new(big.Int).Lsh(big.NewInt(1), 63)
	two64 := new(big.Int).Lsh(big.NewInt(1), 64)
	overflow := core.RingRange{
		Start: new(big.Int).Add(two63, big.NewInt(5)),
		End:   new(big.Int).Sub(two64, big.NewInt(1)),
	}
	r1, r2 := rng(-10, 10), rng(100, 200)
	cases := []struct {
		name        string
		parallelism core.RepairParallelism
		tables      []string
		repairType  core.RepairType
		datacenters []string
		tokens      []core.RingRange
		threads     int
	}{
		{"subrange_full", core.RepairParallelismParallel, []string{"t1", "t2"}, core.RepairTypeSubrangeFull, []string{"dc1"}, []core.RingRange{r1, r2}, 1},
		{"incremental", core.RepairParallelismSequential, []string{"t1"}, core.RepairTypeIncremental, nil, []core.RingRange{r1, r2}, 2},
		{"subrange_incremental", core.RepairParallelismDatacenterAware, []string{"t1"}, core.RepairTypeSubrangeIncremental, nil, []core.RingRange{r1}, 4},
		{"no_tables", core.RepairParallelismParallel, []string{}, core.RepairTypeSubrangeFull, nil, []core.RingRange{r1}, 1},
		{"token_overflow", core.RepairParallelismParallel, []string{"t1"}, core.RepairTypeSubrangeFull, nil, []core.RingRange{overflow}, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want, err := os.ReadFile(filepath.Join("testdata", "put_repair_v2_"+c.name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			api := newRepairAPI(t)
			p := api.proxy()
			if _, err := p.TriggerRepair(ctx, "ks", c.parallelism, c.tables, c.repairType, c.datacenters, &recorder{}, c.tokens, c.threads); err != nil {
				t.Fatal(err)
			}
			requireJSONEqual(t, api.lastBody(), string(want))
		})
	}
}

func TestTriggerRepair_subrangeTokens(t *testing.T) {
	tokens := []core.RingRange{rng(-10, 10), rng(10, 20)}
	for _, c := range []struct {
		repairType core.RepairType
		wantTokens string
	}{
		{core.RepairTypeSubrangeFull, `[{"start":-10,"end":10},{"start":10,"end":20}]`},
		{core.RepairTypeSubrangeIncremental, `[{"start":-10,"end":10},{"start":10,"end":20}]`},
		{core.RepairTypeIncremental, `[]`},
	} {
		t.Run(c.repairType.String(), func(t *testing.T) {
			api := newRepairAPI(t)
			p := api.proxy()
			if _, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, []string{"t"}, c.repairType,
				[]string{"dc1", "dc2"}, &recorder{}, tokens, 1); err != nil {
				t.Fatal(err)
			}
			var body map[string]json.RawMessage
			if err := json.Unmarshal(api.lastBody(), &body); err != nil {
				t.Fatal(err)
			}
			requireJSONEqual(t, body["associated_tokens"], c.wantTokens)
			if _, ok := body["datacenters"]; ok {
				t.Errorf("datacenters sent: %s", api.lastBody())
			}
		})
	}
}

func TestTriggerRepair_errors(t *testing.T) {
	cases := map[string]response{
		"500":            {status: http.StatusInternalServerError, contentType: "text/plain", body: []byte("doh!")},
		"empty body":     {status: http.StatusOK, contentType: "application/json"},
		"no repair id":   {status: http.StatusOK, contentType: "application/json", body: []byte(`{}`)},
		"repair-x":       {status: http.StatusOK, contentType: "application/json", body: []byte(`{"repair_id":"repair-x"}`)},
		"repair-":        {status: http.StatusOK, contentType: "application/json", body: []byte(`{"repair_id":"repair-"}`)},
		"bad":            {status: http.StatusOK, contentType: "application/json", body: []byte(`{"repair_id":"bad"}`)},
		"int32 overflow": {status: http.StatusOK, contentType: "application/json", body: []byte(`{"repair_id":"repair-2147483648"}`)},
	}
	for name, resp := range cases {
		t.Run(name, func(t *testing.T) {
			api := newRepairAPI(t)
			api.putRaw(resp)
			p := api.proxy()
			_, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, []string{"t"}, core.RepairTypeSubrangeFull, nil, &recorder{}, nil, 1)
			if err == nil {
				t.Fatal("want error")
			}
			if jobs, handlers, executors := trackedSizes(p); jobs+handlers+executors != 0 {
				t.Errorf("registered %d %d %d after a failed trigger", jobs, handlers, executors)
			}
		})
	}
	t.Run("500 message", func(t *testing.T) {
		api := newRepairAPI(t)
		api.putRaw(cases["500"])
		_, err := api.proxy().TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil, &recorder{}, nil, 1)
		if err == nil || !strings.HasPrefix(err.Error(), "Failed to trigger repair: ") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("nil token", func(t *testing.T) {
		api := newRepairAPI(t)
		p := api.proxy()
		_, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil,
			&recorder{}, []core.RingRange{{Start: big.NewInt(1)}}, 1)
		if err == nil {
			t.Fatal("want error")
		}
		if jobs, handlers, executors := trackedSizes(p); jobs+handlers+executors != 0 {
			t.Errorf("registered %d %d %d after a failed trigger", jobs, handlers, executors)
		}
	})
}

// Java's repairNo parse is Integer.parseInt(jobId.substring(7)): it does not check the prefix.
func TestTriggerRepair_repairNumberParse(t *testing.T) {
	for id, want := range map[string]int{"repair-42": 42, "repair-2147483647": 2147483647, "abcdefg12": 12} {
		api := newRepairAPI(t)
		api.repairID(id)
		p := api.proxy()
		got, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil, &recorder{}, nil, 1)
		if err != nil || got != want {
			t.Errorf("%s: got %d, %v; want %d", id, got, err, want)
		}
		if n := notificationCount(t, p, id); n != 0 {
			t.Errorf("%s: count %d", id, n)
		}
	}
}

// Deviation (decision 2026-12-17): Cassandra answers "repair-0" when there is nothing to repair
// (no session runs, and the segment is marked DONE at once). Java still registers a handler,
// an executor and a job tracker for repair number 0, and never removes them: the first segment
// keeps the handler, every later "repair-0" resets the tracker, and each poll re-delivers the job's
// COMPLETE to that stale handler, which logs "illegal multiple 'COMPLETE'" forever. Go tracks
// nothing for repair number 0.
func TestTriggerRepair_repairZeroIsNotTracked(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-0")
	api.job("repair-0", statusJob("repair-0", "COMPLETE"))
	p := api.proxy()
	first, second := &recorder{}, &recorder{}

	for _, h := range []*recorder{first, second} {
		got, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil, h, nil, 1)
		if err != nil || got != 0 {
			t.Fatalf("TriggerRepair = %d, %v; want 0, nil", got, err)
		}
		p.notificationsTracker(ctx)
	}

	if jobs, handlers, executors := trackedSizes(p); jobs != 0 || handlers != 0 || executors != 0 {
		t.Errorf("tracked jobs, handlers, executors = %d, %d, %d; want none", jobs, handlers, executors)
	}
	if n := api.jobCallCount(); n != 0 {
		t.Errorf("getJobStatus calls = %d, want 0", n)
	}
	if n := len(first.calls()) + len(second.calls()); n != 0 {
		t.Errorf("handler calls = %d, want 0", n)
	}
}

func TestJavaLongValue(t *testing.T) {
	two63 := new(big.Int).Lsh(big.NewInt(1), 63)
	two64 := new(big.Int).Lsh(big.NewInt(1), 64)
	for _, c := range []struct {
		in   *big.Int
		want int64
	}{
		{big.NewInt(0), 0},
		{big.NewInt(-10), -10},
		{big.NewInt(9223372036854775807), 9223372036854775807},
		{big.NewInt(-9223372036854775808), -9223372036854775808},
		{new(big.Int).Add(two63, big.NewInt(5)), -9223372036854775803},
		{new(big.Int).Sub(two64, big.NewInt(1)), -1},
		{two64, 0},
		{new(big.Int).Neg(new(big.Int).Add(two63, big.NewInt(1))), 9223372036854775807},
	} {
		if got := javaLongValue(c.in); got != c.want {
			t.Errorf("javaLongValue(%s) = %d, want %d", c.in, got, c.want)
		}
	}
}

// The trigger response and job recorded from a real Management API. The recording comes from a
// one-node cluster, so Cassandra had nothing to repair and answered "repair-0": the proxy tracks
// nothing for it (see TestTriggerRepair_repairZeroIsNotTracked). The recorded job body is then
// replayed under a non-zero repair number, and its status changes are delivered in order.
func TestNotificationsTracker_recordedJob(t *testing.T) {
	api := newRepairAPI(t)
	b, err := os.ReadFile(filepath.Join("testdata", "put_repair_v2_response.json"))
	if err != nil {
		t.Fatal(err)
	}
	api.putRaw(response{status: http.StatusOK, contentType: "application/json", body: b})
	p := api.proxy()
	if repairNo := trigger(t, p, core.RepairTypeSubrangeFull, &recorder{}, nil); repairNo != 0 {
		t.Fatalf("recorded trigger response gives repair %d, want 0", repairNo)
	}
	if jobs, handlers, executors := trackedSizes(p); jobs+handlers+executors != 0 {
		t.Fatalf("tracked jobs, handlers, executors = %d, %d, %d after repair-0", jobs, handlers, executors)
	}

	jb, err := os.ReadFile(filepath.Join("testdata", "job_status_repair.json"))
	if err != nil {
		t.Fatal(err)
	}
	var recorded mgmtapi.Job
	if err := json.Unmarshal(jb, &recorded); err != nil {
		t.Fatal(err)
	}
	if recorded.GetId() != "repair-0" {
		t.Fatalf("recorded job %q does not match the recorded trigger response", recorded.GetId())
	}
	const jobID = "repair-7"
	jb = bytes.Replace(jb, []byte(`"repair-0"`), []byte(`"`+jobID+`"`), 1)
	api.repairID(jobID)
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	api.jobRaw(jobID, response{status: http.StatusOK, contentType: "application/json", body: jb})

	p.notificationsTracker(ctx)
	flush(t, p, repairNo)

	calls := h.calls()
	if len(calls) != len(recorded.StatusChanges) || len(calls) == 0 {
		t.Fatalf("handler calls = %d, recorded changes = %d", len(calls), len(recorded.StatusChanges))
	}
	for i, sc := range recorded.StatusChanges {
		if calls[i].progress.String() != sc.GetStatus() || calls[i].message != sc.GetMessage() || calls[i].repairNo != repairNo {
			t.Errorf("call %d = %v %q, want %s %q", i, calls[i].progress, calls[i].message, sc.GetStatus(), sc.GetMessage())
		}
	}
}

// Review focus 1: 50 repairs whose jobs grow over several passes in shuffled order. Each handler
// sees its repair's statuses in order, each exactly once, while handlers of different repairs
// interleave freely.
func TestNotificationsTracker_inOrderPerRepairAcrossConcurrentRepairs(t *testing.T) {
	const repairs, length = 50, 8
	api := newRepairAPI(t)
	p := api.proxy()
	statuses := []string{"START", "PROGRESS", "NOTIFICATION", "PROGRESS", "PROGRESS", "SUCCESS", "NOTIFICATION", "COMPLETE"}

	type got struct {
		mu       sync.Mutex
		messages []string
	}
	results := make([]*got, repairs)
	grown := make([]int, repairs)
	for i := range repairs {
		results[i] = &got{}
		r := results[i]
		api.repairID(fmt.Sprintf("repair-%d", i+1))
		n, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil,
			management.RepairStatusHandlerFunc(func(_ int, _ *management.ProgressEventType, message string, _ management.CassandraManagementProxy) {
				time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
				r.mu.Lock()
				r.messages = append(r.messages, message)
				r.mu.Unlock()
			}), nil, 1)
		if err != nil || n != i+1 {
			t.Fatalf("trigger %d: %d %v", i, n, err)
		}
	}
	setJob := func(i int) {
		changes := make([]map[string]string, 0, grown[i])
		for k := range grown[i] {
			changes = append(changes, map[string]string{"status": statuses[k], "message": fmt.Sprintf("r%d-%d", i+1, k)})
		}
		api.job(fmt.Sprintf("repair-%d", i+1), map[string]any{"id": fmt.Sprintf("repair-%d", i+1), "status_changes": changes})
	}
	for i := range repairs {
		setJob(i)
	}
	for pass := 0; ; pass++ {
		done := true
		for _, i := range rand.Perm(repairs) {
			if grown[i] < length {
				grown[i] = min(length, grown[i]+rand.IntN(4))
				setJob(i)
			}
			done = done && grown[i] == length
		}
		p.notificationsTracker(ctx)
		if done || pass > 100 {
			break
		}
	}
	p.notificationsTracker(ctx) // nothing new: must deliver nothing twice
	for i := range repairs {
		flush(t, p, i+1)
		want := make([]string, length)
		for k := range want {
			want[k] = fmt.Sprintf("r%d-%d", i+1, k)
		}
		results[i].mu.Lock()
		if !reflect.DeepEqual(results[i].messages, want) {
			t.Errorf("repair %d got %v, want %v", i+1, results[i].messages, want)
		}
		results[i].mu.Unlock()
	}
}

// Review focus 2: RemoveRepairStatusHandler called from inside a handler and from another
// goroutine while passes run. No panic, no deadlock, and nothing is delivered after removal
// returns except tasks already queued.
func TestRemoveRepairStatusHandler_duringDispatch(t *testing.T) {
	const repairs = 20
	api := newRepairAPI(t)
	p := api.proxy()
	var delivered [repairs + 1]atomic.Int32
	for i := 1; i <= repairs; i++ {
		api.repairID(fmt.Sprintf("repair-%d", i))
		selfRemove := i%2 == 0
		n, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil,
			management.RepairStatusHandlerFunc(func(repairNo int, _ *management.ProgressEventType, _ string, proxy management.CassandraManagementProxy) {
				delivered[repairNo].Add(1)
				if selfRemove {
					proxy.RemoveRepairStatusHandler(repairNo)
				}
			}), nil, 1)
		if err != nil || n != i {
			t.Fatal(n, err)
		}
		api.job(fmt.Sprintf("repair-%d", i), statusJob(fmt.Sprintf("repair-%d", i), "START", "PROGRESS", "PROGRESS", "COMPLETE"))
	}
	p.mu.Lock()
	executors := make(map[int]*serialExecutor, repairs)
	for k, e := range p.repairStatusExecutors {
		executors[k] = e
	}
	p.mu.Unlock()

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 5 {
				p.notificationsTracker(ctx)
			}
		})
	}
	wg.Go(func() {
		for i := 1; i <= repairs; i += 2 {
			p.RemoveRepairStatusHandler(i)
		}
	})
	waitGroup(t, &wg)
	for i := 1; i <= repairs; i += 2 {
		p.RemoveRepairStatusHandler(i) // idempotent
	}
	for i := 2; i <= repairs; i += 2 {
		p.RemoveRepairStatusHandler(i) // in case its handler never ran
	}

	// Every executor was shut down: its goroutine exits once its queue is drained.
	for k, e := range executors {
		select {
		case <-e.done:
		case <-time.After(waitTimeout):
			t.Fatalf("executor of repair %d still running", k)
		}
	}
	if jobs, handlers, execs := trackedSizes(p); jobs+handlers+execs != 0 {
		t.Errorf("left %d %d %d", jobs, handlers, execs)
	}
	before := make([]int32, repairs+1)
	for i := range before {
		before[i] = delivered[i].Load()
	}
	calls := api.jobCallCount()
	p.notificationsTracker(ctx)
	if api.jobCallCount() != calls {
		t.Error("removed jobs were polled")
	}
	for i := range before {
		if delivered[i].Load() != before[i] {
			t.Errorf("repair %d got a notification after removal", i)
		}
	}
}

func waitGroup(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(waitTimeout):
		t.Fatal("deadlock: goroutines did not finish")
	}
}

// Review focus 3: a failing job status call, an empty body and an out-of-range job id each log
// and leave the other jobs' notifications delivered in the same pass; the failing job is retried
// on the next pass with its count unchanged.
func TestNotificationsTracker_passFailuresContained(t *testing.T) {
	logs := captureLogs(t)
	api := newRepairAPI(t)
	p := api.proxy()
	h := &recorder{}
	for i := 1; i <= 4; i++ {
		api.repairID(fmt.Sprintf("repair-%d", i))
		trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	}
	api.jobRaw("repair-1", response{status: http.StatusInternalServerError, contentType: "text/plain", body: []byte("doh!")})
	api.jobRaw("repair-2", response{status: http.StatusOK, contentType: "application/json"})
	api.job("repair-3", statusJob("repair-99999999999", "START"))
	api.job("repair-4", statusJob("repair-4", "START"))

	p.notificationsTracker(ctx)
	flush(t, p, 4)
	if calls := h.calls(); len(calls) != 1 || calls[0].repairNo != 4 {
		t.Fatalf("calls = %+v, want repair 4's START only", calls)
	}
	for _, id := range []string{"repair-1", "repair-2", "repair-3"} {
		if n := notificationCount(t, p, id); n != 0 {
			t.Errorf("%s count = %d, want 0", id, n)
		}
		if !strings.Contains(logs.String(), "key="+id) {
			t.Errorf("no failure logged for %s:\n%s", id, logs.String())
		}
	}
	logs.requireContains(t, "Failed to process jobTracker entry in notificationsTracker, will retry on next poll")

	api.job("repair-1", statusJob("repair-1", "START"))
	p.notificationsTracker(ctx)
	flush(t, p, 1)
	if n := notificationCount(t, p, "repair-1"); n != 1 {
		t.Errorf("repair-1 count after retry = %d, want 1", n)
	}
	if api.jobCallsFor("repair-1") != 2 {
		t.Errorf("repair-1 polled %d times, want 2", api.jobCallsFor("repair-1"))
	}
}

// Review focus 4: a panicking handler does not stop later notifications for that repair or others.
func TestNotificationsTracker_panickingHandler(t *testing.T) {
	captureLogs(t)
	api := newRepairAPI(t)
	p := api.proxy()
	var first atomic.Bool
	var panicky []string
	var mu sync.Mutex
	api.repairID("repair-1")
	trigger(t, p, core.RepairTypeSubrangeFull, management.RepairStatusHandlerFunc(
		func(_ int, progress *management.ProgressEventType, _ string, _ management.CassandraManagementProxy) {
			if first.CompareAndSwap(false, true) {
				panic("handler failure")
			}
			mu.Lock()
			panicky = append(panicky, progress.String())
			mu.Unlock()
		}), nil)
	other := &recorder{}
	api.repairID("repair-2")
	trigger(t, p, core.RepairTypeSubrangeFull, other, nil)
	api.job("repair-1", statusJob("repair-1", "START", "PROGRESS", "COMPLETE"))
	api.job("repair-2", statusJob("repair-2", "START", "COMPLETE"))

	p.notificationsTracker(ctx)
	flush(t, p, 1)
	flush(t, p, 2)

	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(panicky, []string{"PROGRESS", "COMPLETE"}) {
		t.Errorf("repair 1 after the panic got %v", panicky)
	}
	if n := len(other.calls()); n != 2 {
		t.Errorf("repair 2 got %d calls, want 2", n)
	}
}

// Review focus 5: the first pass happens no earlier than 2*interval, passes are spaced by a fixed
// delay after each one ends, cancelling ctx stops the poller, and a full semaphore delays a pass.
func TestStartJobPoller_timing(t *testing.T) {
	const interval = 40 * time.Millisecond
	const slow = 60 * time.Millisecond
	api := newRepairAPI(t)
	api.repairID("repair-1")
	p := api.proxy()
	trigger(t, p, core.RepairTypeSubrangeFull, &recorder{}, nil)
	api.job("repair-1", statusJob("repair-1"))
	api.setOnJob(func(string) { time.Sleep(slow) })

	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := time.Now()
	p.StartJobPoller(pollCtx, interval, nil)

	deadline := time.Now().Add(waitTimeout)
	for api.jobCallCount() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d passes", api.jobCallCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
	api.mu.Lock()
	times := append([]time.Time(nil), api.jobTimes...)
	api.mu.Unlock()
	if d := times[0].Sub(start); d < 2*interval {
		t.Errorf("first pass after %v, want >= %v", d, 2*interval)
	}
	for i := 1; i < len(times); i++ {
		if d := times[i].Sub(times[i-1]); d < slow+interval {
			t.Errorf("pass %d started %v after the previous one, want >= %v (fixed delay)", i, d, slow+interval)
		}
	}

	cancel()
	time.Sleep(slow + 2*interval) // let a pass in flight finish
	n := api.jobCallCount()
	time.Sleep(5 * interval)
	if api.jobCallCount() != n {
		t.Errorf("poller kept polling after cancel: %d -> %d", n, api.jobCallCount())
	}
}

func TestStartJobPoller_semaphore(t *testing.T) {
	const interval = 10 * time.Millisecond
	api := newRepairAPI(t)
	api.repairID("repair-1")
	p := api.proxy()
	trigger(t, p, core.RepairTypeSubrangeFull, &recorder{}, nil)
	api.job("repair-1", statusJob("repair-1"))

	sem := make(chan struct{}, 1)
	sem <- struct{}{} // another proxy's pass holds the only slot
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	p.StartJobPoller(pollCtx, interval, sem)

	time.Sleep(20 * interval)
	if n := api.jobCallCount(); n != 0 {
		t.Fatalf("polled %d times while the semaphore was full", n)
	}
	<-sem
	deadline := time.Now().Add(waitTimeout)
	for api.jobCallCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no pass after the semaphore was released")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// A poller cancelled while waiting for the semaphore never takes it afterwards.
	cancel()
	time.Sleep(5 * interval)
	sem2 := make(chan struct{}, 1)
	sem2 <- struct{}{}
	ctx2, cancel2 := context.WithCancel(ctx)
	p.StartJobPoller(ctx2, interval, sem2)
	time.Sleep(5 * interval)
	cancel2()
	time.Sleep(5 * interval)
	calls := api.jobCallCount()
	<-sem2
	time.Sleep(10 * interval)
	if len(sem2) != 0 {
		t.Error("cancelled poller took the semaphore")
	}
	if api.jobCallCount() != calls {
		t.Error("cancelled poller polled after the semaphore was released")
	}
}

func TestStartJobPoller_cancelBeforeFirstPass(t *testing.T) {
	api := newRepairAPI(t)
	api.repairID("repair-1")
	p := api.proxy()
	trigger(t, p, core.RepairTypeSubrangeFull, &recorder{}, nil)
	api.job("repair-1", statusJob("repair-1"))
	pollCtx, cancel := context.WithCancel(ctx)
	p.StartJobPoller(pollCtx, 20*time.Millisecond, nil)
	cancel()
	time.Sleep(100 * time.Millisecond)
	if n := api.jobCallCount(); n != 0 {
		t.Errorf("polled %d times after cancel", n)
	}
}

func TestDefaultPollInterval(t *testing.T) {
	if DefaultPollInterval != 5*time.Second {
		t.Errorf("DefaultPollInterval = %v", DefaultPollInterval)
	}
}

package cassandra

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// fakeStatement is a gocql.Statement with a CQL text, as *gocql.Query has.
type fakeStatement struct{ stmt string }

func (fakeStatement) Iter() *gocql.Iter                       { return nil }
func (fakeStatement) IterContext(context.Context) *gocql.Iter { return nil }
func (fakeStatement) Exec() error                             { return nil }
func (fakeStatement) ExecContext(context.Context) error       { return nil }
func (s fakeStatement) Statement() string                     { return s.stmt }

// fakeQuery is the gocql.RetryableQuery the driver hands the policy.
type fakeQuery struct {
	attempts int
	ctx      context.Context
	stmt     gocql.Statement
}

func (q *fakeQuery) Attempts() int                     { return q.attempts }
func (q *fakeQuery) SetConsistency(gocql.Consistency)  {}
func (q *fakeQuery) GetConsistency() gocql.Consistency { return gocql.LocalOne }
func (q *fakeQuery) Context() context.Context {
	if q.ctx == nil {
		return context.Background()
	}
	return q.ctx
}
func (q *fakeQuery) Statement() gocql.Statement { return q.stmt }

// lockedBuffer is a log that the driver's goroutines may write while a test reads it.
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

func (b *lockedBuffer) Len() int { return len(b.String()) }

func (b *lockedBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	var buf lockedBuffer
	loggingtest.Capture(t, slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return &buf
}

func TestRetryPolicy_backoff(t *testing.T) {
	for _, tc := range []struct {
		retries int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{6, 6400 * time.Millisecond},
		{7, 10 * time.Second},
		{9, 10 * time.Second},
	} {
		if got := backoff(tc.retries); got != tc.want {
			t.Errorf("backoff(%d) = %v, want %v", tc.retries, got, tc.want)
		}
	}
}

func TestRetryPolicy_maxRetries(t *testing.T) {
	buf := captureLog(t)
	p := NewRetryPolicy("main-x|default")
	var slept []time.Duration
	p.sleep = func(_ context.Context, d time.Duration) bool { slept = append(slept, d); return true }

	// Attempts 10 is Java's retry 9: the tenth retry is still made.
	q := &fakeQuery{attempts: 10, stmt: fakeStatement{"SELECT * FROM cluster WHERE name = ?"}}
	if !p.Attempt(q) {
		t.Fatal("Attempt(attempts 10) = false, want true")
	}
	if len(slept) != 1 || slept[0] != 10*time.Second {
		t.Errorf("slept %v, want [10s]", slept)
	}
	if buf.Len() != 0 {
		t.Errorf("logged before the limit: %s", buf)
	}

	q.attempts = 11
	if p.Attempt(q) {
		t.Fatal("Attempt(attempts 11) = true, want false")
	}
	if len(slept) != 1 {
		t.Errorf("slept again after the limit: %v", slept)
	}
	out := buf.String()
	want := "main-x|default Max retries (10) exceeded in onErrorResponse for request SELECT * FROM cluster WHERE name = ?"
	if !strings.Contains(out, want) || !strings.Contains(out, "level=WARN") ||
		!strings.Contains(out, "logger="+retryPolicyImplLogger) {
		t.Errorf("log = %q, want a WARN %q from %s", out, want, retryPolicyImplLogger)
	}
	if n := strings.Count(out, "\n"); n != 1 {
		t.Errorf("%d log lines, want 1: %s", n, out)
	}
}

func TestRetryPolicy_nullRequest(t *testing.T) {
	buf := captureLog(t)
	p := NewRetryPolicy("p")
	if p.Attempt(nil) {
		t.Error("Attempt(nil) = true, want false")
	}
	if !strings.Contains(buf.String(), "p Received null request in onErrorResponse, rethrowing") {
		t.Errorf("log = %q", buf)
	}
}

func TestRetryPolicy_cancelledContextStops(t *testing.T) {
	p := NewRetryPolicy("p") // the real sleep
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if p.Attempt(&fakeQuery{attempts: 8, ctx: ctx}) { // a 10 s backoff
		t.Error("Attempt with a cancelled context = true, want false")
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Attempt took %v with a cancelled context", took)
	}
}

func TestRetryPolicy_sleepHonoursContext(t *testing.T) {
	if !sleepContext(context.Background(), time.Millisecond) {
		t.Error("sleepContext(background) = false")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()
	if sleepContext(ctx, time.Minute) {
		t.Error("sleepContext past the deadline = true")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("sleepContext took %v", took)
	}
}

// requestErr is a server error frame of a given code, as gocql decodes those without own type.
type requestErr struct{ code int }

func (e requestErr) Code() int       { return e.code }
func (e requestErr) Message() string { return "m" }
func (e requestErr) Error() string   { return fmt.Sprintf("code %#x", e.code) }

func TestRetryPolicy_retryType(t *testing.T) {
	p := NewRetryPolicy("p")
	for _, tc := range []struct {
		name string
		err  error
		want gocql.RetryType
	}{
		{"read timeout", &gocql.RequestErrReadTimeout{}, gocql.RetryNextHost},
		{"write timeout", &gocql.RequestErrWriteTimeout{}, gocql.RetryNextHost},
		{"unavailable", &gocql.RequestErrUnavailable{}, gocql.RetryNextHost},
		{"overloaded", requestErr{gocql.ErrCodeOverloaded}, gocql.RetryNextHost},
		{"server error", requestErr{gocql.ErrCodeServer}, gocql.RetryNextHost},
		{"truncate", requestErr{gocql.ErrCodeTruncate}, gocql.RetryNextHost},
		{"read failure", &gocql.RequestErrReadFailure{}, gocql.RetryNextHost},
		{"write failure", &gocql.RequestErrWriteFailure{}, gocql.RetryNextHost},
		{"cdc write failure", requestErr{gocql.ErrCodeCDCWriteFailure}, gocql.RetryNextHost},
		{"cas write unknown", requestErr{gocql.ErrCodeCASWriteUnknown}, gocql.RetryNextHost},
		{"bootstrapping", requestErr{gocql.ErrCodeBootstrapping}, gocql.RetryNextHost},
		{"connection closed", gocql.ErrConnectionClosed, gocql.RetryNextHost},
		{"no streams", gocql.ErrNoStreams, gocql.RetryNextHost},
		{"socket error", &net.OpError{Op: "read", Err: errors.New("reset")}, gocql.RetryNextHost},
		{"eof", io.EOF, gocql.RetryNextHost},
		{"wrapped connection closed", fmt.Errorf("x: %w", gocql.ErrConnectionClosed), gocql.RetryNextHost},
		{"no response in time", gocql.ErrTimeoutNoResponse, gocql.Rethrow},
		{"syntax", requestErr{gocql.ErrCodeSyntax}, gocql.Rethrow},
		{"invalid", requestErr{gocql.ErrCodeInvalid}, gocql.Rethrow},
		{"unauthorized", requestErr{gocql.ErrCodeUnauthorized}, gocql.Rethrow},
		{"config", requestErr{gocql.ErrCodeConfig}, gocql.Rethrow},
		{"already exists", &gocql.RequestErrAlreadyExists{}, gocql.Rethrow},
		{"function failure", &gocql.RequestErrFunctionFailure{}, gocql.Rethrow},
		{"protocol", requestErr{gocql.ErrCodeProtocol}, gocql.Rethrow},
		{"credentials", requestErr{gocql.ErrCodeCredentials}, gocql.Rethrow},
		{"unprepared", &gocql.RequestErrUnprepared{}, gocql.Rethrow},
		{"not found", gocql.ErrNotFound, gocql.Rethrow},
		{"cancelled", context.Canceled, gocql.Rethrow},
		{"deadline", context.DeadlineExceeded, gocql.Rethrow},
		{"plain", errors.New("boom"), gocql.Rethrow},
		{"nil", nil, gocql.Rethrow},
	} {
		if got := p.GetRetryType(tc.err); got != tc.want {
			t.Errorf("%s: GetRetryType = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRetryPolicy_javaMethod(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&gocql.RequestErrReadTimeout{}, "onReadTimeout"},
		{&gocql.RequestErrWriteTimeout{}, "onWriteTimeout"},
		{&gocql.RequestErrUnavailable{}, "onUnavailable"},
		{requestErr{gocql.ErrCodeOverloaded}, "onErrorResponse"},
		{gocql.ErrConnectionClosed, "onRequestAborted"},
		{errors.New("boom"), ""},
	} {
		if got := javaMethod(tc.err); got != tc.want {
			t.Errorf("javaMethod(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestRetryPolicy_statementText(t *testing.T) {
	if got := statementText(&fakeQuery{stmt: fakeStatement{"SELECT 1"}}); got != "SELECT 1" {
		t.Errorf("statementText = %q", got)
	}
	if got := statementText(&fakeQuery{}); got != "<unknown statement>" {
		t.Errorf("statementText(no statement) = %q", got)
	}
}

var _ gocql.RetryPolicy = (*ReaperRetryPolicy)(nil)

package cassandra

// Java member                                  | Go member                         | Notes
// ReaperRetryPolicyFactory                     | NewRetryPolicy                    | NewSession always sets it, as CassandraStorageFacade.overrideRetryPolicy does.
// RetryPolicyImpl                              | ReaperRetryPolicy                 | gocql.RetryPolicy. gocql consults it only for idempotent queries: Java's retryIfIdempotent rethrows the others too.
// RetryPolicyImpl(DriverContext, profileName)  | NewRetryPolicy(logPrefix)         | The caller passes SessionName + "|default" (Java's context.getSessionName() + "|" + profileName).
// RetryPolicyImpl.MAX_READ_RETRIES / MAX_WRITE_RETRIES | maxRetries                | Both 10.
// RetryPolicyImpl.BASE_DELAY_MS / MAX_DELAY_MS | baseDelay / maxDelay              |
// RetryPolicyImpl.calculateBackoffDelay        | backoff                           |
// RetryPolicyImpl.isIdempotent                 | dropped: gocql checks idempotence before asking the policy (query_executor.go, do) |
// RetryPolicyImpl.retryIfIdempotent            | ReaperRetryPolicy.Attempt         | retry = q.Attempts() - 1 (gocql counts the failed attempt). Thread.sleep → sleep honouring q.Context(); a cancelled context is Java's interrupt: RETHROW (false).
// RetryPolicyImpl.onReadTimeout                | GetRetryType: *RequestErrReadTimeout → RetryNextHost |
// RetryPolicyImpl.onWriteTimeout               | GetRetryType: *RequestErrWriteTimeout → RetryNextHost |
// RetryPolicyImpl.onUnavailable                | GetRetryType: *RequestErrUnavailable → RetryNextHost |
// RetryPolicyImpl.onErrorResponse              | GetRetryType: overloaded, server error, truncate, read/write/CDC failure, CAS write unknown → RetryNextHost | The errors driver 4.17's CqlRequestHandler.processErrorResponse hands to onErrorResponse; bootstrapping, which Java sends to the next node without the policy, too. Query validation, function failure and protocol errors are rethrown, as in Java.
// RetryPolicyImpl.onRequestAborted             | GetRetryType: connection errors → RetryNextHost | ErrConnectionClosed, ErrNoStreams, ErrTooManyTimeouts, net and I/O errors. gocql's ErrTimeoutNoResponse is rethrown: Java's request timeout ends the request (DriverTimeoutException) and is never retried.
// RetryPolicyImpl.close                        | dropped: nothing to close         |
//
// The {method} of Java's "Max retries" warning: gocql calls Attempt before GetRetryType and hands
// Attempt only the query, whose last error it does not expose (query_executor.go, do). Attempt
// cannot tell which Java method the error maps to, so it names Java's catch-all,
// onErrorResponse. For the same reason it backs off before an error that GetRetryType then
// rethrows (Java never sleeps there): one backoff, only for idempotent queries.
// The {statement} is the CQL text of the query (Java prints the request object), never its values.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// retryPolicyImplLogger is the Java logger name of RetryPolicyImpl.
const retryPolicyImplLogger = "io.cassandrareaper.storage.cassandra.RetryPolicyImpl"

const (
	maxRetries = 10
	baseDelay  = 100 * time.Millisecond
	maxDelay   = 10 * time.Second
)

// ReaperRetryPolicy retries a failed idempotent query on the next host, up to 10 times, sleeping
// 100 ms doubled per retry, at most 10 s, in between.
type ReaperRetryPolicy struct {
	logPrefix string
	// sleep waits d unless ctx ends first; it reports whether it waited the whole of d.
	sleep func(ctx context.Context, d time.Duration) bool
}

// NewRetryPolicy returns the policy, logging with logPrefix (the session name and "|default").
//
// Java: ReaperRetryPolicyFactory.accept, RetryPolicyImpl(String)
func NewRetryPolicy(logPrefix string) *ReaperRetryPolicy {
	return &ReaperRetryPolicy{logPrefix: logPrefix, sleep: sleepContext}
}

// Java: RetryPolicyImpl.calculateBackoffDelay
func backoff(retries int) time.Duration {
	if retries >= 7 { // 100 ms << 7 is past the cap; also keeps the shift from overflowing
		return maxDelay
	}
	return min(baseDelay<<retries, maxDelay)
}

// Attempt reports whether q is retried, after the backoff.
//
// Java: RetryPolicyImpl.retryIfIdempotent
func (p *ReaperRetryPolicy) Attempt(q gocql.RetryableQuery) bool {
	const method = "onErrorResponse" // see the table
	log := logging.For(retryPolicyImplLogger)
	if q == nil {
		log.Warn(fmt.Sprintf("%s Received null request in %s, rethrowing", p.logPrefix, method))
		return false
	}
	retry := q.Attempts() - 1
	if retry >= maxRetries {
		log.Warn(fmt.Sprintf("%s Max retries (%d) exceeded in %s for request %s",
			p.logPrefix, maxRetries, method, statementText(q)))
		return false
	}
	return p.sleep(q.Context(), backoff(retry))
}

// GetRetryType is RetryNextHost for the errors Java's policy retries, else Rethrow.
//
// Java: RetryPolicyImpl.onReadTimeout, onWriteTimeout, onUnavailable, onErrorResponse, onRequestAborted
func (p *ReaperRetryPolicy) GetRetryType(err error) gocql.RetryType {
	if javaMethod(err) == "" {
		return gocql.Rethrow
	}
	return gocql.RetryNextHost
}

// javaMethod is the RetryPolicyImpl method driver 4.17 calls for err, or "" when the driver
// rethrows err without asking the policy.
func javaMethod(err error) string {
	if err == nil {
		return ""
	}
	// The typed errors first: gocql decodes each code it knows into its own type.
	var (
		readTimeout   *gocql.RequestErrReadTimeout
		writeTimeout  *gocql.RequestErrWriteTimeout
		unavailable   *gocql.RequestErrUnavailable
		readFailure   *gocql.RequestErrReadFailure
		writeFailure  *gocql.RequestErrWriteFailure
		cdcFailure    *gocql.RequestErrCDCWriteFailure
		casUnknown    *gocql.RequestErrCASWriteUnknown
		alreadyExists *gocql.RequestErrAlreadyExists
		funcFailure   *gocql.RequestErrFunctionFailure
		unprepared    *gocql.RequestErrUnprepared
	)
	switch {
	case errors.As(err, &readTimeout):
		return "onReadTimeout"
	case errors.As(err, &writeTimeout):
		return "onWriteTimeout"
	case errors.As(err, &unavailable):
		return "onUnavailable"
	case errors.As(err, &readFailure), errors.As(err, &writeFailure),
		errors.As(err, &cdcFailure), errors.As(err, &casUnknown):
		return "onErrorResponse"
	case errors.As(err, &alreadyExists), errors.As(err, &funcFailure), errors.As(err, &unprepared):
		return ""
	}
	var reqErr gocql.RequestError
	if errors.As(err, &reqErr) {
		switch reqErr.Code() {
		case gocql.ErrCodeReadTimeout:
			return "onReadTimeout"
		case gocql.ErrCodeWriteTimeout:
			return "onWriteTimeout"
		case gocql.ErrCodeUnavailable:
			return "onUnavailable"
		case gocql.ErrCodeOverloaded, gocql.ErrCodeServer, gocql.ErrCodeTruncate,
			gocql.ErrCodeReadFailure, gocql.ErrCodeWriteFailure, gocql.ErrCodeCDCWriteFailure,
			gocql.ErrCodeCASWriteUnknown, gocql.ErrCodeBootstrapping:
			return "onErrorResponse"
		}
		return ""
	}
	switch {
	case errors.Is(err, gocql.ErrTimeoutNoResponse),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return ""
	case errors.Is(err, gocql.ErrConnectionClosed), errors.Is(err, gocql.ErrNoStreams),
		errors.Is(err, gocql.ErrTooManyTimeouts), errors.Is(err, io.EOF),
		errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.EPIPE):
		return "onRequestAborted"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "onRequestAborted"
	}
	return ""
}

// statementText is the CQL of q's statement, never its values.
func statementText(q gocql.RetryableQuery) string {
	sq, ok := q.(interface{ Statement() gocql.Statement })
	if ok {
		switch s := sq.Statement().(type) {
		case interface{ Statement() string }:
			return s.Statement()
		case *gocql.Batch:
			stmts := make([]string, len(s.Entries))
			for i, e := range s.Entries {
				stmts[i] = e.Stmt
			}
			return "BATCH [" + strings.Join(stmts, "; ") + "]"
		}
	}
	return "<unknown statement>"
}

// sleepContext waits d, or less if ctx ends first; it reports whether it waited the whole of d.
func sleepContext(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

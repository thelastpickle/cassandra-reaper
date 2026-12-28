// Package loggingtest checks, in tests, that every log record carries a logger name.
package loggingtest

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Checker is a slog.Handler that notes the message of every record without a top-level
// logging.LoggerAttr, then passes the record to the next handler if that handler is enabled for
// its level. It is enabled for every level, so records the next handler drops are checked too.
// An attribute added after WithGroup is inside the group and does not count.
type Checker struct {
	next      slog.Handler
	state     *checkState
	hasLogger bool
	grouped   bool
}

type checkState struct {
	mu      sync.Mutex
	missing []string
}

// NewChecker returns a Checker passing records on to next.
func NewChecker(next slog.Handler) *Checker {
	return &Checker{next: next, state: &checkState{}}
}

// Missing returns the messages of the records seen without a logger name, in order.
func (c *Checker) Missing() []string {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return slices.Clone(c.state.missing)
}

// Enabled reports true: every record is checked.
func (c *Checker) Enabled(context.Context, slog.Level) bool { return true }

// Handle checks r, then passes it to the next handler if it takes r's level.
func (c *Checker) Handle(ctx context.Context, r slog.Record) error {
	found := c.hasLogger
	if !found && !c.grouped {
		r.Attrs(func(a slog.Attr) bool {
			found = a.Key == logging.LoggerAttr
			return !found
		})
	}
	if !found {
		c.state.mu.Lock()
		c.state.missing = append(c.state.missing, r.Message)
		c.state.mu.Unlock()
	}
	if !c.next.Enabled(ctx, r.Level) {
		return nil
	}
	return c.next.Handle(ctx, r)
}

// WithAttrs returns a Checker for the logger with attrs added.
func (c *Checker) WithAttrs(attrs []slog.Attr) slog.Handler {
	d := *c
	d.next = c.next.WithAttrs(attrs)
	if !c.grouped && slices.ContainsFunc(attrs, func(a slog.Attr) bool { return a.Key == logging.LoggerAttr }) {
		d.hasLogger = true
	}
	return &d
}

// WithGroup returns a Checker for the logger with the group opened.
func (c *Checker) WithGroup(name string) slog.Handler {
	if name == "" {
		return c
	}
	d := *c
	d.next = c.next.WithGroup(name)
	d.grouped = true
	return &d
}

// discard drops every record, at every level.
type discard struct{}

func (discard) Enabled(context.Context, slog.Level) bool  { return true }
func (discard) Handle(context.Context, slog.Record) error { return nil }
func (d discard) WithAttrs([]slog.Attr) slog.Handler      { return d }
func (d discard) WithGroup(string) slog.Handler           { return d }

// Install is for TestMain: os.Exit(loggingtest.Install(m)). It makes a Checker that discards
// records the default logger, runs the tests, restores the previous default and returns m.Run's
// code, or 1 if the tests passed but a record had no logger name (the messages go to stderr).
func Install(m interface{ Run() int }) int {
	prev := slog.Default()
	c := NewChecker(discard{})
	slog.SetDefault(slog.New(c))
	code := m.Run()
	slog.SetDefault(prev)
	if missing := c.Missing(); len(missing) > 0 {
		fmt.Fprintf(os.Stderr, "loggingtest: %d log records without a %q attribute:\n", len(missing), logging.LoggerAttr)
		for _, msg := range missing {
			fmt.Fprintf(os.Stderr, "  %q\n", msg)
		}
		if code == 0 {
			code = 1
		}
	}
	return code
}

// Capture makes a Checker passing records to next the default logger for the rest of the test,
// and returns it. When the test ends it restores the previous default and fails the test if a
// record had no logger name. Tests that capture log output use it instead of slog.SetDefault,
// which would replace the checker Install set.
func Capture(t testing.TB, next slog.Handler) *Checker {
	t.Helper()
	prev := slog.Default()
	c := NewChecker(next)
	slog.SetDefault(slog.New(c))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		if missing := c.Missing(); len(missing) > 0 {
			t.Errorf("log records without a %q attribute: %q", logging.LoggerAttr, missing)
		}
	})
	return c
}

// ServerLogger is the logger name of test servers' error logs. It is no Java class: the servers
// stand in for Cassandra's Management API.
const ServerLogger = "loggingtest.Server"

// ServerErrorLog returns an ErrorLog for test HTTP servers (httptest.Server.Config.ErrorLog).
// net/http logs through the log package, which a non-default slog default logger receives at
// INFO without a logger name; this one logs at INFO through logging.For(ServerLogger), resolved
// when it is called.
func ServerErrorLog() *log.Logger {
	return slog.NewLogLogger(logging.For(ServerLogger).Handler(), slog.LevelInfo)
}

// Record is what a Recorder keeps of a log record: its level, message and the values of its
// top-level logger attributes, in order (none, one, or more for a logger named twice).
type Record struct {
	Level   slog.Level
	Message string
	Loggers []string
}

// Logger is the record's logger name, or "" unless it has exactly one.
func (r Record) Logger() string {
	if len(r.Loggers) != 1 {
		return ""
	}
	return r.Loggers[0]
}

// Recorder is a slog.Handler keeping every record, at every level, for tests that assert on
// logger names.
type Recorder struct {
	loggers []string // top-level logger attributes added by WithAttrs
	grouped bool
	state   *recorderState
}

type recorderState struct {
	mu      sync.Mutex
	records []Record
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder { return &Recorder{state: &recorderState{}} }

// Records returns the records handled so far, in order.
func (r *Recorder) Records() []Record {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return slices.Clone(r.state.records)
}

// Enabled reports true: every record is kept.
func (r *Recorder) Enabled(context.Context, slog.Level) bool { return true }

// Handle keeps rec.
func (r *Recorder) Handle(_ context.Context, rec slog.Record) error {
	loggers := slices.Clone(r.loggers)
	if !r.grouped {
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == logging.LoggerAttr {
				loggers = append(loggers, a.Value.String())
			}
			return true
		})
	}
	r.state.mu.Lock()
	r.state.records = append(r.state.records, Record{Level: rec.Level, Message: rec.Message, Loggers: loggers})
	r.state.mu.Unlock()
	return nil
}

// WithAttrs returns a Recorder for the logger with attrs added.
func (r *Recorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	d := *r
	if !r.grouped {
		d.loggers = slices.Clone(r.loggers)
		for _, a := range attrs {
			if a.Key == logging.LoggerAttr {
				d.loggers = append(d.loggers, a.Value.String())
			}
		}
	}
	return &d
}

// WithGroup returns a Recorder for the logger with the group opened.
func (r *Recorder) WithGroup(name string) slog.Handler {
	if name == "" {
		return r
	}
	d := *r
	d.grouped = true
	return &d
}

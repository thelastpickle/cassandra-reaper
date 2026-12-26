package loggingtest

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

func TestChecker(t *testing.T) {
	var buf bytes.Buffer
	c := NewChecker(slog.NewTextHandler(&buf, nil))
	slog.New(c).Info("a")
	slog.New(c).With(logging.LoggerAttr, "x").Info("b")
	slog.New(c).Info("c", logging.LoggerAttr, "x")
	slog.New(c).WithGroup("g").With(logging.LoggerAttr, "x").Info("d")
	slog.New(c).WithGroup("g").Info("e", logging.LoggerAttr, "x")
	slog.New(c).With(logging.LoggerAttr, "x").WithGroup("g").Info("f")
	if got, want := c.Missing(), []string{"a", "d", "e"}; !slices.Equal(got, want) {
		t.Errorf("Missing() = %q, want %q", got, want)
	}
	for _, msg := range []string{"msg=a", "msg=b", "msg=c", "msg=d", "msg=e", "msg=f", "g.logger=x"} {
		if !strings.Contains(buf.String(), msg) {
			t.Errorf("next handler output lacks %q:\n%s", msg, buf.String())
		}
	}
}

// A level the next handler drops is still checked, and not passed on: the checker reports what
// the code logs, not what a test chose to keep.
func TestChecker_checksDisabledLevels(t *testing.T) {
	var buf bytes.Buffer
	c := NewChecker(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError}))
	if !c.Enabled(context.Background(), slog.LevelDebug) {
		t.Error("Enabled(DEBUG) = false")
	}
	slog.New(c).Debug("quiet")
	slog.New(c).WithGroup("").Error("loud")
	if got := c.Missing(); !slices.Equal(got, []string{"quiet", "loud"}) {
		t.Errorf("Missing() = %q, want [quiet loud]", got)
	}
	if strings.Contains(buf.String(), "quiet") || !strings.Contains(buf.String(), "loud") {
		t.Errorf("next handler output = %q, want only the ERROR record", buf.String())
	}
}

func TestChecker_concurrent(t *testing.T) {
	c := NewChecker(discard{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slog.New(c).Info("x")
		}()
	}
	wg.Wait()
	if n := len(c.Missing()); n != 8 {
		t.Errorf("len(Missing()) = %d, want 8", n)
	}
}

type fakeRun struct {
	code int
	log  func()
}

func (f fakeRun) Run() int {
	f.log()
	return f.code
}

func TestInstall(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	cases := []struct {
		name string
		run  fakeRun
		want int
	}{
		{"named", fakeRun{0, func() { logging.For("a.B").Debug("ok") }}, 0},
		{"unnamed", fakeRun{0, func() { slog.Default().Debug("bare") }}, 1},
		{"failing tests keep their code", fakeRun{3, func() {}}, 3},
		{"failing tests and unnamed", fakeRun{2, func() { slog.Default().Info("bare") }}, 2},
	}
	for _, tc := range cases {
		if got := Install(tc.run); got != tc.want {
			t.Errorf("%s: Install = %d, want %d", tc.name, got, tc.want)
		}
	}
	if slog.Default() != prev {
		t.Error("Install did not restore the previous default logger")
	}
}

// recordingTB records Errorf calls and runs Cleanup functions on demand.
type recordingTB struct {
	testing.TB
	errors   []string
	cleanups []func()
}

func (r *recordingTB) Helper()          {}
func (r *recordingTB) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }
func (r *recordingTB) Errorf(f string, args ...any) {
	r.errors = append(r.errors, f)
}

func (r *recordingTB) finish() {
	for i := len(r.cleanups) - 1; i >= 0; i-- {
		r.cleanups[i]()
	}
}

func TestCapture(t *testing.T) {
	prev := slog.Default()
	var buf bytes.Buffer
	tb := &recordingTB{TB: t}
	c := Capture(tb, slog.NewTextHandler(&buf, nil))
	logging.For("a.B").Info("named")
	if slog.Default() == prev {
		t.Fatal("Capture did not install a default logger")
	}
	tb.finish()
	if slog.Default() != prev {
		t.Error("Capture did not restore the previous default logger")
	}
	if len(tb.errors) != 0 || len(c.Missing()) != 0 {
		t.Errorf("named record reported: errors %q, missing %q", tb.errors, c.Missing())
	}
	if !strings.Contains(buf.String(), "logger=a.B") {
		t.Errorf("next handler output = %q", buf.String())
	}

	tb = &recordingTB{TB: t}
	Capture(tb, slog.NewTextHandler(&buf, nil))
	slog.Default().Info("bare")
	tb.finish()
	if len(tb.errors) != 1 {
		t.Errorf("unnamed record: %d errors, want 1", len(tb.errors))
	}
}

func TestServerErrorLog(t *testing.T) {
	var buf bytes.Buffer
	tb := &recordingTB{TB: t}
	Capture(tb, slog.NewTextHandler(&buf, nil))
	ServerErrorLog().Printf("http: TLS handshake error from %s", "127.0.0.1:1")
	tb.finish()
	if len(tb.errors) != 0 {
		t.Errorf("record without a logger name: %q", tb.errors)
	}
	want := `level=INFO msg="http: TLS handshake error from 127.0.0.1:1" logger=` + ServerLogger
	if !strings.Contains(buf.String(), want) {
		t.Errorf("output = %q, want it to contain %q", buf.String(), want)
	}
}

func TestRecorder(t *testing.T) {
	r := NewRecorder()
	l := slog.New(r)
	l.Debug("a")
	l.With(logging.LoggerAttr, "x").Info("b", "k", 1)
	l.With(logging.LoggerAttr, "x").Warn("c", logging.LoggerAttr, "y")
	l.WithGroup("g").With(logging.LoggerAttr, "x").Error("d")
	l.With(logging.LoggerAttr, "x").WithGroup("g").Info("e", logging.LoggerAttr, "z")
	got := r.Records()
	want := []Record{
		{Level: slog.LevelDebug, Message: "a"},
		{Level: slog.LevelInfo, Message: "b", Loggers: []string{"x"}},
		{Level: slog.LevelWarn, Message: "c", Loggers: []string{"x", "y"}},
		{Level: slog.LevelError, Message: "d"},
		{Level: slog.LevelInfo, Message: "e", Loggers: []string{"x"}},
	}
	if !slices.EqualFunc(got, want, func(a, b Record) bool {
		return a.Level == b.Level && a.Message == b.Message && slices.Equal(a.Loggers, b.Loggers)
	}) {
		t.Errorf("Records() = %+v, want %+v", got, want)
	}
}

func TestRecord_Logger(t *testing.T) {
	if got := (Record{Loggers: []string{"x"}}).Logger(); got != "x" {
		t.Errorf("one name: %q", got)
	}
	for _, r := range []Record{{}, {Loggers: []string{"x", "y"}}} {
		if got := r.Logger(); got != "" {
			t.Errorf("Logger() of %v = %q, want \"\"", r.Loggers, got)
		}
	}
}

package logging

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// tagFormatter prints "<LogFormat> <level> <logger> <msg>", so a test sees which appender wrote
// each line (the tests give each appender its own LogFormat as a tag).
type tagFormatter struct{ tag string }

func (f *tagFormatter) Format(r slog.Record, logger string) []byte {
	return []byte(f.tag + " " + r.Level.String() + " " + logger + " " + r.Message + "\n")
}

func tagFormatters(a Appender) (Formatter, error) { return &tagFormatter{tag: a.LogFormat}, nil }

// console is a console appender to stdout at threshold ALL, tagged.
func console(tag string) Appender {
	return Appender{Type: "console", Threshold: LevelAll, LogFormat: tag, TimeZone: time.UTC, Target: "stdout"}
}

// testHandler builds a handler over cfg with tag formatters, both targets writing to out.
func testHandler(t *testing.T, cfg Config) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var out bytes.Buffer
	h, _, err := newHandler(cfg, &out, &out, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	return slog.New(h), &out
}

func lines(b *bytes.Buffer) []string {
	s := strings.TrimSuffix(b.String(), "\n")
	b.Reset()
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// logback's hierarchy is by dotted (or $) segment: a.b covers a.b.c, not a.bc; the nearest
// configured ancestor gives the level, else root. ROOT in any case is the root logger, a
// trailing-dot name covers only itself, and "" (no logger attribute) is root
// (logging-loggers-hierarchy, -trailing-dot, -root, -root-lower captures).
func TestResolve_hierarchy(t *testing.T) {
	cfg := Config{Level: slog.LevelWarn, Appenders: []Appender{console("R")}, Loggers: []LoggerConfig{
		{Name: "a", Level: slog.LevelDebug, Additive: true},
		{Name: "a.b", Level: slog.LevelError, Additive: true},
		{Name: "t.", Level: slog.LevelDebug, Additive: true},
	}}
	h, _, err := newHandler(cfg, os.Stdout, os.Stdout, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	r := h.(*handler).core
	for name, want := range map[string]slog.Level{
		"a": slog.LevelDebug, "a.b": slog.LevelError, "a.b.c": slog.LevelError, "a.bc": slog.LevelDebug,
		"a$b": slog.LevelDebug, "a.b$c": slog.LevelError, "b": slog.LevelWarn, "": slog.LevelWarn,
		"ab": slog.LevelWarn, "ROOT": slog.LevelWarn, "root": slog.LevelWarn,
		"t.": slog.LevelDebug, "t": slog.LevelWarn, "t.x": slog.LevelWarn, "t..x": slog.LevelDebug,
	} {
		if got := r.resolve(name).level; got != want {
			t.Errorf("resolve(%q).level = %v, want %v", name, got, want)
		}
	}
	// A ROOT entry is the root logger: its level wins over level, its appenders come first.
	cfg.Loggers = append(cfg.Loggers, LoggerConfig{Name: "Root", Level: slog.LevelDebug, Additive: false, Appenders: []Appender{console("X")}})
	log, out := testHandler(t, cfg)
	log.Debug("m")
	log.With(LoggerAttr, "z").Debug("n")
	want := []string{"X DEBUG  m", "R DEBUG  m", "X DEBUG z n", "R DEBUG z n"}
	if got := lines(out); !slices.Equal(got, want) {
		t.Errorf("ROOT entry: %q, want %q", got, want)
	}
}

// A record goes to its logger's appenders and its ancestors', stopping after the first with
// additive: false, otherwise ending with root's.
func TestRoute_additivity(t *testing.T) {
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{console("R")}, Loggers: []LoggerConfig{
		{Name: "a", Level: slog.LevelInfo, Additive: true, Appenders: []Appender{console("A")}},
		{Name: "a.b", Level: slog.LevelInfo, Additive: false, Appenders: []Appender{console("B")}},
		{Name: "a.b.c.d", Level: slog.LevelInfo, Additive: true},
	}}
	log, out := testHandler(t, cfg)
	for name, want := range map[string][]string{
		"a.b.c":   {"B INFO a.b.c m"},
		"a.b.c.d": {"B INFO a.b.c.d m"},
		"a.x":     {"A INFO a.x m", "R INFO a.x m"},
		"a":       {"A INFO a m", "R INFO a m"},
		"z":       {"R INFO z m"},
	} {
		log.With(LoggerAttr, name).Info("m")
		if got := lines(out); !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}

// Review Focus 5, as logging-routing.log shows: org.eclipse.jetty.server has its own console
// appender and is additive, so each of its lines is written twice (ADD, then ROOT); one line per
// appender on the route, however often the route is resolved.
func TestRoute_sameConsoleTwice(t *testing.T) {
	cfg := Config{Level: slog.LevelWarn, Appenders: []Appender{console("ROOT")}, Loggers: []LoggerConfig{
		{Name: "org.eclipse.jetty.server", Level: slog.LevelInfo, Additive: true, Appenders: []Appender{console("ROOT")}},
		{Name: "io.cassandrareaper.ReaperApplication", Level: slog.LevelInfo, Additive: false, Appenders: []Appender{console("NONADD")}},
	}}
	log, out := testHandler(t, cfg)
	jetty := log.With(LoggerAttr, "org.eclipse.jetty.server.Server")
	for range 3 {
		jetty.Info("Started")
	}
	log.With(LoggerAttr, "io.cassandrareaper.ReaperApplication").Info("init")
	want := slices.Repeat([]string{"ROOT INFO org.eclipse.jetty.server.Server Started"}, 6)
	want = append(want, "NONADD INFO io.cassandrareaper.ReaperApplication init")
	if got := lines(out); !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppender_threshold(t *testing.T) {
	warn := console("W")
	warn.Threshold = slog.LevelWarn
	log, out := testHandler(t, Config{Level: slog.LevelDebug, Appenders: []Appender{warn, console("A")}})
	log.Info("i")
	log.Warn("w")
	want := []string{"A INFO  i", "W WARN  w", "A WARN  w"}
	if got := lines(out); !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	off := console("O")
	off.Threshold = LevelOff
	log, out = testHandler(t, Config{Level: LevelAll, Appenders: []Appender{off}})
	log.Error("e")
	if got := lines(out); got != nil {
		t.Errorf("threshold OFF wrote %q", got)
	}
}

func TestLevels_offAndAll(t *testing.T) {
	cfg := Config{Level: LevelOff, Appenders: []Appender{console("R")}, Loggers: []LoggerConfig{
		{Name: "a", Level: LevelAll, Additive: true},
	}}
	log, out := testHandler(t, cfg)
	log.Error("e")
	log.With(LoggerAttr, "b").Error("e")
	if got := lines(out); got != nil {
		t.Errorf("root OFF wrote %q", got)
	}
	log.With(LoggerAttr, "a.x").Log(context.Background(), LevelTrace, "t")
	if got := lines(out); !slices.Equal(got, []string{"R DEBUG-4 a.x t"}) {
		t.Errorf("logger ALL under root OFF: %q", got)
	}
}

// Review Focus 2: before the name is known, Enabled answers for the lowest level any route
// takes, so a DEBUG record naming a DEBUG logger in its own attributes is not dropped.
func TestEnabled_nameFromRecord(t *testing.T) {
	quiet := console("Q")
	quiet.Threshold = slog.LevelError
	cfg := Config{Level: slog.LevelWarn, Appenders: []Appender{console("R")}, Loggers: []LoggerConfig{
		{Name: "dbg", Level: slog.LevelDebug, Additive: true},
		{Name: "off", Level: LevelAll, Additive: false, Appenders: []Appender{quiet}},
	}}
	log, out := testHandler(t, cfg)
	ctx := context.Background()
	if !log.Enabled(ctx, slog.LevelDebug) || log.Enabled(ctx, LevelTrace) {
		t.Error("unnamed: Enabled must hold from DEBUG (the dbg route), not below")
	}
	log.Debug("m", LoggerAttr, "dbg.x")
	log.Debug("dropped")
	log.WithGroup("g").Debug("grouped", LoggerAttr, "dbg") // inside a group: not the name
	if got := lines(out); !slices.Equal(got, []string{"R DEBUG dbg.x m"}) {
		t.Errorf("got %q", got)
	}
	named := log.With(LoggerAttr, "dbg")
	if !named.Enabled(ctx, slog.LevelDebug) || named.Enabled(ctx, LevelTrace) {
		t.Error("dbg: Enabled must hold from DEBUG")
	}
	if l := log.With(LoggerAttr, "off"); l.Enabled(ctx, slog.LevelWarn) || !l.Enabled(ctx, slog.LevelError) {
		t.Error("off: the route's lowest threshold (ERROR) must bound Enabled")
	}
	if l := log.With(LoggerAttr, "zz"); l.Enabled(ctx, slog.LevelInfo) || !l.Enabled(ctx, slog.LevelWarn) {
		t.Error("an unconfigured name takes root's route")
	}
	// The first top-level name wins; one added inside a group is not a name.
	log.With(LoggerAttr, "dbg").With(LoggerAttr, "zz").Debug("first")
	log.WithGroup("g").With(LoggerAttr, "dbg").Debug("in group")
	if got := lines(out); !slices.Equal(got, []string{"R DEBUG dbg first"}) {
		t.Errorf("got %q", got)
	}
	// No route writes anything: Enabled is false for every level.
	log, _ = testHandler(t, Config{Level: slog.LevelInfo})
	if log.Enabled(ctx, LevelOff-1) {
		t.Error("no appender: Enabled must be false")
	}
}

// File appenders write their files; one file's appenders share its sink. Errors are at the
// appender's path: a file that cannot be opened, Dropwizard's validation of a logger's file
// appender (which Java skips), settings that differ for one file, a bad logFormat.
func TestNewHandler_fileAppender(t *testing.T) {
	dir := t.TempDir()
	file := func(name string) Appender {
		return Appender{Type: "file", Threshold: LevelAll, LogFormat: "F", TimeZone: time.UTC,
			File: &FileAppender{CurrentLogFilename: filepath.Join(dir, name)}}
	}
	cfg := Config{Level: slog.LevelInfo,
		Loggers:   []LoggerConfig{{Name: "io.x", Level: slog.LevelInfo, Additive: true, Appenders: []Appender{file("a.log")}}},
		Appenders: []Appender{console("R"), file("a.log"), file("./b.log")}}
	h, closer, err := newHandler(cfg, io.Discard, io.Discard, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	c := h.(*handler).core
	if len(c.sinks) != 3 { // the console (the files report there), a.log, b.log
		t.Errorf("%d sinks, want 3", len(c.sinks))
	}
	if c.loggers["io.x"].appenders[0].out != c.root.appenders[1].out {
		t.Error("two appenders of a.log: two sinks")
	}
	slog.New(h).With(LoggerAttr, "io.x").Info("m")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a.log")); string(b) != "F INFO io.x m\nF INFO io.x m\n" {
		t.Errorf("a.log %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "b.log")); string(b) != "F INFO io.x m\n" {
		t.Errorf("b.log %q", b)
	}

	other := file("a.log")
	other.File.ArchivedFileCount = 3
	noPattern := file("c.log")
	noPattern.File.Archive = true
	badFormat := file("d.log")
	badFormat.LogFormat = "%bogus"
	for _, c := range []struct {
		cfg       Config
		path, msg string
	}{
		{Config{Appenders: []Appender{console("R"), file("no/such\x00dir")}}, "logging.appenders.[1]", "cannot"},
		{Config{Loggers: []LoggerConfig{{Name: "a"}, {Name: "io.x", Appenders: []Appender{noPattern}}}}, "logging.loggers.io.x.appenders.[0]",
			"must have archivedLogFilenamePattern if archive is true"},
		{Config{Appenders: []Appender{file("a.log"), other}}, "logging.appenders.[1]", "writes the file of logging.appenders.[0] with other settings"},
		{Config{Appenders: []Appender{{Type: "file", TimeZone: time.UTC}}}, "logging.appenders.[0]", "without its settings"},
	} {
		_, _, err := newHandler(c.cfg, io.Discard, io.Discard, tagFormatters)
		if err == nil || !strings.HasPrefix(err.Error(), c.path+": ") || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("err = %v, want %q at %s", err, c.msg, c.path)
		}
	}
	_, _, err = NewHandler(Config{Appenders: []Appender{badFormat}}, io.Discard, io.Discard)
	if err == nil || !strings.HasPrefix(err.Error(), "logging.appenders.[0].logFormat: ") {
		t.Errorf("bad logFormat: %v", err)
	}
	if exists(filepath.Join(dir, "d.log")) {
		t.Error("a file appender with a bad logFormat opened its file")
	}
	for _, a := range []Appender{{Type: "syslog"}, {Type: "console", Target: "stdlog"}} {
		if _, _, err := newHandler(Config{Appenders: []Appender{a}}, os.Stdout, os.Stderr, tagFormatters); err == nil {
			t.Errorf("%+v: want an error", a)
		}
	}
}

// closeWriter records Close calls.
type closeWriter struct {
	bytes.Buffer
	closed bool
}

func (w *closeWriter) Close() error { w.closed = true; return nil }

func TestClose(t *testing.T) {
	var out, errOut closeWriter
	stderr := console("E")
	stderr.Target = "stderr"
	h, closer, err := newHandler(Config{Level: slog.LevelInfo, Appenders: []Appender{console("O"), stderr}}, &out, &errOut, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	slog.New(h).Info("m")
	if out.String() != "O INFO  m\n" || errOut.String() != "E INFO  m\n" {
		t.Errorf("stdout %q, stderr %q", out.String(), errOut.String())
	}
	if err := closer.Close(); err != nil || out.closed || errOut.closed {
		t.Errorf("Close = %v; stdout closed %v, stderr closed %v: the console never closes them", err, out.closed, errOut.closed)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestHandle_writeError(t *testing.T) {
	h, _, err := newHandler(Config{Level: slog.LevelInfo, Appenders: []Appender{console("O")}}, failWriter{}, failWriter{}, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	r := slog.NewRecord(time.Time{}, slog.LevelInfo, "m", 0)
	if err := h.Handle(context.Background(), r); err == nil || err.Error() != "disk full" {
		t.Errorf("Handle = %v, want the write error", err)
	}
}

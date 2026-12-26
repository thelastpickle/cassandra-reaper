package logging

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"
)

// sliceWriter cannot be compared with ==: its dynamic type holds a slice.
type sliceWriter []byte

func (sliceWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestSameWriter(t *testing.T) {
	var a, b bytes.Buffer
	for _, c := range []struct {
		x, y io.Writer
		want bool
	}{
		{nil, nil, true}, {&a, nil, false}, {nil, &a, false}, {&a, &a, true}, {&a, &b, false},
		{os.Stdout, os.Stdout, true}, {os.Stdout, os.Stderr, false}, {&a, os.Stdout, false},
		{sliceWriter{}, sliceWriter{}, false}, {consoleSink{&a}, consoleSink{&a}, true},
	} {
		if got := sameWriter(c.x, c.y); got != c.want {
			t.Errorf("sameWriter(%T, %T) = %v, want %v", c.x, c.y, got, c.want)
		}
	}
}

// One sink per distinct console writer: the closer and the locks follow it.
func TestConsoleSinks(t *testing.T) {
	var a, b bytes.Buffer
	errApp := console("E")
	errApp.Target = "stderr"
	cfg := Config{Appenders: []Appender{console("O"), errApp, console("P")}}
	for _, c := range []struct {
		stdout, stderr io.Writer
		sinks          int
	}{{&a, &a, 1}, {&a, &b, 2}} {
		h, _, err := newHandler(cfg, c.stdout, c.stderr, tagFormatters)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(h.(*handler).core.sinks); got != c.sinks {
			t.Errorf("%d sinks, want %d", got, c.sinks)
		}
	}
}

// Appenders share a formatter only when both their pattern and their zone are the same.
func TestFormatters_shared(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Skip(err)
	}
	other := console("O")
	other.TimeZone = paris
	made := 0
	h, _, err := newHandler(Config{Appenders: []Appender{console("O"), console("O"), other, console("X")}}, io.Discard, io.Discard,
		func(a Appender) (Formatter, error) { made++; return tagFormatters(a) })
	if err != nil {
		t.Fatal(err)
	}
	if made != 3 || len(h.(*handler).core.formatters) != 3 {
		t.Errorf("%d formatters made, want 3 (O/UTC, O/Paris, X)", made)
	}
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

// The first write error is returned; later appenders are still written.
func TestHandle_firstWriteError(t *testing.T) {
	errApp := console("E")
	errApp.Target = "stderr"
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{console("O"), errApp}, Loggers: []LoggerConfig{
		{Name: "a", Level: slog.LevelInfo, Additive: true, Appenders: []Appender{errApp}},
	}}
	h, _, err := newHandler(cfg, errWriter{errors.New("first")}, errWriter{errors.New("second")}, tagFormatters)
	if err != nil {
		t.Fatal(err)
	}
	r := slog.NewRecord(time.Time{}, slog.LevelInfo, "m", 0)
	if err := h.Handle(context.Background(), r); err == nil || err.Error() != "first" {
		t.Errorf("Handle = %v, want first", err)
	}
	r.Add(LoggerAttr, "a") // stderr (a's), stdout (root's), stderr (root's)
	if err := h.Handle(context.Background(), r); err == nil || err.Error() != "second" {
		t.Errorf("Handle = %v, want second", err)
	}
	if l := slog.New(h); l.Enabled(context.Background(), LevelOff) {
		t.Error("LevelOff must never be enabled")
	}
	var out bytes.Buffer
	all, _, _ := newHandler(Config{Level: LevelAll, Appenders: []Appender{console("O")}}, &out, &out, tagFormatters)
	if err := all.Handle(context.Background(), slog.NewRecord(time.Time{}, LevelOff, "off", 0)); err != nil || out.Len() != 0 {
		t.Errorf("a record at LevelOff was written: %q, %v", out.String(), err)
	}
	none, _, _ := newHandler(Config{Level: LevelOff}, io.Discard, io.Discard, tagFormatters)
	if none.Enabled(context.Background(), LevelOff) || none.WithAttrs([]slog.Attr{slog.String(LoggerAttr, "a")}).Enabled(context.Background(), LevelOff) {
		t.Error("no route writes: LevelOff must not be enabled")
	}
}

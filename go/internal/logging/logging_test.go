package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// setDefault installs a JSON handler writing to a new buffer as the default logger, restores the
// previous default when the test ends, and returns the buffer.
func setDefault(t *testing.T) *bytes.Buffer {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	buf := &bytes.Buffer{}
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	return buf
}

func decode(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("decode %q: %v", buf.String(), err)
	}
	return rec
}

func TestFor_attachesLogger(t *testing.T) {
	buf := setDefault(t)
	For("io.cassandrareaper.service.Heart").Info("hi", "k", 1)
	rec := decode(t, buf)
	if rec[LoggerAttr] != "io.cassandrareaper.service.Heart" {
		t.Errorf("logger = %v, want io.cassandrareaper.service.Heart (record %v)", rec[LoggerAttr], rec)
	}
	if rec["k"] != float64(1) || rec["msg"] != "hi" {
		t.Errorf("record = %v, want msg hi and k 1", rec)
	}
}

func TestFor_followsSetDefault(t *testing.T) {
	first := setDefault(t)
	For("a.B").Info("one")
	second := &bytes.Buffer{}
	slog.SetDefault(slog.New(slog.NewJSONHandler(second, nil)))
	For("a.C").Info("two")
	if rec := decode(t, first); rec["msg"] != "one" || rec[LoggerAttr] != "a.B" {
		t.Errorf("first handler got %v", rec)
	}
	if rec := decode(t, second); rec["msg"] != "two" || rec[LoggerAttr] != "a.C" {
		t.Errorf("second handler got %v", rec)
	}
}

// The attribute stays at the top level when the caller adds a group afterwards.
func TestFor_loggerOutsideGroups(t *testing.T) {
	buf := setDefault(t)
	For("a.B").WithGroup("g").Info("m", "k", 1)
	rec := decode(t, buf)
	if rec[LoggerAttr] != "a.B" {
		t.Errorf("logger = %v, want a.B at the top level (record %v)", rec[LoggerAttr], rec)
	}
}

func TestAttrNames(t *testing.T) {
	if LoggerAttr != "logger" || ThreadAttr != "thread" {
		t.Errorf("LoggerAttr %q, ThreadAttr %q; the ledger fixes logger and thread", LoggerAttr, ThreadAttr)
	}
}

func TestNamed_nilBaseIsTheDefault(t *testing.T) {
	buf := setDefault(t)
	Named(nil, "a.B").Info("m")
	if rec := decode(t, buf); rec[LoggerAttr] != "a.B" || rec["msg"] != "m" {
		t.Errorf("record = %v, want logger a.B from the default handler", rec)
	}
}

func TestNamed_baseGetsOneName(t *testing.T) {
	buf := &bytes.Buffer{}
	base := slog.New(slog.NewTextHandler(buf, nil)).With("k", 1)
	Named(base, "a.B").Info("m")
	if got := strings.Count(buf.String(), " "+LoggerAttr+"="); got != 1 || !strings.Contains(buf.String(), " k=1 "+LoggerAttr+"=a.B\n") {
		t.Errorf("record %q: want k=1 and one logger=a.B", buf.String())
	}
}

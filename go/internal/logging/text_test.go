package logging

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// envConfig is what env mode builds: the root level and one console appender in Go's text
// format (LogFormat "").
func envConfig(root, threshold slog.Level) Config {
	return Config{Level: root, Appenders: []Appender{{Type: "console", Threshold: threshold, TimeZone: time.UTC, Target: "stdout"}}}
}

// step derives a handler (With, WithGroup) or logs through it.
type step func(h slog.Handler) slog.Handler

func with(args ...any) step {
	return func(h slog.Handler) slog.Handler {
		r := slog.NewRecord(time.Time{}, 0, "", 0)
		r.Add(args...)
		var as []slog.Attr
		r.Attrs(func(a slog.Attr) bool { as = append(as, a); return true })
		return h.WithAttrs(as)
	}
}

func group(name string) step { return func(h slog.Handler) slog.Handler { return h.WithGroup(name) } }

// The placeholder prints exactly what today's slog.TextHandler prints, at today's level (the
// higher of the root level and the console threshold), for every shape of record: Docker mode's
// bytes do not change (Review Focus 3).
func TestPlaceholder_matchesTextHandler(t *testing.T) {
	at := time.Date(2026, 12, 24, 10, 11, 12, 13_000_000, time.UTC)
	chains := map[string][]step{
		"plain":         nil,
		"named":         {with(LoggerAttr, "io.cassandrareaper.service.RepairRunner")},
		"with":          {with("a", 1, "b", "two words")},
		"group":         {with(LoggerAttr, "x"), group("g")},
		"group attrs":   {with(LoggerAttr, "x"), group("g"), with("b", 2)},
		"nested":        {with("a", 1), group("g"), with("b", 2), group("h"), with("c", true)},
		"empty group":   {group("g"), group("h")},
		"empty with":    {with(), group("g"), with()},
		"group value":   {with("v", slog.GroupValue(slog.Int("i", 1), slog.String("s", "x=y")))},
		"logger in grp": {group("g"), with(LoggerAttr, "y")},
	}
	records := []func() slog.Record{
		func() slog.Record { return slog.NewRecord(at, slog.LevelInfo, "hello", 0) },
		func() slog.Record {
			r := slog.NewRecord(at, slog.LevelWarn, "w", 0)
			r.Add("k", 1, "q", `"quoted"`)
			return r
		},
		func() slog.Record {
			r := slog.NewRecord(at, slog.LevelError, "grouped", 0)
			r.AddAttrs(slog.Group("req", slog.String("method", "GET"), slog.Group("empty")), slog.Any("err", context.Canceled))
			return r
		},
		func() slog.Record {
			r := slog.NewRecord(at, slog.LevelDebug, "d", 0)
			r.Add(LoggerAttr, "rec.name")
			return r
		},
		func() slog.Record { return slog.NewRecord(at, LevelTrace, "trace", 0) },
		func() slog.Record { return slog.NewRecord(time.Time{}, slog.LevelInfo, "no time", 0) },
		func() slog.Record { r := slog.NewRecord(at, slog.LevelInfo, "", 0); r.Add("", "x", "e", ""); return r },
	}
	for _, lv := range []struct{ root, threshold slog.Level }{
		{slog.LevelInfo, slog.LevelInfo}, {slog.LevelDebug, slog.LevelWarn}, {LevelOff, slog.LevelInfo}, {LevelTrace, LevelAll},
	} {
		for name, chain := range chains {
			var want, got bytes.Buffer
			text := slog.Handler(slog.NewTextHandler(&want, &slog.HandlerOptions{Level: max(lv.root, lv.threshold)}))
			ours, _, err := NewHandler(envConfig(lv.root, lv.threshold), &got, &got)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range chain {
				text, ours = s(text), s(ours)
			}
			for _, rec := range records {
				r := rec()
				if text.Enabled(context.Background(), r.Level) {
					_ = text.Handle(context.Background(), r)
				}
				if ours.Enabled(context.Background(), r.Level) {
					_ = ours.Handle(context.Background(), r)
				}
			}
			if got.String() != want.String() {
				t.Errorf("root %v, threshold %v, %s:\n ours %q\n text %q", lv.root, lv.threshold, name, got.String(), want.String())
			}
		}
	}
}

// Through slog.Logger too (its Enabled check, its record building): the same lines but for the
// time, which the two loggers take a moment apart.
func TestPlaceholder_throughLogger(t *testing.T) {
	var want, got bytes.Buffer
	text := slog.New(slog.NewTextHandler(&want, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h, _, err := NewHandler(envConfig(slog.LevelDebug, slog.LevelInfo-4), &got, &got)
	if err != nil {
		t.Fatal(err)
	}
	ours := slog.New(h)
	for _, l := range []*slog.Logger{text, ours} {
		n := l.With(LoggerAttr, "a.b")
		n.Debug("d", "k", 1)
		n.WithGroup("g").Info("i", slog.Group("x", "y", 2))
		// slog.Logger never passes an empty group name to its handler (TextHandler would open a
		// group named "" if it did; the handler contract asks for the receiver).
		n.WithGroup("").Info("empty group name", "k", 1)
		l.Log(context.Background(), LevelTrace, "dropped")
		l.Warn("unnamed", "err", "boom")
	}
	stamp := regexp.MustCompile(`time=\S+ `)
	if g, w := stamp.ReplaceAllString(got.String(), ""), stamp.ReplaceAllString(want.String(), ""); g != w {
		t.Errorf("ours %q\ntext %q", g, w)
	}
}

// Review Focus 4: records logged from many goroutines come out as whole lines.
func TestPlaceholder_concurrent(t *testing.T) {
	var out bytes.Buffer
	h, _, err := NewHandler(envConfig(slog.LevelInfo, LevelAll), &out, &out)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(h)
	const goroutines, records = 50, 200
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			l := log.With(LoggerAttr, "g"+strconv.Itoa(g))
			for i := range records {
				l.Info("record", "g", g, "i", i, "pad", strings.Repeat("x", 100))
			}
		})
	}
	wg.Wait()
	line := regexp.MustCompile(`^time=\S+ level=INFO msg=record logger=g(\d+) g=(\d+) i=\d+ pad=x{100}$`)
	ls := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(ls) != goroutines*records {
		t.Fatalf("%d lines, want %d", len(ls), goroutines*records)
	}
	for _, l := range ls {
		if m := line.FindStringSubmatch(l); m == nil || m[1] != m[2] {
			t.Fatalf("not one whole record: %q", l)
		}
	}
}

// An empty LogFormat (env mode until CFG-15) keeps the placeholder; any other prints its pattern.
func TestNewHandler_patternFormat(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{
		{Type: "console", Threshold: LevelAll, LogFormat: "", TimeZone: time.UTC, Target: "stdout"},
		{Type: "console", Threshold: LevelAll, LogFormat: "%-5level %logger: %msg%n", TimeZone: time.UTC, Target: "stdout"},
		{Type: "console", Threshold: LevelAll, LogFormat: DefaultLogFormat, TimeZone: time.UTC, Target: "stderr"},
	}}
	h, closer, err := NewHandler(cfg, &out, &out)
	if err != nil {
		t.Fatal(err)
	}
	slog.New(h).With(LoggerAttr, "io.cassandrareaper.X").Info("m", "k", "v w")
	want := "time=TIME level=INFO msg=m logger=io.cassandrareaper.X k=\"v w\"\n" +
		"INFO  io.cassandrareaper.X: m k=\"v w\"\n" +
		"INFO  [DATE] io.cassandrareaper.X: m k=\"v w\"\n"
	got := regexp.MustCompile(`time=\S+`).ReplaceAllString(out.String(), "time=TIME")
	got = regexp.MustCompile(`\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}\]`).ReplaceAllString(got, "[DATE]")
	if got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
	if err := closer.Close(); err != nil {
		t.Error(err)
	}
}

// A pattern ParsePattern refuses is the appender's error, at its logFormat.
func TestNewHandler_badPattern(t *testing.T) {
	bad := Appender{Type: "console", Threshold: LevelAll, LogFormat: "%X %m", TimeZone: time.UTC, Target: "stdout"}
	for _, c := range []struct {
		cfg  Config
		path string
	}{
		{Config{Appenders: []Appender{DefaultConfig().Appenders[0], bad}}, "logging.appenders.[1].logFormat"},
		{Config{Loggers: []LoggerConfig{{Name: "io.x", Appenders: []Appender{bad}}}}, "logging.loggers.io.x.appenders.[0].logFormat"},
	} {
		_, _, err := NewHandler(c.cfg, io.Discard, io.Discard)
		if err == nil || err.Error() != c.path+": %X is not supported by Go Reaper" {
			t.Errorf("err = %v, want one at %s", err, c.path)
		}
	}
	if f, err := ParsePattern("%X", time.UTC); f != nil || err == nil {
		t.Errorf("ParsePattern of a bad pattern: %v, %v", f, err)
	}
}

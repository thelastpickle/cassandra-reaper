package logging

import (
	"bytes"
	"io"
	"log/slog"
	"regexp"
	"testing"
	"time"
)

// Each appender prints its pattern. CFG-15: an empty LogFormat no longer prints Go's text format
// (Docker mode's placeholder): it is refused, since FromYAML fills a null logFormat with
// DefaultLogFormat as Dropwizard does, so only a caller's mistake leaves it empty.
func TestNewHandler_patternFormat(t *testing.T) {
	var out bytes.Buffer
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{
		{Type: "console", Threshold: LevelAll, LogFormat: "%-5level %logger: %msg%n", TimeZone: time.UTC, Target: "stdout"},
		{Type: "console", Threshold: LevelAll, LogFormat: DefaultLogFormat, TimeZone: time.UTC, Target: "stderr"},
	}}
	h, closer, err := NewHandler(cfg, &out, &out)
	if err != nil {
		t.Fatal(err)
	}
	slog.New(h).With(LoggerAttr, "io.cassandrareaper.X").Info("m", "k", "v w")
	want := "INFO  io.cassandrareaper.X: m k=\"v w\"\n" +
		"INFO  [DATE] io.cassandrareaper.X: m k=\"v w\"\n"
	got := regexp.MustCompile(`\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}\]`).ReplaceAllString(out.String(), "[DATE]")
	if got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
	if err := closer.Close(); err != nil {
		t.Error(err)
	}
	cfg.Appenders = append(cfg.Appenders, Appender{Type: "console", Threshold: LevelAll, TimeZone: time.UTC, Target: "stdout"})
	if _, _, err := NewHandler(cfg, &out, &out); err == nil || err.Error() != "logging.appenders.[2].logFormat: the pattern is empty" {
		t.Errorf("an empty LogFormat: err = %v", err)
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

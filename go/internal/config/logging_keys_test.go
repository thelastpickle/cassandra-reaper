package config

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// The logging-* captures' probes: what Go keeps of the logging block, and what it drops.
func init() {
	probes["logging@class"] = probe{get: func(*Config) string { return "DefaultLoggingFactory" }}
	probes["logging.level@level"] = probe{get: func(c *Config) string { return levelName(c.Logging.Level) }}
	probes["logging@configure"] = probe{get: func(*Config) string { return "ok" }}
	for i := range 2 {
		addAppenderProbes(i)
	}
	dropped = regexp.MustCompile(dropped.String() +
		`|^logging\.appenders\[\d\]\.(queueSize|discardingThreshold|messageRate|includeCallerData|filterFactories|layout)$`)
	// timeZone: system is the machine's zone: Java prints its ID, Go holds logging.SystemZone.
	yamlDeviations["logging-console-timezone-system"] = "OK"
}

// levelName is the logback name of a Go level. ALL is TRACE in Go: no record is below TRACE.
func levelName(l slog.Level) string {
	switch l {
	case logging.LevelOff:
		return "OFF"
	case slog.LevelError:
		return "ERROR"
	case slog.LevelWarn:
		return "WARN"
	case slog.LevelInfo:
		return "INFO"
	case slog.LevelDebug:
		return "DEBUG"
	case logging.LevelTrace:
		return "TRACE"
	}
	return l.String()
}

func addAppenderProbes(i int) {
	at := func(c *Config) *logging.Appender {
		if i >= len(c.Logging.Appenders) {
			return nil
		}
		return &c.Logging.Appenders[i]
	}
	str := func(f func(*logging.Appender) string, nullAs string) probe {
		return probe{get: func(c *Config) string {
			if a := at(c); a != nil {
				return f(a)
			}
			return "null"
		}, nullAs: nullAs}
	}
	file := func(f func(*logging.FileAppender) string, nullAs string) probe {
		return str(func(a *logging.Appender) string {
			if a.File == nil {
				return "null"
			}
			return f(a.File)
		}, nullAs)
	}
	p := "logging.appenders[" + strconv.Itoa(i) + "]"
	probes[p+"@class"] = str(func(a *logging.Appender) string {
		return map[string]string{"console": "ConsoleAppenderFactory", "file": "FileAppenderFactory"}[a.Type]
	}, "")
	probes[p+".threshold"] = str(func(a *logging.Appender) string { return levelName(a.Threshold) }, "")
	probes[p+".logFormat"] = str(func(a *logging.Appender) string { return a.LogFormat }, logging.DefaultLogFormat)
	probes[p+".timeZone.ID"] = str(func(a *logging.Appender) string { return a.TimeZone.String() }, "")
	probes[p+".target"] = str(func(a *logging.Appender) string { return strings.ToUpper(a.Target) }, "")
	probes[p+".currentLogFilename"] = file(func(f *logging.FileAppender) string { return f.CurrentLogFilename }, "")
	probes[p+".archive"] = file(func(f *logging.FileAppender) string { return strconv.FormatBool(f.Archive) }, "")
	probes[p+".archivedLogFilenamePattern"] = file(func(f *logging.FileAppender) string { return f.ArchivedLogFilenamePattern }, "")
	probes[p+".archivedFileCount"] = file(func(f *logging.FileAppender) string { return strconv.Itoa(f.ArchivedFileCount) }, "")
	probes[p+".maxFileSize.toBytes()"] = file(func(f *logging.FileAppender) string { return strconv.FormatInt(f.MaxFileSize, 10) }, "0")
	probes[p+".totalSizeCap.toBytes()"] = file(func(f *logging.FileAppender) string { return strconv.FormatInt(f.TotalSizeCap, 10) }, "0")
}

// logbackProbe reads "logback:<name>@<attr>" from the decoded loggers as logback holds them
// after Dropwizard's configure: ROOT in any case is the root, which takes level, then each ROOT
// entry's level, additivity and appenders (its own before the root appenders).
func logbackProbe(p string) probe {
	spec := strings.TrimPrefix(p, "logback:")
	at := strings.LastIndex(spec, "@")
	name, attr := spec[:at], spec[at+1:]
	own := func(c *Config) (lc logging.LoggerConfig, found bool) {
		root := strings.EqualFold(name, "ROOT")
		if root {
			lc = logging.LoggerConfig{Level: c.Logging.Level, Additive: true}
		}
		for _, l := range c.Logging.Loggers {
			switch {
			case root && strings.EqualFold(l.Name, "ROOT"):
				lc.Level, lc.Additive = l.Level, l.Additive
				lc.Appenders = append(lc.Appenders, l.Appenders...)
			case !root && l.Name == name:
				lc, found = l, true
			}
		}
		if root {
			lc.Appenders = append(lc.Appenders, c.Logging.Appenders...)
		}
		return lc, found || root
	}
	return probe{nullAs: "null", get: func(c *Config) string {
		lc, found := own(c)
		switch attr {
		case "level":
			if !found {
				return "null"
			}
			return levelName(lc.Level)
		case "effective":
			return levelName(effectiveLevel(c, name))
		case "additive":
			return strconv.FormatBool(!found || lc.Additive)
		default:
			return strconv.Itoa(len(lc.Appenders))
		}
	}}
}

// effectiveLevel is logback's effective level of a logger name over the decoded loggers: its
// own, else its nearest configured ancestor's ('.' and '$' end segments), else the root's. An
// independent reading of the hierarchy, to check the decoder's output against the captures.
func effectiveLevel(c *Config, name string) slog.Level {
	if strings.EqualFold(name, "ROOT") {
		name = ""
	}
	for n := name; n != ""; {
		for _, l := range slices.Backward(c.Logging.Loggers) {
			if l.Name == n {
				return l.Level
			}
		}
		i := strings.LastIndexAny(n, ".$")
		if i < 0 {
			break
		}
		n = n[:i]
	}
	l := c.Logging.Level
	for _, lc := range c.Logging.Loggers {
		if strings.EqualFold(lc.Name, "ROOT") {
			l = lc.Level
		}
	}
	return l
}

// loggingEquivalent reports the logging values Go holds differently from Java's getters, with
// the same effect: ALL is TRACE in Go (no record is below TRACE); an empty logFormat is the
// default pattern (Dropwizard's buildLayout ignores it); a short zone ID is its target zone.
func loggingEquivalent(probe, got, java string) bool {
	switch {
	case java == "ALL" && got == "TRACE":
		return true
	case strings.HasSuffix(probe, ".logFormat"):
		return java == "" && got == logging.DefaultLogFormat
	case strings.HasSuffix(probe, ".timeZone.ID"):
		return javaShortZones[java] == got
	}
	return false
}

// TimeZone.getTimeZone, from TestJavaTimeZone's Java 17 capture (java.util.TimeZone on macOS):
// the ID and raw offset of each text.
func TestJavaTimeZone(t *testing.T) {
	for in, want := range map[string]struct {
		id     string
		offset int
	}{
		"GMT+0": {"GMT+00:00", 0}, "GMT-0": {"GMT-00:00", 0}, "GMT+2": {"GMT+02:00", 7200},
		"GMT+02": {"GMT+02:00", 7200}, "GMT+2:30": {"GMT+02:30", 9000}, "GMT+2:3": {"GMT", 0},
		"GMT+0230": {"GMT+02:30", 9000}, "GMT+230": {"GMT+02:30", 9000}, "GMT+23:59": {"GMT+23:59", 86340},
		"GMT+24": {"GMT", 0}, "GMT+12:60": {"GMT", 0}, "GMT+123": {"GMT+01:23", 4980}, "GMT+": {"GMT", 0},
		"GMT2": {"GMT", 0}, "gmt+2": {"GMT", 0}, "GMT+02:30:00": {"GMT", 0}, "GMT +2": {"GMT", 0},
		"GMT+ 2": {"GMT", 0}, "UTC+02:00": {"GMT", 0}, "GMT-05:30": {"GMT-05:30", -19800},
		"Etc/GMT+5": {"Etc/GMT+5", -18000}, "US/Pacific": {"US/Pacific", -28800}, "Zulu": {"Zulu", 0},
		"posixrules": {"GMT", 0}, "Asia/Kolkata": {"Asia/Kolkata", 19800}, "IST": {"Asia/Kolkata", 19800},
		"MST": {"MST", -25200}, "HST": {"HST", -36000}, "EST": {"EST", -18000}, "CET": {"CET", 3600},
		"UTC": {"UTC", 0}, "utc": {"GMT", 0}, "europe/paris": {"GMT", 0}, "Local": {"GMT", 0}, "": {"GMT", 0},
		"Z": {"GMT", 0}, "bogus": {"GMT", 0}, "../etc/passwd": {"GMT", 0},
	} {
		loc := javaTimeZone(in)
		_, off := time.Date(2026, 1, 15, 12, 0, 0, 0, loc).Zone()
		if loc.String() != want.id || off != want.offset {
			t.Errorf("javaTimeZone(%q) = %s %d, want %s %d", in, loc, off, want.id, want.offset)
		}
	}
	if javaTimeZone("system") != logging.SystemZone || javaTimeZone("SYSTEM") != logging.SystemZone {
		t.Error("system must be the machine's zone")
	}
}

const loggingBase = "storageType: memory\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\n" +
	"repairIntensity: 0.9\nrepairParallelism: DATACENTER_AWARE\nrepairRunThreadCount: 15\n"

func fromLogging(t *testing.T, block string) (*Config, []Warning, error) {
	t.Helper()
	root, err := yamldoc.Parse([]byte(loggingBase + "logging:\n" + block + "\n"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return FromYAML(root)
}

// loggingField is one Dropwizard 5.0.2 property of the logging block, a value for it, what Go
// does with it, and for a supported value the field it lands in.
type loggingField struct {
	class, key, value, treatment string // treatment: supported, warned, refused
	check                        func(logging.Config) bool
}

// loggingFields is every property of DefaultLoggingFactory, LoggerConfiguration,
// AbstractAppenderFactory, ConsoleAppenderFactory and FileAppenderFactory at Dropwizard 5.0.2,
// and the appender types (go/docs/configuration.md, "logging").
var loggingFields = []loggingField{
	{"logging", "type", "default", "supported", nil},
	{"logging", "type", "external", "refused", nil},
	{"logging", "level", "DEBUG", "supported", func(l logging.Config) bool { return l.Level == slog.LevelDebug }},
	{"logging", "loggers", "{a: WARN}", "supported", func(l logging.Config) bool {
		return reflect.DeepEqual(l.Loggers, []logging.LoggerConfig{{Name: "a", Level: slog.LevelWarn, Additive: true}})
	}},
	{"logging", "appenders", "[]", "supported", func(l logging.Config) bool { return len(l.Appenders) == 0 }},

	{"logger", "level", "ERROR", "supported", func(l logging.Config) bool { return l.Loggers[0].Level == slog.LevelError }},
	{"logger", "additive", "false", "supported", func(l logging.Config) bool { return !l.Loggers[0].Additive }},
	{"logger", "appenders", "[{type: console, target: stderr}]", "supported", func(l logging.Config) bool {
		return len(l.Loggers[0].Appenders) == 1 && l.Loggers[0].Appenders[0].Target == "stderr"
	}},
	{"logger", "appenders", "[{type: syslog}]", "refused", nil},

	{"console", "type", "console", "supported", nil},
	{"console", "threshold", "WARN", "supported", func(l logging.Config) bool { return l.Appenders[0].Threshold == slog.LevelWarn }},
	{"console", "logFormat", "'%m%n'", "supported", func(l logging.Config) bool { return l.Appenders[0].LogFormat == "%m%n" }},
	{"console", "logFormat", "'%-5level %logger: %msg%n'", "supported", func(l logging.Config) bool {
		return l.Appenders[0].LogFormat == "%-5level %logger: %msg%n"
	}},
	{"console", "logFormat", "'%X'", "refused", nil},
	{"console", "logFormat", "'%d{HH, Mars/Base}'", "refused", nil},
	{"file", "logFormat", "'%red(%m)'", "refused", nil},
	{"logger", "appenders", "[{type: console, logFormat: '%caller'}]", "refused", nil},
	{"console", "layout", "~", "supported", nil},
	{"console", "timeZone", "Europe/Paris", "supported", func(l logging.Config) bool { return l.Appenders[0].TimeZone.String() == "Europe/Paris" }},
	{"console", "queueSize", "512", "warned", nil},
	{"console", "discardingThreshold", "0", "warned", nil},
	{"console", "messageRate", "1s", "refused", nil},
	{"console", "includeCallerData", "true", "warned", nil},
	{"console", "filterFactories", "[]", "supported", nil},
	{"console", "filterFactories", "[{type: uri, uris: [/ping]}]", "refused", nil},
	{"console", "neverBlock", "true", "warned", nil},
	{"console", "target", "stderr", "supported", func(l logging.Config) bool { return l.Appenders[0].Target == "stderr" }},

	{"file", "currentLogFilename", "/r.log", "supported", func(l logging.Config) bool { return l.Appenders[0].File.CurrentLogFilename == "/r.log" }},
	{"file", "archive", "false", "supported", func(l logging.Config) bool { return !l.Appenders[0].File.Archive }},
	{"file", "archivedLogFilenamePattern", "/r-%d-%i.log", "supported", func(l logging.Config) bool {
		return l.Appenders[0].File.ArchivedLogFilenamePattern == "/r-%d-%i.log"
	}},
	{"file", "archivedFileCount", "3", "supported", func(l logging.Config) bool { return l.Appenders[0].File.ArchivedFileCount == 3 }},
	{"file", "maxFileSize", "1KiB", "supported", func(l logging.Config) bool { return l.Appenders[0].File.MaxFileSize == 1024 }},
	{"file", "totalSizeCap", "1MiB", "supported", func(l logging.Config) bool { return l.Appenders[0].File.TotalSizeCap == 1<<20 }},
	{"file", "bufferSize", "16KiB", "warned", nil},
	{"file", "immediateFlush", "false", "warned", nil},

	{"type", "type", "syslog", "refused", nil},
	{"type", "type", "tcp", "refused", nil},
	{"type", "type", "udp", "refused", nil},
	{"type", "type", "tls", "refused", nil},
}

// yamlOf is the logging block holding f, and the path f's key has in it.
func (f loggingField) yamlOf() (block, path string) {
	const file = "type: file, currentLogFilename: /c.log, archivedLogFilenamePattern: /r-%d-%i.log, maxFileSize: 1MiB"
	switch f.class {
	case "logging":
		return "  " + f.key + ": " + f.value, "logging." + f.key
	case "logger":
		return "  loggers:\n    a: {" + f.key + ": " + f.value + "}", "logging.loggers.a." + f.key
	case "console":
		return "  appenders: [{type: console, " + f.key + ": " + f.value + "}]", "logging.appenders.[0]." + f.key
	case "file":
		return "  appenders: [{" + file + ", " + f.key + ": " + f.value + "}]", "logging.appenders.[0]." + f.key
	default:
		return "  appenders: [{type: " + f.value + "}]", "logging.appenders.[0]"
	}
}

func TestDecodeLogging_classification(t *testing.T) {
	for _, f := range loggingFields {
		block, path := f.yamlOf()
		cfg, warnings, err := fromLogging(t, block)
		var pe *yamldoc.PathError
		if errors.As(err, &pe) || errors.As(err, new(*ValidationError)) {
			t.Errorf("%s.%s: %s is not bound: %v", f.class, f.key, f.value, err)
			continue
		}
		got := "supported"
		var se *StartupError
		switch {
		case errors.As(err, &se):
			got = "refused"
			if se.Var != path && !strings.HasPrefix(se.Var, path+".") {
				t.Errorf("%s.%s: refused at %s, want %s", f.class, f.key, se.Var, path)
			}
		case len(warnings) > 0:
			got = "warned"
			if len(warnings) != 1 || warnings[0].Var != path {
				t.Errorf("%s.%s: warnings %v, want one at %s", f.class, f.key, warnings, path)
			}
		case f.check != nil && !f.check(cfg.Logging):
			t.Errorf("%s.%s: %s not kept: %+v", f.class, f.key, f.value, cfg.Logging)
		}
		if got != f.treatment {
			t.Errorf("%s.%s: %s is %s, want %s (%v %v)", f.class, f.key, f.value, got, f.treatment, err, warnings)
		}
	}
}

// Loggers keep document order; a level string is an additive logger; objects default to INFO
// and additive; ROOT entries stay (the handler folds them into the root).
func TestDecodeLogging_loggers(t *testing.T) {
	cfg, warnings, err := fromLogging(t, "  loggers:\n    z: DEBUG\n    a: {additive: false}\n    ROOT: off\n    m: {level: warn, appenders: [{type: console}]}")
	if err != nil || len(warnings) != 0 {
		t.Fatal(err, warnings)
	}
	console := logging.Appender{Type: "console", Threshold: logging.LevelAll, LogFormat: logging.DefaultLogFormat, TimeZone: time.UTC, Target: "stdout"}
	want := []logging.LoggerConfig{
		{Name: "z", Level: slog.LevelDebug, Additive: true},
		{Name: "a", Level: slog.LevelInfo},
		{Name: "ROOT", Level: logging.LevelOff, Additive: true},
		{Name: "m", Level: slog.LevelWarn, Additive: true, Appenders: []logging.Appender{console}},
	}
	if len(cfg.Logging.Loggers) != len(want) {
		t.Fatalf("Loggers = %+v", cfg.Logging.Loggers)
	}
	for i, l := range cfg.Logging.Loggers {
		if l.Name != want[i].Name || l.Level != want[i].Level || l.Additive != want[i].Additive || !reflect.DeepEqual(l.Appenders, want[i].Appenders) {
			t.Errorf("Loggers[%d] = %+v, want %+v", i, l, want[i])
		}
	}
}

// What Java's configure fails on at startup, Go refuses at the path, after validation.
func TestDecodeLogging_startupFailures(t *testing.T) {
	// One {block, path} pair per line: Go 1.26 and 1.27 gofmt align a key-value table differently.
	for _, c := range [][2]string{
		{"  loggers:\n    a: {additive: maybe}", "logging.loggers.a.additive"},
		{"  loggers:\n    a: 5", "logging.loggers.a"},
		{"  loggers:\n    a: ~", "logging.loggers.a"},
		{"  loggers:\n    a: {appenders: [~]}", "logging.loggers.a.appenders.[0]"},
		{"  loggers:\n    a: {appenders: [{type: console, target: ~}]}", "logging.loggers.a.appenders.[0].target"},
		{"  loggers:\n    a: {appenders: [{type: console, timeZone: ~}]}", "logging.loggers.a.appenders.[0].timeZone"},
		{"  appenders: [~]", "logging.appenders.[0]"},
		{"  appenders: [{type: file, currentLogFilename: /r, archive: false, bufferSize: ~}]", "logging.appenders.[0].bufferSize"},
	} {
		block, path := c[0], c[1]
		_, _, err := fromLogging(t, block)
		var se *StartupError
		if !errors.As(err, &se) || se.Var != path {
			t.Errorf("%q: %v, want a refusal at %s", block, err, path)
		}
	}
	// Validation first: Java checks the file before it configures logging.
	_, _, err := fromLogging(t, "  loggers:\n    a: 5\n  appenders: [{type: console, queueSize: 0}]")
	if !errors.As(err, new(*ValidationError)) {
		t.Errorf("err = %v, want the validation error first", err)
	}
}

// Logger objects are bound as Dropwizard's own mapper does at startup: unknown keys ignored, no
// Bean Validation (logging-logger-unknown, -appender-unknown, -appender-queue0, -rate-over).
func TestDecodeLogging_loggerObjectsLenient(t *testing.T) {
	cfg, warnings, err := fromLogging(t, "  loggers:\n    a: {fooBar: 1, appenders: [{type: console, fooBar: 2, queueSize: 0, threshold: ~}]}")
	if err != nil {
		t.Fatal(err)
	}
	if a := cfg.Logging.Loggers[0].Appenders[0]; a.Threshold != slog.LevelInfo {
		t.Errorf("threshold ~ = %v, want INFO", a.Threshold)
	}
	if len(warnings) != 1 || warnings[0].Var != "logging.loggers.a.appenders.[0].queueSize" {
		t.Errorf("warnings = %v", warnings)
	}
}

// logging-routing.yaml ran on the master jar printed logging-routing.log: each appender prefixes
// its lines with its name. A record of a logger at a level is written once per appender on its
// route, so Go must write as many lines for it as the capture shows distinct prefixes.
func TestDecodeLogging_routingCapture(t *testing.T) {
	src, err := os.ReadFile("testdata/yaml/logging-routing.yaml")
	if err != nil {
		t.Fatal(err)
	}
	root, err := yamldoc.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _, err := FromYAML(root)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Open("testdata/yaml/logging-routing.log")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = log.Close() }()
	line := regexp.MustCompile(`^(ROOT|ADD|NONADD|THRESH) +(TRACE|DEBUG|INFO|WARN|ERROR) +(\S+):`)
	prefixes := map[[2]string]map[string]bool{}
	sc := bufio.NewScanner(log)
	for sc.Scan() {
		if m := line.FindStringSubmatch(sc.Text()); m != nil {
			k := [2]string{m[2], m[3]}
			if prefixes[k] == nil {
				prefixes[k] = map[string]bool{}
			}
			prefixes[k][m[1]] = true
		}
	}
	if len(prefixes) < 15 {
		t.Fatalf("%d (level, logger) pairs in the capture", len(prefixes))
	}
	var out bytes.Buffer
	h, _, err := logging.NewHandler(cfg.Logging, &out, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for k, ps := range prefixes {
		lv, _ := logging.ParseLevel(k[0])
		slog.New(h).With(logging.LoggerAttr, k[1]).Log(t.Context(), lv, "m")
		if got := strings.Count(out.String(), "\n"); got != len(ps) {
			t.Errorf("%s %s: Go writes %d lines, Java %d (%v)", k[0], k[1], got, len(ps), ps)
		}
		out.Reset()
	}
	// Lines the capture does not have: below the logger's level.
	for _, k := range [][2]string{{"DEBUG", "io.cassandrareaper.ReaperApplication"}, {"INFO", "org.eclipse.jetty.util.DeprecationWarning"}, {"DEBUG", "org.eclipse.jetty.server.Server"}} {
		lv, _ := logging.ParseLevel(k[0])
		slog.New(h).With(logging.LoggerAttr, k[1]).Log(t.Context(), lv, "m")
		if out.Len() != 0 {
			t.Errorf("%s %s: Go writes %q", k[0], k[1], out.String())
		}
		out.Reset()
	}
}

// A null and a scalar fail to bind with different messages, at the key's path.
func TestDecodeLogging_bindErrors(t *testing.T) {
	for block, want := range map[string]string{
		"  loggers: ~":   "logging.loggers: cannot bind null",
		"  loggers: x":   "logging.loggers: cannot bind: expected a mapping",
		"  appenders: ~": "logging.appenders: cannot bind null",
		"  appenders: [{type: console, timeZone: ~}]": "logging.appenders.[0].timeZone: cannot bind null",
		"  appenders: [{type: console, layout: {}}]":  "logging.appenders.[0].layout: " + errLayout.Error(),
		"  appenders: [{type: CONSOLE}]":              "logging.appenders.[0]: " + errAppenderType.Error(),
	} {
		_, _, err := fromLogging(t, block)
		if err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %s", block, err, want)
		}
	}
	// logFormat: an empty or null pattern is the default one; any other is kept.
	for block, want := range map[string]string{
		"  appenders: [{type: console, logFormat: ''}]": logging.DefaultLogFormat,
		"  appenders: [{type: console, logFormat: ~}]":  logging.DefaultLogFormat,
		"  appenders: [{type: console, logFormat: x}]":  "x",
	} {
		c, _, err := fromLogging(t, block)
		if err != nil || c.Logging.Appenders[0].LogFormat != want {
			t.Errorf("%s: %v, %+v", block, err, c)
		}
	}
}

// A logFormat Go does not print as logback does is refused at its path, absent or not (the
// default always parses), in a logger object's appenders too.
func TestDecodeLogging_logFormat(t *testing.T) {
	for block, want := range map[string]string{
		"  appenders: [{type: console, logFormat: '%X %m'}]":                                   "logging.appenders.[0].logFormat: %X is not supported by Go Reaper",
		"  appenders: [{type: console}, {type: console, logFormat: '%m%'}]":                    "logging.appenders.[1].logFormat: the pattern ends inside a conversion",
		"  loggers:\n    a: {appenders: [{type: console, logFormat: '%caller'}]}":              "logging.loggers.a.appenders.[0].logFormat: %caller is not supported",
		"  appenders: [{type: console}]":                                                       "",
		"  appenders: [{type: console, timeZone: system}]":                                     "",
		"  appenders: [{type: console, timeZone: GMT+2}]":                                      "",
		"  appenders: [{type: console, timeZone: Nowhere}]":                                    "",
		"  appenders: [{type: console, logFormat: '%-6level [%d] [%t] %logger{5} - %msg %n'}]": "",
	} {
		_, _, err := fromLogging(t, block)
		switch {
		case want == "" && err != nil:
			t.Errorf("%s: %v", block, err)
		case want != "" && (err == nil || !strings.HasPrefix(err.Error(), want)):
			t.Errorf("%s: got %v, want %s", block, err, want)
		}
	}
}

// Java writes a short zone ID (PST) where %dwTimeZone is, and ZoneId.of refuses it in a %d
// option: Java Reaper fails to start with the default logFormat and timeZone PST (capture
// dw-default-pst in internal/logging/testdata/logback), so Go refuses it. Outside a %d option the
// ID is only text, and both start.
func TestDecodeLogging_logFormatShortZone(t *testing.T) {
	for block, want := range map[string]string{
		"  appenders: [{type: console, timeZone: PST}]":                                  `logging.appenders.[0].logFormat: %d time zone "PST"`,
		"  appenders: [{type: console, timeZone: EST, logFormat: '%d{HH,%dwTimeZone}'}]": `logging.appenders.[0].logFormat: %d time zone "EST"`,
		"  appenders: [{type: console, timeZone: PST, logFormat: '[%dwTimeZone] %m'}]":   "",
		"  appenders: [{type: console, timeZone: America/Los_Angeles}]":                  "",
	} {
		_, _, err := fromLogging(t, block)
		switch {
		case want == "" && err != nil:
			t.Errorf("%s: %v", block, err)
		case want != "" && (err == nil || !strings.HasPrefix(err.Error(), want)):
			t.Errorf("%s: got %v, want %s", block, err, want)
		}
	}
}

// Where logback does otherwise than a file appender's settings say (its status messages, which
// Dropwizard does not print), Go warns: testdata/rolling's fixed-cap, fixed-zero, count-0 and xz.
func TestDecodeLogging_fileWarnings(t *testing.T) {
	const base = "type: file, currentLogFilename: /c.log, "
	for _, c := range []struct {
		block, path, msg string
	}{
		{"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MiB, archivedFileCount: 25}]",
			"logging.appenders.[0].archivedFileCount", "at most 21 archives"},
		{"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MiB, archivedFileCount: 0}]",
			"logging.appenders.[0].archivedFileCount", "keeps one archive"},
		{"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.log, archivedFileCount: 0, totalSizeCap: 1MiB}]",
			"logging.appenders.[0].totalSizeCap", "no effect with archivedFileCount 0"},
		{"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.log.xz}]",
			"logging.appenders.[0].archivedLogFilenamePattern", "gzip archives named .gz"},
		{"  loggers:\n    a: {appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.log.xz}]}",
			"logging.loggers.a.appenders.[0].archivedLogFilenamePattern", "gzip archives named .gz"},
	} {
		_, warnings, err := fromLogging(t, c.block)
		if err != nil || len(warnings) != 1 || warnings[0].Var != c.path || !strings.Contains(warnings[0].Message, c.msg) {
			t.Errorf("%s: %v %v, want one warning at %s with %q", c.block, warnings, err, c.path, c.msg)
		}
	}
	for _, block := range []string{
		"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MiB, archivedFileCount: 21}]",
		"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MiB, archivedFileCount: 1}]",
		"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.log, archivedFileCount: 0}]",
		"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.log.xz, archive: false}]",
		"  appenders: [{" + base + "archivedLogFilenamePattern: /r-%d.%i.log, maxFileSize: 1MiB, archivedFileCount: 30}]",
	} {
		if _, warnings, err := fromLogging(t, block); err != nil || len(warnings) != 0 {
			t.Errorf("%s: %v %v, want no warning", block, warnings, err)
		}
	}
}

// A logger's file appender is bound without Dropwizard's validation. Java: without a pattern,
// configure fails (startup fails); maxFileSize without %i attaches an appender that never starts,
// and the logger's lines are lost. Go refuses both when it builds the handler (a deviation for
// the second).
func TestLoggerFileAppender_validatedByHandler(t *testing.T) {
	for name, msg := range map[string]string{
		"logging-logger-appender-file-nopattern":   "must have archivedLogFilenamePattern if archive is true",
		"logging-logger-appender-file-maxsize-noi": "when specifying maxFileSize, archivedLogFilenamePattern must contain %i",
	} {
		cfg, _, err := fromFile(t, filepath.Join("testdata", "yaml", name+".yml"))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_, _, err = logging.NewHandler(cfg.Logging, io.Discard, io.Discard)
		if err == nil || !strings.HasPrefix(err.Error(), "logging.loggers.a.appenders.[0]: ") || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: %v, want %q at the appender", name, err, msg)
		}
	}
}

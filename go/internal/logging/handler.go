package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Formatter turns a record into the bytes an appender writes. The record holds every attribute
// its logger carries: the With attributes, groups applied, then the record's own, in slog's
// order. logger is the record's logger name, "" for none (the root logger).
type Formatter interface {
	Format(r slog.Record, logger string) []byte
}

// Sink is where an appender's bytes go. The handler serializes the writes to each sink.
type Sink interface {
	io.WriteCloser
}

// handler routes records as logback does with the loggers and appenders of a Config. Its own
// state is the logger's: the name (from With, at the top level), the open groups and the With
// attributes at each group depth.
type handler struct {
	core   *core
	name   string
	named  bool
	groups []string
	attrs  [][]slog.Attr // attrs[i]: added at group depth i; len(attrs) == len(groups)+1
}

// core is what every handler derived from one NewHandler call shares.
type core struct {
	root       node
	loggers    map[string]*node // configured loggers by name; ROOT entries are folded into root
	routes     sync.Map         // logger name -> *route
	minLevel   slog.Level       // the lowest level any route writes; LevelOff when none writes
	formatters []Formatter
	sinks      []*sink
}

// node is one configured logger (or the root): its level, additivity and own appenders. A node
// that inherits has no level of its own (http.request made non-additive by the request log).
type node struct {
	level     slog.Level
	inherit   bool
	additive  bool
	appenders []*appender
}

// route is what a logger name resolves to: its effective level, the appenders a record of it
// reaches, and the lowest level it writes at all (LevelOff for none).
type route struct {
	level     slog.Level
	min       slog.Level
	appenders []*appender
}

// appender is one configured Appender: a threshold, a formatter (an index into
// core.formatters) and a sink.
type appender struct {
	threshold slog.Level
	format    int
	out       *sink
}

// sink serializes the writes to one Sink, so lines never interleave.
type sink struct {
	mu sync.Mutex
	w  Sink
}

func (s *sink) write(b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.w.Write(b)
	return err
}

// newHandler builds the routing handler for cfg. formatter makes the formatter of an appender;
// appenders with the same pattern and zone share one, so a record is formatted once for both. A
// formatter's error is the appender's, at its logFormat.
func newHandler(cfg Config, stdout, stderr io.Writer, formatter func(Appender) (Formatter, error)) (slog.Handler, io.Closer, error) {
	return newHandlerAt(cfg, stdout, stderr, formatter, time.Now, time.Local)
}

// newHandlerAt is newHandler with the clock and the system zone of the file appenders.
func newHandlerAt(cfg Config, stdout, stderr io.Writer, formatter func(Appender) (Formatter, error),
	clock func() time.Time, local *time.Location,
) (slog.Handler, io.Closer, error) {
	h, _, closer, err := newHandlersAt(cfg, RequestLogConfig{}, stdout, stderr, formatter, clock, local)
	return h, closer, err
}

// newHandlersAt builds the handler of cfg and the request log of rl with one builder, so that
// they share their sinks (a file written by both has one sink). On error it closes the files it
// opened.
func newHandlersAt(cfg Config, rl RequestLogConfig, stdout, stderr io.Writer, formatter func(Appender) (Formatter, error),
	clock func() time.Time, local *time.Location,
) (slog.Handler, *RequestLog, io.Closer, error) {
	b := &builder{core: &core{loggers: map[string]*node{}}, formatter: formatter, stdout: stdout, stderr: stderr,
		formats: map[formatKey]int{}, clock: clock, local: local, files: map[string]*fileEntry{}}
	h, l, err := b.build(cfg, rl)
	if err != nil {
		_ = b.core.Close()
		return nil, nil, nil, err
	}
	return h, l, b.core, nil
}

// system is zone, with time.Local (timeZone: system) read as the system zone b.local.
func (b *builder) system(zone *time.Location) *time.Location {
	if zone == time.Local {
		return b.local
	}
	return zone
}

// build builds the handler of cfg and the request log of rl (nil when rl writes nothing).
func (b *builder) build(cfg Config, rl RequestLogConfig) (slog.Handler, *RequestLog, error) {
	c := b.core
	c.root.level = cfg.Level
	var rootAppenders []*appender
	for _, l := range cfg.Loggers {
		as, err := b.appenders(l.Appenders, "logging.loggers."+l.Name+".appenders")
		if err != nil {
			return nil, nil, err
		}
		if strings.EqualFold(l.Name, "ROOT") { // logback's getLogger("ROOT") is the root logger
			c.root.level = l.Level
			rootAppenders = append(rootAppenders, as...)
			continue
		}
		c.loggers[l.Name] = &node{level: l.Level, additive: l.Additive, appenders: as}
	}
	as, err := b.appenders(cfg.Appenders, "logging.appenders")
	if err != nil {
		return nil, nil, err
	}
	c.root.appenders = append(rootAppenders, as...)
	l, err := b.requestLog(rl)
	if err != nil {
		return nil, nil, err
	}
	c.minLevel = c.resolve("").min
	for name := range c.loggers {
		c.minLevel = min(c.minLevel, c.resolve(name).min)
	}
	h := &handler{core: c, attrs: make([][]slog.Attr, 1)}
	if l != nil && rl.Type == RequestLogExternal {
		l.external = h.WithAttrs([]slog.Attr{slog.String(LoggerAttr, externalLogger)})
		l.externalDate = newAccessDate(time.UTC)
	}
	return h, l, nil
}

// requestLog builds the request log of rl, nil when it writes nothing. A logback-access or
// classic request log makes the logger http.request non-additive, keeping its level (or its
// inherited one), as their build methods do.
func (b *builder) requestLog(rl RequestLogConfig) (*RequestLog, error) {
	if !rl.enabled() {
		return nil, nil
	}
	l := &RequestLog{}
	if rl.Type == RequestLogExternal {
		return l, nil
	}
	if nd, ok := b.core.loggers[RequestLogger]; ok {
		nd.additive = false
	} else {
		b.core.loggers[RequestLogger] = &node{inherit: true}
	}
	for i, a := range rl.Appenders {
		at := "server.requestLog.appenders.[" + strconv.Itoa(i) + "]"
		var (
			s   *sink
			err error
		)
		switch a.Type {
		case "console":
			if s, err = b.consoleSink(a.Target); err != nil {
				return nil, fmt.Errorf("%s: %w", at, err)
			}
		case "file":
			if s, err = b.fileSink(a, at); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%s: unknown appender type %q", at, a.Type)
		}
		out := &accessAppender{out: s, format: accessFormat(b.system(a.TimeZone))}
		if rl.Type == RequestLogClassic {
			out.format = classicFormat(b.system(rl.TimeZone))
		}
		out.deny = make(map[string]bool, len(a.DenyURIs))
		for _, u := range a.DenyURIs {
			out.deny[u] = true
		}
		l.appenders = append(l.appenders, out)
	}
	return l, nil
}

// formatKey identifies the formatters appenders can share.
type formatKey struct{ format, zone string }

type builder struct {
	core           *core
	formatter      func(Appender) (Formatter, error)
	stdout, stderr io.Writer
	console        map[string]*sink // by target
	formats        map[formatKey]int
	clock          func() time.Time
	local          *time.Location        // the system zone, for the file names' dates
	files          map[string]*fileEntry // by file
}

// fileEntry is the sink of one file, shared by the appenders that write it.
type fileEntry struct {
	sink     *sink
	settings FileAppender
	at       string
}

// appenders builds the appenders of list, at path in the configuration.
func (b *builder) appenders(list []Appender, path string) ([]*appender, error) {
	out := make([]*appender, 0, len(list))
	for i, a := range list {
		at := path + ".[" + strconv.Itoa(i) + "]"
		var (
			s   *sink
			f   int
			err error
		)
		switch a.Type {
		case "console":
			if s, err = b.consoleSink(a.Target); err != nil {
				return nil, fmt.Errorf("%s: %w", at, err)
			}
			if f, err = b.format(a); err != nil {
				return nil, fmt.Errorf("%s.logFormat: %w", at, err)
			}
		case "file":
			// The formatter first: a bad logFormat opens no file.
			if f, err = b.format(a); err != nil {
				return nil, fmt.Errorf("%s.logFormat: %w", at, err)
			}
			if s, err = b.fileSink(a, at); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%s: unknown appender type %q", at, a.Type)
		}
		out = append(out, &appender{threshold: a.Threshold, format: f, out: s})
	}
	return out, nil
}

// format returns the index of a's formatter, made on first use.
func (b *builder) format(a Appender) (int, error) {
	k := formatKey{format: a.LogFormat}
	if a.TimeZone != nil {
		k.zone = a.TimeZone.String()
	}
	if i, ok := b.formats[k]; ok {
		return i, nil
	}
	f, err := b.formatter(a)
	if err != nil {
		return 0, err
	}
	b.core.formatters = append(b.core.formatters, f)
	b.formats[k] = len(b.core.formatters) - 1
	return b.formats[k], nil
}

// consoleSink returns the sink of a console target. Both targets share one sink when stdout and
// stderr are the same writer, so their writes are serialized together.
func (b *builder) consoleSink(target string) (*sink, error) {
	if target != "stdout" && target != "stderr" {
		return nil, fmt.Errorf("unknown console target %q", target)
	}
	if b.console == nil {
		b.console = map[string]*sink{}
		out := &sink{w: consoleSink{b.stdout}}
		b.console["stdout"] = out
		b.console["stderr"] = out
		if !sameWriter(b.stdout, b.stderr) {
			b.console["stderr"] = &sink{w: consoleSink{b.stderr}}
		}
		b.core.sinks = append(b.core.sinks, out)
		if b.console["stderr"] != out {
			b.core.sinks = append(b.core.sinks, b.console["stderr"])
		}
	}
	return b.console[target], nil
}

// fileSink returns the sink of a's file, opened on first use: appenders writing one file share
// its sink, so their writes and its rollovers are serialized. They must agree on its settings.
func (b *builder) fileSink(a Appender, at string) (*sink, error) {
	if a.File == nil {
		return nil, errors.New(at + ": a file appender without its settings")
	}
	key := filepath.Clean(javaTrim(a.File.CurrentLogFilename))
	if javaTrim(a.File.CurrentLogFilename) == "" {
		key = "pattern " + a.File.ArchivedLogFilenamePattern
	}
	if e, ok := b.files[key]; ok {
		if e.settings != *a.File {
			return nil, fmt.Errorf("%s: writes the file of %s with other settings: give each file one set of settings", at, e.at)
		}
		return e.sink, nil
	}
	report, err := b.consoleSink("stderr")
	if err != nil {
		return nil, err
	}
	fs, err := newFileSink(*a.File, b.clock, b.local, func(msg string) { _ = report.write([]byte(msg + "\n")) })
	if err != nil {
		return nil, fmt.Errorf("%s: %w", at, err)
	}
	s := &sink{w: fs}
	b.files[key] = &fileEntry{sink: s, settings: *a.File, at: at}
	b.core.sinks = append(b.core.sinks, s)
	return s, nil
}

// Close closes every sink.
func (c *core) Close() error {
	var errs []error
	for _, s := range c.sinks {
		errs = append(errs, s.w.Close())
	}
	return errors.Join(errs...)
}

// resolve returns the route of a logger name, computed once per name.
func (c *core) resolve(name string) *route {
	if r, ok := c.routes.Load(name); ok {
		return r.(*route)
	}
	r, _ := c.routes.LoadOrStore(name, c.compute(name))
	return r.(*route)
}

// compute walks name and its ancestors, as logback's hierarchy does (segments end at '.' or
// '$'; ROOT in any case is the root): the nearest configured logger gives the level, else the
// root; the appenders are each configured logger's on the way up, stopping after the first that
// is not additive, else ending with the root's.
func (c *core) compute(name string) *route {
	if strings.EqualFold(name, "ROOT") {
		name = ""
	}
	r := &route{level: c.root.level}
	leveled, additive := false, true
	for n := name; n != "" && additive; n = parent(n) {
		nd, ok := c.loggers[n]
		if !ok {
			continue
		}
		if !leveled && !nd.inherit {
			r.level, leveled = nd.level, true
		}
		r.appenders = append(r.appenders, nd.appenders...)
		additive = nd.additive
	}
	if additive {
		r.appenders = append(r.appenders, c.root.appenders...)
	}
	r.min = LevelOff
	for _, a := range r.appenders {
		r.min = min(r.min, max(r.level, a.threshold))
	}
	return r
}

// parent is the logger name above name: up to its last '.' or '$', "" (the root) for none.
func parent(name string) string {
	return name[:max(strings.LastIndexAny(name, ".$"), 0)]
}

// Enabled reports whether a record at level l can be written. Without a name from With, the
// record's own logger attribute may still pick a route: the answer is then for the lowest level
// any route writes, and Handle decides. No record is written at LevelOff or above: logback has
// no such record level.
func (h *handler) Enabled(_ context.Context, l slog.Level) bool {
	m := h.core.minLevel
	if h.named {
		m = h.core.resolve(h.name).min
	}
	return l >= m && l < LevelOff
}

// Handle writes r to every appender of its logger's route that takes its level.
func (h *handler) Handle(_ context.Context, r slog.Record) error {
	name := h.name
	if !h.named && len(h.groups) == 0 {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == LoggerAttr {
				name = a.Value.Resolve().String()
				return false
			}
			return true
		})
	}
	rt := h.core.resolve(name)
	if r.Level < rt.level || r.Level >= LevelOff {
		return nil
	}
	var (
		merged    slog.Record
		hasMerged bool
		formatted = make([][]byte, len(h.core.formatters))
		first     error
	)
	for _, a := range rt.appenders {
		if r.Level < a.threshold {
			continue
		}
		if !hasMerged {
			merged, hasMerged = h.merge(r), true
		}
		if formatted[a.format] == nil {
			formatted[a.format] = h.core.formatters[a.format].Format(merged, name)
		}
		if err := a.out.write(formatted[a.format]); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// merge returns r with the logger's attributes: the top-level With attributes, then each open
// group holding its With attributes and, innermost, r's own.
func (h *handler) merge(r slog.Record) slog.Record {
	if len(h.groups) == 0 && len(h.attrs[0]) == 0 {
		return r
	}
	inner := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		inner = append(inner, a)
		return true
	})
	for i := len(h.groups) - 1; i >= 0; i-- {
		content := append(append(make([]slog.Attr, 0, len(h.attrs[i+1])+len(inner)), h.attrs[i+1]...), inner...)
		inner = []slog.Attr{{Key: h.groups[i], Value: slog.GroupValue(content...)}}
	}
	out := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	out.AddAttrs(h.attrs[0]...)
	out.AddAttrs(inner...)
	return out
}

// WithAttrs returns the handler of the logger with attrs added at the current group depth. A
// top-level LoggerAttr names the logger; the first name stays.
func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	d := h.clone()
	depth := len(d.groups)
	d.attrs[depth] = append(d.attrs[depth], attrs...)
	if depth == 0 && !d.named {
		for _, a := range attrs {
			if a.Key == LoggerAttr {
				d.name, d.named = a.Value.Resolve().String(), true
				break
			}
		}
	}
	return d
}

// WithGroup returns the handler of the logger with the group opened.
func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	d := h.clone()
	d.groups = append(d.groups, name)
	d.attrs = append(d.attrs, nil)
	return d
}

// clone copies h's state so that the copy can grow without touching h.
func (h *handler) clone() *handler {
	d := *h
	d.groups = append([]string(nil), h.groups...)
	d.attrs = make([][]slog.Attr, len(h.attrs))
	for i, as := range h.attrs {
		d.attrs[i] = append([]slog.Attr(nil), as...)
	}
	return &d
}

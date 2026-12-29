package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Dropwizard 5.0.2's logging block: DefaultLoggingFactory (or ExternalLoggingFactory, refused),
// its loggers (a level string or a LoggerConfiguration), and the appender factories
// (AbstractAppenderFactory's fields, ConsoleAppenderFactory, FileAppenderFactory). Every field
// is supported, warned about or refused under the rule (go/docs/configuration.md lists them);
// Java's validation constraints are ported.
//
// Dropwizard binds the logger objects only when it configures logging at startup, after the
// file has loaded and passed validation, and with a mapper of its own: unknown keys are
// ignored and nothing is validated. What fails there makes Java Reaper fail to start; Go
// refuses it, so it comes after the decode errors and the violations, as in Java.

// The reasons a logging key is read and ignored.
const (
	reasonAsync  = "Go writes each record when it is logged, with no async queue"
	reasonCaller = "Go records carry no caller data"
	reasonBuffer = "Go writes each record when it is logged"
)

// refusedAppenders are the appender types Reaper's jar knows that Go does not write.
var refusedAppenders = map[string]string{
	"syslog": "a syslog appender", "tcp": "a TCP socket appender", "udp": "a UDP socket appender", "tls": "a TLS socket appender",
}

var (
	errAppenderType = errors.New("cannot bind: missing or unknown type id (console, file, syslog, tcp, tls or udp)")
	errNotMap       = errors.New("cannot bind: expected a mapping")
	errNull         = errors.New("cannot bind null")
	errLayout       = errors.New("cannot bind: no layout type is known (layout must be null)")
)

// msgStartup ends the refusal of a value Java Reaper loads and then fails to start with.
const msgStartup = "Java Reaper fails to start with it, when Dropwizard configures logging"

// decodeLogging binds the logging block into c.Logging (FromYAML only).
func decodeLogging(d *decoder, n *yamldoc.Node, c *Config) {
	if n.Kind == yamldoc.KindNull {
		return // Configuration.getLoggingFactory makes the default factory
	}
	// LoggingFactory: @JsonTypeInfo(property = "type", defaultImpl = DefaultLoggingFactory). An
	// unknown id falls back to the default; a null one leaves "type" an unknown field.
	t := n.Get("type")
	if v, _ := d.str(t); v == "external" {
		d.object(n, fields{"type": func(*yamldoc.Node) {}})
		d.refuse(t.Path, "is external: Dropwizard would leave logging to logback's own configuration files, which Go "+
			"Reaper does not read. Remove the key, or set it to default.")
		return
	}
	if d.err != nil {
		return
	}
	l := &c.Logging
	fs := fields{
		"level": func(v *yamldoc.Node) {
			if v.Kind == yamldoc.KindNull {
				d.violate(v.Path, "must not be null")
				return
			}
			l.Level, _ = d.level(v)
		},
		"loggers": func(v *yamldoc.Node) {
			if v.Kind != yamldoc.KindMapping {
				d.fail(&yamldoc.PathError{Path: v.Path, Err: notMap(v)})
				return
			}
			l.Loggers = nil
			for _, e := range v.Entries() {
				if lc, ok := decodeLogger(d, e.Key, e.Node); ok {
					l.Loggers = append(l.Loggers, lc)
				}
			}
		},
		"appenders": func(v *yamldoc.Node) { l.Appenders = decodeAppenders(d, v) },
	}
	if t == nil || !t.IsAbsent() {
		fs["type"] = func(*yamldoc.Node) {}
	}
	d.object(n, fs)
}

func notMap(v *yamldoc.Node) error {
	if v.Kind == yamldoc.KindNull {
		return errNull
	}
	return errNotMap
}

// level reads a level as DefaultLoggingFactory.toLevel does; null is INFO.
func (d *decoder) level(n *yamldoc.Node) (slog.Level, bool) {
	s, ok, err := n.Level()
	d.fail(err)
	if !ok {
		return slog.LevelInfo, false
	}
	lv, _ := logging.ParseLevel(s) // Level returns logback names only
	return lv, true
}

// decodeLogger binds one loggers entry: a string or a boolean is a level; an object is a
// LoggerConfiguration, bound leniently; anything else fails at startup.
func decodeLogger(d *decoder, name string, n *yamldoc.Node) (logging.LoggerConfig, bool) {
	lc := logging.LoggerConfig{Name: name, Level: slog.LevelInfo, Additive: true}
	switch {
	case n.Textual():
		lc.Level, _ = d.level(n)
		return lc, true
	case n.Kind != yamldoc.KindMapping:
		d.refuse(n.Path, "is neither a level nor a logger object: "+msgStartup+" (Unsupported format of logger).")
		return lc, false
	}
	sub := &decoder{lenient: true}
	sub.object(n, fields{
		"level":     func(v *yamldoc.Node) { lc.Level, _ = sub.level(v) },
		"additive":  sub.primBool(&lc.Additive),
		"appenders": func(v *yamldoc.Node) { lc.Appenders = decodeAppenders(sub, v) },
	})
	if sub.err != nil {
		var pe *yamldoc.PathError
		path := n.Path
		if errors.As(sub.err, &pe) {
			path = pe.Path
		}
		d.refuse(path, "cannot be read as a logger setting: "+msgStartup+" (Wrong format of logger).")
		return lc, false
	}
	d.warnings = append(d.warnings, sub.warnings...)
	if sub.refusal != nil {
		var se *StartupError
		errors.As(sub.refusal, &se)
		d.refuse(se.Var, se.Message)
	}
	return lc, true
}

// decodeAppenders binds a @Valid @NotNull List<AppenderFactory>; the setter copies the list, so
// null fails binding. A null item binds, and fails at startup.
func decodeAppenders(d *decoder, n *yamldoc.Node) []logging.Appender {
	switch n.Kind {
	case yamldoc.KindNull:
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNull})
		return nil
	case yamldoc.KindSequence:
	default:
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNotList})
		return nil
	}
	out := []logging.Appender{}
	for _, item := range n.Items() {
		if item.Kind == yamldoc.KindNull {
			d.refuse(item.Path, "is null: "+msgStartup+" (NullPointerException). Remove the item.")
			continue
		}
		if a, ok := decodeAppender(d, item); ok {
			out = append(out, a)
		}
	}
	return out
}

// decodeAppender binds one AppenderFactory: @JsonTypeInfo(property = "type") with no default,
// so a missing, null or unknown type fails at the item. Types other than console and file are
// refused before their fields are bound (both refuse the file).
func decodeAppender(d *decoder, n *yamldoc.Node) (logging.Appender, bool) {
	return decodeAppenderOf(d, n, "")
}

// decodeAppenderOf is decodeAppender for the logging block (requestLog "") or for a request log
// of that type (logging.RequestLogAccess or RequestLogClassic), whose appenders print access
// lines: their logFormat is not a logback-classic pattern, they may have uri filters, and their
// threshold does nothing (requestLogAppender).
func decodeAppenderOf(d *decoder, n *yamldoc.Node, requestLog string) (logging.Appender, bool) {
	a := logging.Appender{Threshold: logging.LevelAll, LogFormat: logging.DefaultLogFormat, TimeZone: time.UTC}
	if n.Kind == yamldoc.KindMapping {
		if t := n.Get("type"); !t.IsAbsent() {
			a.Type, _ = d.str(t)
		}
	}
	if d.err != nil {
		return a, false
	}
	if what, ok := refusedAppenders[a.Type]; ok {
		d.refuse(n.Path, "is "+what+", which Go Reaper does not write. Use a console or file appender.")
		return a, false
	}
	if a.Type != "console" && a.Type != "file" {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errAppenderType})
		return a, false
	}
	fs := appenderFields(d, &a)
	if requestLog != "" {
		fs["filterFactories"] = d.uriFilters(&a, requestLog)
	}
	zoneID := ""
	setZone := fs["timeZone"]
	fs["timeZone"] = func(v *yamldoc.Node) {
		setZone(v)
		zoneID, _, _ = v.Str() // a value that is no string fails the decode first
	}
	var check func()
	if a.Type == "console" {
		a.Target = "stdout"
		fs["target"] = func(v *yamldoc.Node) {
			if v.Kind == yamldoc.KindNull {
				d.violate(v.Path, "must not be null")
				if d.lenient {
					d.refuse(v.Path, "is null: "+msgStartup+" (NullPointerException). Remove the key.")
				}
				return
			}
			if i, ok := d.enum(v, []string{"STDOUT", "STDERR"}, nil); ok {
				a.Target = []string{"stdout", "stderr"}[i]
			}
		}
	} else {
		a.File = &logging.FileAppender{Archive: true, ArchivedFileCount: 5}
		check = fileFields(d, a.File, fs)
	}
	d.object(n, fs)
	if d.err == nil && check != nil && !d.lenient {
		check()
	}
	if d.err == nil && a.File != nil {
		fileWarnings(d, n.Path, a.File)
	}
	if d.err == nil && requestLog != "" {
		requestLogAppender(d, n, &a, requestLog, zoneID)
	} else if d.err == nil {
		checkLogFormat(d, n.Path, a, zoneID)
	}
	return a, d.err == nil
}

// requestLogAppender checks what a request log appender holds beyond AbstractAppenderFactory's
// shape. A custom logFormat is refused for logback-access (spec: Go prints Dropwizard's line
// only); classic's layout ignores it, as it ignores the zone. The threshold does nothing
// (NullLevelFilterFactory). A short zone ID fails logback-access's %t (ZoneId.of), and Java
// fails to start (access-pst capture).
func requestLogAppender(d *decoder, n *yamldoc.Node, a *logging.Appender, requestLog, zoneID string) {
	custom := a.LogFormat != logging.DefaultLogFormat
	a.LogFormat = ""
	if a.Threshold != logging.LevelAll {
		d.warn(n.Path+".threshold", "the request log has no levels; Java ignores it too")
	}
	if requestLog == logging.RequestLogClassic {
		if custom {
			d.warn(n.Path+".logFormat", "the classic request log writes Jetty's line as it is; Java ignores it too")
		}
		return
	}
	if custom {
		d.refuse(n.Path+".logFormat", "is set: Go Reaper writes the request log in Dropwizard's format only. Remove the key.")
	}
	if _, short := javaShortZones[zoneID]; short {
		d.refuse(n.Path+".timeZone", "is the short zone ID "+zoneID+": Java Reaper fails to start with it in a request log "+
			"appender (ZoneId.of). Use a region ID such as "+javaShortZones[zoneID]+".")
	}
}

// uriFilters binds a request log appender's filters: uri filters (UriFilterFactory), whose
// uris the appender does not write. A classic request log's appenders get logging events, which
// a uri filter fails on (a ClassCastException logback swallows): Java writes no line through
// them, and Go refuses them.
func (d *decoder) uriFilters(a *logging.Appender, requestLog string) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if n.Kind == yamldoc.KindNull { // the setter copies the list
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errNull})
			return
		}
		d.check(n, filterShape)
		if d.err != nil || len(n.Items()) == 0 {
			return
		}
		if requestLog == logging.RequestLogClassic {
			d.refuse(n.Path, "is set on a classic request log: Java writes no line through a uri filter there (it fails "+
				"on every request). Remove the key, or use type: logback-access.")
			return
		}
		for _, f := range n.Items() {
			u := f.Get("uris")
			if u == nil { // absent: the empty set
				continue
			}
			if u.Kind == yamldoc.KindNull {
				d.refuse(u.Path, "is null: Java writes no line through this appender (a NullPointerException on every "+
					"request). Remove the key, or list the URIs.")
				return
			}
			uris, _ := d.list(u)
			a.DenyURIs = append(a.DenyURIs, uris...)
		}
	}
}

// checkLogFormat refuses a logFormat that Go Reaper does not print as logback does, at its path
// (absent, it is the default, which always parses). Logback builds the layout when Dropwizard
// configures logging, for an appender of a logger object too. Go holds a short zone ID (PST) as
// its target zone, but Java writes the short ID where %dwTimeZone is, and ZoneId.of refuses it in
// a %d option: the check replaces it as Java does, so that Go refuses what Java fails to start
// with.
func checkLogFormat(d *decoder, path string, a logging.Appender, zoneID string) {
	pattern := a.LogFormat
	if _, short := javaShortZones[zoneID]; short {
		pattern = strings.ReplaceAll(pattern, "%dwTimeZone", zoneID)
	}
	if _, err := logging.ParsePattern(pattern, a.TimeZone); err != nil {
		d.refuse(path+".logFormat", err.Error())
	}
}

// appenderFields are AbstractAppenderFactory's properties.
func appenderFields(d *decoder, a *logging.Appender) fields {
	return fields{
		"type": func(*yamldoc.Node) {},
		// setThreshold(String) is toLevel: null is INFO, so @NotNull never fails.
		"threshold": func(v *yamldoc.Node) { a.Threshold, _ = d.level(v) },
		// buildLayout keeps the default pattern for a null or empty logFormat.
		"logFormat": func(v *yamldoc.Node) {
			a.LogFormat = logging.DefaultLogFormat
			if s, _ := d.str(v); s != "" {
				a.LogFormat = s
			}
		},
		// No DiscoverableLayoutFactory is registered in Reaper's jar: only null binds.
		"layout": func(v *yamldoc.Node) {
			if v.Kind != yamldoc.KindNull {
				d.fail(&yamldoc.PathError{Path: v.Path, Err: errLayout})
			}
		},
		"timeZone": func(v *yamldoc.Node) {
			if v.Kind == yamldoc.KindNull { // TimeZone.getTimeZone(null)
				d.fail(&yamldoc.PathError{Path: v.Path, Err: errNull})
				return
			}
			if s, ok := d.str(v); ok {
				a.TimeZone = javaTimeZone(s)
			}
		},
		"queueSize":           d.warned(reasonAsync, d.primMin(nil, 1)),
		"discardingThreshold": d.warned(reasonAsync, d.shaped(&shape{read: "int"})),
		"messageRate":         d.messageRate(),
		"includeCallerData":   d.warned(reasonCaller, d.shaped(&shape{read: "bool"})),
		"filterFactories":     d.filterFactories(),
		"neverBlock":          d.warned(reasonAsync, d.shaped(&shape{read: "bool"})),
	}
}

// messageRate binds the @MinDuration(0, exclusive) @MaxDuration(1 minute) rate limit. Logback's
// throttling wrapper drops the records over the rate, which Go does not do: a non-null value is
// refused.
func (d *decoder) messageRate() func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		v, ok, err := n.DWDuration()
		d.fail(err)
		if !ok {
			return
		}
		switch {
		case v <= 0:
			d.violate(n.Path, "must be greater than 0 SECONDS")
		case v > time.Minute:
			d.violate(n.Path, "must be less than or equal to 1 MINUTES")
		}
		d.refuse(n.Path, "is set: logback would drop the records over this rate, which Go Reaper does not do. Remove the key.")
	}
}

// filterShape is a List<FilterFactory>; Reaper's jar registers only the request log's uri
// filter. Its uris are @NotNull, but nothing validates them (filterFactories is not @Valid): a
// null fails on every record instead (uriFilters).
var filterShape = &shape{read: "seq", elem: &shape{read: "poly", types: map[string]*shape{
	"uri": {read: "object", fields: map[string]*shape{"type": {read: "str"}, "uris": {read: "list"}}},
}}}

// filterFactories binds the appender's filters. A filter drops records, which Go does not do: a
// non-empty list is refused.
func (d *decoder) filterFactories() func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if n.Kind == yamldoc.KindNull { // the setter copies the list
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errNull})
			return
		}
		d.check(n, filterShape)
		if d.err == nil && len(n.Items()) > 0 {
			d.refuse(n.Path, "is set: filters would drop records, which Go Reaper does not do. Remove the key.")
		}
	}
}

// fileFields adds FileAppenderFactory's properties to fs, and returns its validation methods.
func fileFields(d *decoder, f *logging.FileAppender, fs fields) func() {
	var hasName, hasPattern, hasMax, hasCap bool
	size := func(dst *int64, has *bool) func(*yamldoc.Node) {
		return func(n *yamldoc.Node) {
			v, ok, err := n.DataSize()
			d.fail(err)
			*dst, *has = v, ok
		}
	}
	fs["currentLogFilename"] = func(n *yamldoc.Node) { f.CurrentLogFilename, hasName = d.str(n) }
	fs["archive"] = d.primBool(&f.Archive)
	fs["archivedLogFilenamePattern"] = func(n *yamldoc.Node) { f.ArchivedLogFilenamePattern, hasPattern = d.str(n) }
	fs["archivedFileCount"] = d.primMin(&f.ArchivedFileCount, 0)
	fs["maxFileSize"] = size(&f.MaxFileSize, &hasMax)
	fs["totalSizeCap"] = size(&f.TotalSizeCap, &hasCap)
	fs["bufferSize"] = d.warned(reasonBuffer, func(n *yamldoc.Node) {
		v, ok, err := n.DataSize()
		d.fail(err)
		switch {
		case err != nil:
		case !ok: // @MinDataSize passes null; the appender's build dereferences it
			d.refuse(n.Path, "is null: "+msgStartup+" (NullPointerException). Remove the key.")
		case v < 1:
			d.violate(n.Path, "must be greater than or equal to 1 BYTES")
		}
	})
	fs["immediateFlush"] = d.warned(reasonBuffer, d.shaped(&shape{read: "bool"}))
	// FileAppenderFactory's @ValidationMethods (messages without a path). CFG-13 writes the files
	// these settings describe.
	return func() {
		pattern := f.ArchivedLogFilenamePattern
		if f.Archive && hasCap && hasMax && !strings.Contains(pattern, "%d") {
			d.violate("", "totalSizeCap has no effect when using maxFileSize and an archivedLogFilenamePattern without %d, "+
				"as archivedFileCount implicitly controls the total size cap")
		}
		if f.Archive && !hasPattern {
			d.violate("", "must have archivedLogFilenamePattern if archive is true")
		}
		if f.Archive && hasMax && !(hasPattern && strings.Contains(pattern, "%i")) {
			d.violate("", "when specifying maxFileSize, archivedLogFilenamePattern must contain %i")
		}
		if f.Archive && hasPattern && strings.Contains(pattern, "%i") && !hasMax {
			d.violate("", "when archivedLogFilenamePattern contains %i, maxFileSize must be specified")
		}
		if !f.Archive && !hasName {
			d.violate("", "currentLogFilename can only be null when archiving is enabled")
		}
	}
}

// fileWarnings warns where logback (and Go) do otherwise than a file appender's settings say,
// as logback's status messages, which Dropwizard does not print, would.
func fileWarnings(d *decoder, path string, f *logging.FileAppender) {
	if !f.Archive {
		return
	}
	pattern := f.ArchivedLogFilenamePattern
	fixed := f.MaxFileSize > 0 && !strings.Contains(pattern, "%d")
	switch {
	case fixed && f.ArchivedFileCount > 21:
		d.warnings = append(d.warnings, Warning{Var: path + ".archivedFileCount", Message: fmt.Sprintf(
			"%s.archivedFileCount is %d: a fixed window (maxFileSize without %%d) keeps at most 21 archives in logback, and in Go Reaper", path, f.ArchivedFileCount)})
	case fixed && f.ArchivedFileCount < 1:
		d.warnings = append(d.warnings, Warning{Var: path + ".archivedFileCount", Message: path +
			".archivedFileCount is 0: a fixed window (maxFileSize without %d) keeps one archive in logback, and in Go Reaper"})
	case !fixed && f.ArchivedFileCount == 0 && f.TotalSizeCap > 0:
		d.warnings = append(d.warnings, Warning{Var: path + ".totalSizeCap", Message: path +
			".totalSizeCap has no effect with archivedFileCount 0 (every archive is kept), in logback and in Go Reaper"})
	}
	if strings.HasSuffix(pattern, ".xz") {
		d.warnings = append(d.warnings, Warning{Var: path + ".archivedLogFilenamePattern", Message: path +
			".archivedLogFilenamePattern ends with .xz: Reaper's jar has no XZ library, so logback writes gzip archives named .gz instead, and so does Go Reaper"})
	}
}

// javaShortZones are java.time.ZoneId.SHORT_IDS (Java 17) but EST, MST and HST, which are zones
// of their own: TimeZone.getTimeZone gives each the rules of its target.
var javaShortZones = map[string]string{
	"ACT": "Australia/Darwin", "AET": "Australia/Sydney", "AGT": "America/Argentina/Buenos_Aires", "ART": "Africa/Cairo",
	"AST": "America/Anchorage", "BET": "America/Sao_Paulo", "BST": "Asia/Dhaka", "CAT": "Africa/Harare",
	"CNT": "America/St_Johns", "CST": "America/Chicago", "CTT": "Asia/Shanghai", "EAT": "Africa/Addis_Ababa",
	"ECT": "Europe/Paris", "IET": "America/Indiana/Indianapolis", "IST": "Asia/Kolkata", "JST": "Asia/Tokyo",
	"MIT": "Pacific/Apia", "NET": "Asia/Yerevan", "NST": "Pacific/Auckland", "PLT": "Asia/Karachi",
	"PNT": "America/Phoenix", "PRT": "America/Puerto_Rico", "PST": "America/Los_Angeles", "SST": "Pacific/Guadalcanal",
	"VST": "Asia/Ho_Chi_Minh",
}

// javaTimeZone is AbstractAppenderFactory.setTimeZone(String): "system" (any case) is the
// machine's zone; otherwise java.util.TimeZone.getTimeZone, which reads a zone ID (case
// matters), a short ID, or a custom GMT±h[h][[:]mm] offset, and gives GMT for anything else.
func javaTimeZone(id string) *time.Location {
	if strings.EqualFold(id, "system") {
		return logging.SystemZone
	}
	if target, ok := javaShortZones[id]; ok {
		id = target
	}
	if loc, ok := customGMT(id); ok {
		return loc
	}
	// Zone IDs start each part with a capital letter (Europe/Paris, Etc/UTC, EST5EDT); checking
	// it keeps a case-insensitive disk from loading europe/paris, which Java does not know.
	if id != "" && id != "Local" && !strings.Contains(id, "..") && capitalized(id) {
		if loc, err := time.LoadLocation(id); err == nil {
			return loc
		}
	}
	return time.FixedZone("GMT", 0)
}

func capitalized(id string) bool {
	for part := range strings.SplitSeq(id, "/") {
		if part == "" || part[0] < 'A' || part[0] > 'Z' {
			return false
		}
	}
	return true
}

// customGMT is java.util.TimeZone.parseCustomTimeZone (Java 17): GMT, a sign, then digits with
// at most one ':'. Without one, up to two digits are hours and more are hhmm; with one, up to two
// digits of hours (none is 0) and exactly two of minutes. Hours are up to 23, minutes up to 59.
// Its ID is GMT±hh:mm.
func customGMT(id string) (*time.Location, bool) {
	rest, ok := strings.CutPrefix(id, "GMT")
	if !ok || len(rest) < 2 || (rest[0] != '+' && rest[0] != '-') {
		return nil, false
	}
	hours, num, delims, n := 0, 0, 0, 0
	for _, c := range rest[1:] {
		switch {
		case c == ':':
			if delims > 0 || n > 2 {
				return nil, false
			}
			hours, num, n = num, 0, 0
			delims++
		case c < '0' || c > '9':
			return nil, false
		default:
			num = num*10 + int(c-'0')
			n++
		}
	}
	switch {
	case delims == 0 && n <= 2:
		hours, num = num, 0
	case delims == 0:
		hours, num = num/100, num%100
	case n != 2:
		return nil, false
	}
	if hours > 23 || num > 59 {
		return nil, false
	}
	offset := (hours*60 + num) * 60
	if rest[0] == '-' {
		offset = -offset
	}
	return time.FixedZone("GMT"+rest[:1]+twoDigits(hours)+":"+twoDigits(num), offset), true
}

func twoDigits(n int) string {
	if n < 10 {
		return "0" + strconv.Itoa(n)
	}
	return strconv.Itoa(n)
}

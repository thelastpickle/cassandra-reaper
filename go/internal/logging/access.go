package logging

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// Dropwizard 5.0.2's request log (server.requestLog): the RequestLogFactory types. The lines
// were captured from Java Reaper (internal/api/testdata/requestlog):
//   - logback-access (the default, LogbackAccessRequestLogFactory): LogbackAccessRequestLayout's
//     pattern, in each appender's zone;
//   - classic (LogbackClassicRequestLogFactory): Jetty's CustomRequestLog with ClassicLogFormat,
//     in the factory's zone, written as is by each appender (its layout and zone do not apply);
//   - external (ExternalRequestLogFactory): the classic line in UTC, at INFO, on Jetty's logger
//     org.eclipse.jetty.server.RequestLog, through the logging block's appenders.
//
// An appender's threshold does not apply (Dropwizard's NullLevelFilterFactory).

// Request log types: RequestLogConfig.Type.
const (
	RequestLogAccess   = "logback-access"
	RequestLogClassic  = "classic"
	RequestLogExternal = "external"
)

// RequestLogger is the logger name Dropwizard's request log takes: when a logback-access or
// classic request log is on, it is not additive (their build methods set it), so records of it
// reach only its own appenders.
const RequestLogger = "http.request"

// externalLogger is Jetty's Slf4jRequestLogWriter's logger, the external request log's.
const externalLogger = "org.eclipse.jetty.server.RequestLog"

// RequestLogConfig is server.requestLog. The zero value is no request log (env mode, and
// appenders: [] or an external log with enabled: false in a file).
type RequestLogConfig struct {
	Type      string         // RequestLogAccess, RequestLogClassic, RequestLogExternal; "" is none
	TimeZone  *time.Location // classic: the factory's timeZone; nil is UTC
	Appenders []Appender     // logback-access and classic: console and file (LogFormat unused)
}

// enabled reports whether c writes anything, as RequestLogFactory.isEnabled.
func (c RequestLogConfig) enabled() bool {
	switch c.Type {
	case RequestLogExternal:
		return true
	case RequestLogAccess, RequestLogClassic:
		return len(c.Appenders) > 0
	}
	return false
}

// AccessEvent is one answered request, what the request log prints of it.
type AccessEvent struct {
	Start      time.Time // when the request came in
	End        time.Time // when it was answered
	RemoteAddr string    // http.Request.RemoteAddr: host:port
	Method     string
	Path       string // as sent, still escaped, without the query
	Query      string // as sent, without the '?'
	HasQuery   bool   // the target had a '?' (an empty query still prints it)
	Protocol   string // "HTTP/1.1"
	Status     int
	Bytes      int64       // body bytes written
	User       string      // the authenticated user, "" for none (classic prints it)
	Header     http.Header // the request's headers
}

// RequestLog writes the request log's lines. A nil *RequestLog writes nothing.
type RequestLog struct {
	appenders    []*accessAppender
	external     slog.Handler // external: the logging handler, named after Jetty's logger
	externalDate *dateFormat  // external: UTC (ClassicLogFormat.pattern())
}

// accessAppender is one request log appender: its line format, its uri filters, its sink.
type accessAppender struct {
	format func(b []byte, e *AccessEvent) []byte
	deny   map[string]bool
	out    *sink
}

// Log writes e's line to every appender whose uri filters keep it; ctx is the request's (the
// external log's record is handled with it). A write error is dropped, as logback reports it to
// its status only.
func (l *RequestLog) Log(ctx context.Context, e AccessEvent) {
	if l == nil {
		return
	}
	if l.external != nil {
		if l.external.Enabled(ctx, slog.LevelInfo) {
			line := classicLine(nil, &e, l.externalDate)
			r := slog.NewRecord(e.End, slog.LevelInfo, string(line), 0)
			_ = l.external.Handle(ctx, r)
		}
		return
	}
	for _, a := range l.appenders {
		if !a.deny[e.Path] {
			_ = a.out.write(a.format(nil, &e))
		}
	}
}

// accessDatePattern is the date of both formats: logback-access's %t{dd/MMM/yyyy:HH:mm:ss Z,<zone>},
// Jetty's %{dd/MMM/yyyy:HH:mm:ss Z|<zone>}t.
const accessDatePattern = "dd/MMM/yyyy:HH:mm:ss Z"

// newAccessDate is the date format of the access lines in zone.
func newAccessDate(zone *time.Location) *dateFormat {
	if zone == nil {
		zone = time.UTC
	}
	f, err := newDateFormat([]string{accessDatePattern}, systemZone{loc: zone})
	if err != nil {
		panic(err) // a constant pattern
	}
	return f
}

// accessFormat is LogbackAccessRequestLayout's line in zone:
// %h %l %u [%t{dd/MMM/yyyy:HH:mm:ss Z,<zone>}] "%r" %s %b "%i{Referer}" "%i{User-Agent}" %D.
// %u is always "-": Java's logback-access never sees Reaper's authenticated user.
func accessFormat(zone *time.Location) func([]byte, *AccessEvent) []byte {
	date := newAccessDate(zone)
	return func(b []byte, e *AccessEvent) []byte {
		b = append(b, clientHost(e.RemoteAddr)...)
		b = append(b, " - - ["...)
		b = date.format(b, e.End)
		b = append(b, `] "`...)
		b = append(b, e.Method...)
		b = append(b, ' ')
		b = append(b, e.Path...)
		if e.HasQuery {
			b = append(b, '?')
			b = append(b, e.Query...)
		}
		b = append(b, ' ')
		b = append(b, e.Protocol...)
		b = append(b, `" `...)
		b = strconv.AppendInt(b, int64(e.Status), 10)
		b = append(b, ' ')
		b = strconv.AppendInt(b, e.Bytes, 10)
		b = append(b, ` "`...)
		b = append(b, accessHeader(e.Header, "Referer")...)
		b = append(b, `" "`...)
		b = append(b, accessHeader(e.Header, "User-Agent")...)
		b = append(b, `" `...)
		b = strconv.AppendInt(b, e.End.UnixMilli()-e.Start.UnixMilli(), 10)
		return append(b, '\n')
	}
}

// accessHeader is logback-access's %i{name}: the values joined with ',', "-" for none.
func accessHeader(h http.Header, name string) string {
	vs := h.Values(name)
	if len(vs) == 0 {
		return "-"
	}
	return strings.Join(vs, ",")
}

// classicFormat is the classic line in zone, ended by the line separator of
// LogbackClassicRequestLogFactory's layout.
func classicFormat(zone *time.Location) func([]byte, *AccessEvent) []byte {
	date := newAccessDate(zone)
	return func(b []byte, e *AccessEvent) []byte {
		return append(classicLine(b, e, date), '\n')
	}
}

// classicLine is Jetty's CustomRequestLog line for ClassicLogFormat.pattern:
// %{client}a - %u %{dd/MMM/yyyy:HH:mm:ss Z|<zone>}t "%m %U %H" %s %O "%{Referer}i" "%{User-Agent}i" %{ms}T.
// %t is when the request came in; %U is the path without the query; a header is its first value.
func classicLine(b []byte, e *AccessEvent, date *dateFormat) []byte {
	b = jettyAppend(b, clientHost(e.RemoteAddr), false)
	b = append(b, " - "...)
	b = jettyAppend(b, e.User, false)
	b = append(b, " ["...)
	b = date.format(b, e.Start)
	b = append(b, `] "`...)
	b = jettyAppend(b, e.Method, true)
	b = append(b, ' ')
	b = jettyAppend(b, e.Path, true)
	b = append(b, ' ')
	b = jettyAppend(b, e.Protocol, true)
	b = append(b, `" `...)
	b = strconv.AppendInt(b, int64(e.Status), 10)
	b = append(b, ' ')
	b = strconv.AppendInt(b, e.Bytes, 10)
	b = append(b, ` "`...)
	b = jettyAppend(b, e.Header.Get("Referer"), true)
	b = append(b, `" "`...)
	b = jettyAppend(b, e.Header.Get("User-Agent"), true)
	b = append(b, `" `...)
	return strconv.AppendInt(b, int64(e.End.Sub(e.Start)/time.Millisecond), 10)
}

// jettyAppend is CustomRequestLog.append: inside quotes, nothing for an empty value; outside,
// "-". A value holding '"', '\' or ',' has '"' and '\' escaped, and is quoted when outside.
func jettyAppend(b []byte, s string, quoted bool) []byte {
	if s == "" {
		if !quoted {
			b = append(b, '-')
		}
		return b
	}
	if !strings.ContainsAny(s, "\\\",") {
		return append(b, s...)
	}
	if !quoted {
		b = append(b, '"')
	}
	for i := range len(s) {
		if s[i] == '"' || s[i] == '\\' {
			b = append(b, '\\')
		}
		b = append(b, s[i])
	}
	if !quoted {
		b = append(b, '"')
	}
	return b
}

// clientHost is the client address as Jetty prints it (Request.getRemoteAddr): an IPv4
// address as is (an IPv4-mapped one too, as InetAddress makes it), IPv6 in full in brackets
// (Inet6Address.getHostAddress, HostPort.normalizeHost). An address that is no IP is printed as
// it is.
func clientHost(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	ip = ip.Unmap()
	if ip.Is4() {
		return ip.String()
	}
	a := ip.As16()
	var b strings.Builder
	b.WriteByte('[')
	for i := range 8 {
		if i > 0 {
			b.WriteByte(':')
		}
		b.WriteString(strconv.FormatUint(uint64(a[2*i])<<8|uint64(a[2*i+1]), 16))
	}
	if z := ip.Zone(); z != "" {
		b.WriteString("%" + z)
	}
	b.WriteByte(']')
	return b.String()
}

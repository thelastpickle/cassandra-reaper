package config

import (
	"cmp"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// Dropwizard 5.0.2's server block: DefaultServerFactory with AbstractServerFactory's fields,
// HttpConnectorFactory and HttpsConnectorFactory in the connector lists, GzipHandlerFactory, and
// the RequestLogFactory types. Every field is supported, warned about or refused under the rule
// (go/docs/configuration.md lists them); Java's validation constraints are ported.

// The reasons a server key is read and ignored.
const (
	reasonJetty     = "Go has no Jetty thread pools"
	reasonJettyHTTP = "Go's HTTP server has no Jetty connector settings"
	reasonNofile    = "Go Reaper does not change its open file limits"
	reasonGzip      = "Go Reaper does not compress responses"
	reasonMetrics   = "Go Reaper has no Jetty or Jersey request metrics"
	reasonMappers   = "Go Reaper has its own error responses"
	reasonForwarded = "Go Reaper does not read X-Forwarded headers"
)

// Dropwizard's defaults.
const (
	defaultGracePeriod = 30 * time.Second // AbstractServerFactory.shutdownGracePeriod
	defaultAppPort     = 8080             // HttpConnectorFactory.port, and .application()
	defaultAdminPort   = 8081             // HttpConnectorFactory.admin()
	loopback           = "127.0.0.1"      // what Jetty binds for bindHost ""
)

// defaultAllowedMethods is AllowedMethodsFilter.DEFAULT_ALLOWED_METHODS.
var defaultAllowedMethods = []string{"DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"}

// responseMeteredLevels are com.codahale.metrics.annotation.ResponseMeteredLevel's constants.
var responseMeteredLevels = []string{"COARSE", "DETAILED", "ALL"}

func defaultServerConnectors(s *Server) {
	s.ApplicationConnectors = []Connector{{Type: "http", Port: defaultAppPort}}
	s.AdminConnectors = []Connector{{Type: "http", Port: defaultAdminPort}}
	s.ShutdownGracePeriod = defaultGracePeriod
}

// msgURLPaths ends the refusal of the keys that move Reaper's URLs.
const msgURLPaths = "changes URL paths, which Go Reaper serves at Dropwizard's defaults"

// decodeServer binds the server block into c.Server (FromYAML only).
func decodeServer(d *decoder, n *yamldoc.Node, c *Config) {
	if n.Kind == yamldoc.KindNull {
		d.violate(n.Path, "must not be null")
		return
	}
	// ServerFactory: @JsonTypeInfo(property = "type", defaultImpl = DefaultServerFactory). An
	// unknown id falls back to the default; a null one leaves "type" an unknown field.
	t := n.Get("type")
	if v, _ := d.str(t); v == "simple" {
		decodeSimpleServer(d, n)
		return
	}
	if d.err != nil {
		return
	}
	s := &c.Server
	a := &abstractServer{maxThreads: 1024, minThreads: 8}
	fs := a.fields(d)
	if t == nil || !t.IsAbsent() {
		fs["type"] = func(*yamldoc.Node) {}
	}
	fs["applicationConnectors"] = func(v *yamldoc.Node) { s.ApplicationConnectors = decodeConnectors(d, v) }
	fs["adminConnectors"] = func(v *yamldoc.Node) { s.AdminConnectors = decodeConnectors(d, v) }
	fs["shutdownGracePeriod"] = func(v *yamldoc.Node) {
		g, ok, err := v.DWDuration()
		d.fail(err)
		switch {
		case ok:
			s.ShutdownGracePeriod = g
		case err == nil: // null: Jetty's setStopTimeout(null.toMilliseconds()) at startup
			d.refuse(v.Path, "is null: Java Reaper fails to start with it (NullPointerException). Set a duration such as 30s.")
		}
	}
	fs["adminMaxThreads"] = d.warned(reasonJetty, d.primMin(nil, 4))
	fs["adminMinThreads"] = d.warned(reasonJetty, d.primMin(nil, 1))
	fs["enableAdminVirtualThreads"] = d.warned(reasonJetty, d.shaped(&shape{read: "bool"}))
	fs["applicationContextPath"] = d.contextPath()
	fs["adminContextPath"] = d.contextPath()
	d.object(n, fs)
	a.check(d)
}

// decodeSimpleServer binds SimpleServerFactory for its shape, then refuses it.
func decodeSimpleServer(d *decoder, n *yamldoc.Node) {
	a := &abstractServer{maxThreads: 1024, minThreads: 8}
	fs := a.fields(d)
	fs["type"] = func(*yamldoc.Node) {}
	fs["connector"] = func(v *yamldoc.Node) {
		if v.Kind == yamldoc.KindNull {
			d.violate(v.Path, "must not be null")
			return
		}
		decodeConnector(d, v)
	}
	fs["applicationContextPath"] = d.shaped(&shape{read: "str"})
	fs["adminContextPath"] = d.shaped(&shape{read: "str"})
	d.object(n, fs)
	a.check(d)
	d.refuse(joinPath(n.Path, "type"), "is simple: Dropwizard's simple server "+msgURLPaths+" (one connector, with the application "+
		"under /application and the admin pages under /admin). Remove the key or set it to default.")
}

// abstractServer holds what AbstractServerFactory's own validation method reads.
type abstractServer struct{ maxThreads, minThreads int }

// check is AbstractServerFactory.isThreadPoolSizedCorrectly.
func (a *abstractServer) check(d *decoder) {
	if d.err == nil && a.minThreads > a.maxThreads {
		d.violate("", "must have a smaller minThreads than maxThreads")
	}
}

// fields are AbstractServerFactory's properties.
func (a *abstractServer) fields(d *decoder) fields {
	return fields{
		"requestLog":           func(v *yamldoc.Node) { decodeRequestLog(d, v) },
		"gzip":                 d.warned(reasonGzip, d.shaped(gzipShape)),
		"responseMeteredLevel": d.warned(reasonMetrics, d.shaped(&shape{read: "enum", names: responseMeteredLevels, notNull: true})),
		"metricPrefix":         d.warned(reasonMetrics, d.shaped(&shape{read: "str"})),
		"maxThreads":           d.warned(reasonJetty, d.primMin(&a.maxThreads, 4)),
		"minThreads":           d.warned(reasonJetty, d.primMin(&a.minThreads, 1)),
		"idleThreadTimeout": d.warned(reasonJetty, func(v *yamldoc.Node) {
			d.durationMin(v, time.Second, "1 SECONDS", false)
		}),
		"nofileSoftLimit":                       d.warned(reasonNofile, d.wrapMin(1)),
		"nofileHardLimit":                       d.warned(reasonNofile, d.wrapMin(1)),
		"gid":                                   d.setuid(&shape{read: "int"}),
		"uid":                                   d.setuid(&shape{read: "int"}),
		"user":                                  d.setuid(&shape{read: "str"}),
		"group":                                 d.setuid(&shape{read: "str"}),
		"umask":                                 d.setuid(&shape{read: "str"}),
		"startsAsRoot":                          d.setuid(&shape{read: "bool"}),
		"registerDefaultExceptionMappers":       d.warned(reasonMappers, d.shaped(&shape{read: "bool"})),
		"detailedJsonProcessingExceptionMapper": d.warned(reasonMappers, d.shaped(&shape{read: "bool"})),
		"shutdownGracePeriod":                   d.shaped(&shape{read: "dw"}),
		"allowedMethods":                        d.allowedMethods(),
		"rootPath":                              d.rootPath(),
		"enableThreadNameFilter":                d.warned(reasonJetty, d.shaped(&shape{read: "bool"})),
		"dumpAfterStart":                        d.warned(reasonJetty, d.shaped(&shape{read: "bool"})),
		"dumpBeforeStop":                        d.warned(reasonJetty, d.shaped(&shape{read: "bool"})),
		"enableVirtualThreads":                  d.warned(reasonJetty, d.shaped(&shape{read: "bool"})),
	}
}

// warned binds the key with bind, then warns that it is ignored, unless it is null.
func (d *decoder) warned(reason string, bind func(*yamldoc.Node)) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		bind(n) // a decode error discards the warnings
		if !n.IsAbsent() {
			d.warn(n.Path, reason)
		}
	}
}

// primMin binds an int under @Min(min); a null binds 0, which is then checked.
func (d *decoder) primMin(dst *int, minimum int) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		v, _ := d.int(n)
		if dst != nil {
			*dst = v
		}
		if d.err == nil && v < minimum {
			d.violate(n.Path, "must be greater than or equal to "+strconv.Itoa(minimum))
		}
	}
}

// wrapMin binds an Integer (or Optional<Integer>) under @Min(min); null passes.
func (d *decoder) wrapMin(minimum int) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.int(n); ok && v < minimum {
			d.violate(n.Path, "must be greater than or equal to "+strconv.Itoa(minimum))
		}
	}
}

// durationMin binds a Dropwizard Duration under @MinDuration (inclusive), and @NotNull when
// notNull.
func (d *decoder) durationMin(n *yamldoc.Node, minimum time.Duration, text string, notNull bool) {
	v, ok, err := n.DWDuration()
	d.fail(err)
	switch {
	case err != nil:
	case !ok && notNull:
		d.violate(n.Path, "must not be null")
	case ok && v < minimum:
		d.violate(n.Path, "must be greater than or equal to "+text)
	}
}

// sizeMin binds a Dropwizard DataSize under @NotNull @MinDataSize.
func (d *decoder) sizeMin(minimum int64, text string) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		v, ok, err := n.DataSize()
		d.fail(err)
		switch {
		case err != nil:
		case !ok:
			d.violate(n.Path, "must not be null")
		case v < minimum:
			d.violate(n.Path, "must be greater than or equal to "+text)
		}
	}
}

// setuid binds one of the keys Jetty's SetUIDListener uses to change the process's user,
// group or umask. Go Reaper does not: a non-null value is refused.
func (d *decoder) setuid(s *shape) func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		d.check(n, s) // a decode error comes before any refusal
		if !n.IsAbsent() {
			d.refuse(n.Path, "asks Jetty to change the process's user, group or umask, which Go Reaper does not do. "+
				"Remove the key and run Reaper as the user it should run as.")
		}
	}
}

// contextPath binds DefaultServerFactory's @NotEmpty context paths; any path but "/" is refused.
func (d *decoder) contextPath() func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		v, _ := d.str(n)
		switch {
		case d.err != nil:
		case v == "":
			d.violate(n.Path, "must not be empty")
		case v != "/":
			d.refuse(n.Path, "is not \"/\": it "+msgURLPaths+". Remove the key.")
		}
	}
}

// rootPath binds Jersey's root path; any value but the default "/*" is refused.
func (d *decoder) rootPath() func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if v, ok := d.str(n); ok && v != "/*" {
			d.refuse(n.Path, "is set: it "+msgURLPaths+" (the API at /). Remove the key.")
		}
	}
}

// allowedMethods binds the @NotNull method set. Go Reaper serves Dropwizard's default set; a
// different set is refused, since serving more or fewer methods changes what is exposed.
func (d *decoder) allowedMethods() func(*yamldoc.Node) {
	return func(n *yamldoc.Node) {
		if n.Kind == yamldoc.KindNull {
			d.violate(n.Path, "must not be null")
			return
		}
		v, _ := d.list(n)
		if d.err != nil {
			return
		}
		set := slices.Clone(v)
		slices.Sort(set)
		if !slices.Equal(slices.Compact(set), defaultAllowedMethods) {
			d.refuse(n.Path, "differs from Dropwizard's default (GET, POST, PUT, DELETE, HEAD, OPTIONS, PATCH), which Go Reaper "+
				"always serves. Remove the key.")
		}
	}
}

// gzipShape is GzipHandlerFactory. Its size setters dereference the value: null fails binding.
var gzipShape = &shape{read: "object", notNull: true, fields: map[string]*shape{
	"enabled":                 {read: "bool"},
	"minimumEntitySize":       {read: "size", nullFail: true},
	"bufferSize":              {read: "size", nullFail: true},
	"compressedMimeTypes":     {read: "list"},
	"excludedMimeTypes":       {read: "list"},
	"includedMethods":         {read: "list"},
	"excludedPaths":           {read: "list"},
	"includedPaths":           {read: "list"},
	"deflateCompressionLevel": {read: "level9"},
	"syncFlush":               {read: "bool"},
}}

// decodeConnectors binds a @NotNull List<ConnectorFactory>. A null item is Java's
// NullPointerException when the server starts: refused.
func decodeConnectors(d *decoder, n *yamldoc.Node) []Connector {
	if n.Kind == yamldoc.KindNull {
		d.violate(n.Path, "must not be null")
		return nil
	}
	if n.Kind != yamldoc.KindSequence {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNotList})
		return nil
	}
	out := []Connector{}
	for _, item := range n.Items() {
		if item.Kind == yamldoc.KindNull {
			d.refuse(item.Path, "is null: Java Reaper fails to start with it (NullPointerException). Remove the item.")
			continue
		}
		if c, ok := decodeConnector(d, item); ok {
			out = append(out, c)
		}
	}
	return out
}

var errTypeID = errors.New("cannot bind: missing or unknown type id (http or https)")

// decodeConnector binds one ConnectorFactory: @JsonTypeInfo(property = "type") with no default,
// so a missing, null or unknown type fails at the item.
func decodeConnector(d *decoder, n *yamldoc.Node) (Connector, bool) {
	c := Connector{Port: defaultAppPort}
	if n.Kind == yamldoc.KindMapping {
		if t := n.Get("type"); !t.IsAbsent() {
			c.Type, _ = d.str(t)
		}
	}
	if d.err != nil {
		return c, false
	}
	if c.Type != "http" && c.Type != "https" {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errTypeID})
		return c, false
	}
	fs := httpFields(d, &c)
	var check func(*yamldoc.Node)
	if c.Type == "https" {
		c.HTTPS = &HTTPSConnector{}
		check = httpsFields(d, c.HTTPS, fs)
	}
	d.object(n, fs)
	if d.err == nil && check != nil {
		check(n)
	}
	return c, d.err == nil
}

// httpFields are HttpConnectorFactory's properties.
func httpFields(d *decoder, c *Connector) fields {
	jetty := func(bind func(*yamldoc.Node)) func(*yamldoc.Node) { return d.warned(reasonJetty, bind) }
	http := func(bind func(*yamldoc.Node)) func(*yamldoc.Node) { return d.warned(reasonJettyHTTP, bind) }
	return fields{
		"type": func(*yamldoc.Node) {},
		"port": func(n *yamldoc.Node) {
			c.Port, _ = d.int(n) // a primitive: null binds 0, "any free port"
			if d.err == nil && c.Port != 0 && (c.Port < 1 || c.Port > 65535) {
				d.violate(n.Path, "must be between 1 and 65535")
			}
		},
		"bindHost": func(n *yamldoc.Node) {
			// Jetty binds "" to the loopback address (InetAddress.getByName("")); null to all.
			if v, ok := d.str(n); ok {
				c.BindHost = cmp.Or(v, loopback)
			}
		},
		"inheritChannel": func(n *yamldoc.Node) {
			if v, _ := d.bool(n); v {
				d.refuse(n.Path, "is true: Jetty would serve a socket inherited from the process that started Reaper, "+
					"which Go Reaper does not do. Remove the key.")
			}
		},
		"headerCacheSize":          jetty(d.sizeMin(128, "128 BYTES")),
		"outputBufferSize":         jetty(d.sizeMin(8<<10, "8 KIBIBYTES")),
		"maxRequestHeaderSize":     http(d.sizeMin(1<<10, "1 KIBIBYTES")),
		"maxResponseHeaderSize":    http(d.sizeMin(1<<10, "1 KIBIBYTES")),
		"inputBufferSize":          jetty(d.sizeMin(1<<10, "1 KIBIBYTES")),
		"idleTimeout":              jetty(func(n *yamldoc.Node) { d.durationMin(n, time.Millisecond, "1 MILLISECONDS", true) }),
		"minResponseDataPerSecond": http(d.sizeMin(0, "0 BYTES")),
		"minRequestDataPerSecond":  http(d.sizeMin(0, "0 BYTES")),
		"minBufferPoolSize":        jetty(d.sizeMin(1, "1 BYTES")),
		"bufferPoolIncrement":      jetty(d.sizeMin(1, "1 BYTES")),
		"maxBufferPoolSize":        jetty(d.sizeMin(1, "1 BYTES")),
		"acceptorThreads":          jetty(d.wrapMin(1)),
		"selectorThreads":          jetty(d.wrapMin(1)),
		"acceptQueueSize":          jetty(d.wrapMin(0)),
		"reuseAddress":             jetty(d.shaped(&shape{read: "bool"})),
		"useServerHeader":          http(d.shaped(&shape{read: "bool"})),
		"useDateHeader":            http(d.shaped(&shape{read: "bool"})),
		"useForwardedHeaders":      d.warned(reasonForwarded, d.shaped(&shape{read: "bool"})),
		"useProxyProtocol": func(n *yamldoc.Node) {
			if v, _ := d.bool(n); v {
				d.refuse(n.Path, "is true: Jetty would read the PROXY protocol header that a proxy sends first on each "+
					"connection, which Go Reaper does not. Remove the key.")
			}
		},
		// Jetty's compliance modes: any text is accepted (Jetty warns on an unknown mode).
		"httpCompliance":           http(d.shaped(&shape{read: "str"})),
		"uriCompliance":            http(d.shaped(&shape{read: "str"})),
		"requestCookieCompliance":  http(d.shaped(&shape{read: "str"})),
		"responseCookieCompliance": http(d.shaped(&shape{read: "str"})),
	}
}

// decodeRequestLog binds RequestLogFactory: @JsonTypeInfo(property = "type", defaultImpl =
// LogbackAccessRequestLogFactory). Go Reaper writes no request log yet (CFG-14): absent, null
// or empty appenders are accepted; any appender, or an enabled external log, is refused.
func decodeRequestLog(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return // the getter's default: logback-access with a console appender, as when absent
	}
	id := "logback-access"
	t := n.Get("type")
	if v, _ := d.str(t); v == "classic" || v == "external" {
		id = v
	}
	if d.err != nil {
		return
	}
	enabled := true
	fs := fields{}
	if t == nil || !t.IsAbsent() {
		fs["type"] = func(*yamldoc.Node) {}
	}
	switch id {
	case "external":
		fs["enabled"] = d.primBool(&enabled)
	case "classic":
		fs["timeZone"] = d.shaped(&shape{read: "str", notNull: true})
		fallthrough
	default:
		fs["appenders"] = func(v *yamldoc.Node) {
			switch {
			case v.Kind == yamldoc.KindNull:
				d.violate(v.Path, "must not be null")
			case v.Kind != yamldoc.KindSequence:
				d.fail(&yamldoc.PathError{Path: v.Path, Err: errNotList})
			case len(v.Items()) > 0:
				d.refuse(v.Path, "request log appenders are not supported yet. Set appenders to [] (no request log).")
			}
		}
	}
	d.object(n, fs)
	if d.err == nil && id == "external" && enabled {
		d.refuse(n.Path, "is an external request log, which is not supported yet. Remove the block, or set enabled to false.")
	}
}

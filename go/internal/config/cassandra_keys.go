package config

import (
	"errors"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// The cassandra block, read as dropwizard-cassandra 4.0.0 binds it into Reaper's
// ReaperApplicationConfiguration.cassandra, when storageType is cassandra (file mode). With
// another storage the block is accepted in any shape and warned about (yaml_classify.go).
//
// ReaperApplicationConfiguration has no @Valid on the block, so Java checks none of
// dropwizard-cassandra's constraints (@NotEmpty contactPoints, @NotNull loadBalancingPolicy, ...):
// Jackson's binding errors are the only errors at load time. What Java binds and then cannot
// use fails at startup, where ReaperApplication retries the storage forever; Go refuses those
// configurations by name (captures: testdata/yaml/cassandra-*).
//
// Java -> Go, field by field (H honored, W warned, R refused, S refused because Java fails to
// start with it):
//
//	type                        H "basic" only (a binding error otherwise, as Java)
//	sessionName                 W CassandraStorageFacade replaces it with "main-<uuid>"
//	sessionKeyspaceName         H SessionKeyspaceName; S when null or ""
//	contactPoints               H ContactPoints; S when null, or an item, host or port null, or a port out of range
//	loadBalancingPolicy         H type default (absent: the driver's default, the same policy); R basic, data-center-inferring
//	  .localDataCenter          H LocalDataCenter; S when null with contact points (the driver's IllegalStateException)
//	  .slowAvoidance, .dataCenterFailoverAllowLocalConsistencyLevels, .dcFailoverMaxNodesPerRemoteDc
//	                            R when not the driver's default (true, false, 0)
//	retryPolicy                 W CassandraStorageFacade replaces it with Reaper's own and logs a warning
//	schemaOptions               H Schema (seconds and milliseconds, as master #1757 passes them)
//	requestOptionsFactory       H requestTimeout, requestDefaultIdempotence;
//	                            R requestConsistency, requestSerialConsistency, requestPageSize
//	authProvider                H type plain-text: Auth (username, password)
//	ssl                         H type jdk: SSL; R default, sni
//	addressTranslator           R ec2-multi-region; multiIpPerNode does not bind in Java (Reaper
//	                            registers it in the service file of another interface)
//	metricsEnabled, sessionMetrics, nodeMetrics   W Go reports no driver metrics
//	validationQuery, healthCheckTimeout           W Go registers no Cassandra health check
//	shutdownGracePeriod                           W
//	compression                                   W Go sets no driver compression
//	protocolVersion                               R
//	cassandraOptions                              R when not empty
//	speculativeExecutionPolicy                    H none (Go never speculates); R constant
//	poolingOptions                                R when a value is set
//	timestampGenerator                            H atomic (client-side timestamps); R server, thread
//	reconnectionPolicyFactory                     H exponential 1 s to 60 s; R otherwise

// Why a cassandra key is read and ignored.
const (
	reasonSessionName    = "Java Reaper names its sessions itself"
	reasonRetryPolicy    = "customization of cassandra's retry policy is not supported and will be overridden, as in Java Reaper"
	reasonDriverMetrics  = "Go Reaper reports no Cassandra driver metrics"
	reasonCassHealth     = "Go Reaper registers no Cassandra health check"
	reasonCassShutdown   = "Go Reaper closes its Cassandra session at shutdown without a grace period"
	reasonCassCompress   = "Go Reaper sets no Cassandra driver compression"
	msgRemoveKey         = " Remove the key."
	javaDefaultKeyspace  = "reaper_db" // the image's REAPER_CASS_KEYSPACE, for the refusal's example
	defaultAgreementTime = 10 * time.Second
	defaultAgreementIntv = 200 * time.Millisecond
	maxPort              = 65535
)

// The type ids dropwizard-cassandra 4.0.0 registers for each polymorphic block (its
// META-INF/services files), in the order Jackson lists them.
var (
	cassandraTypes      = []string{"basic"}
	loadBalancingTypes  = []string{"basic", "data-center-inferring", "default"}
	retryTypes          = []string{"consistency-downgrading", "default"}
	authTypes           = []string{"plain-text"}
	sslTypes            = []string{"default", "jdk", "sni"}
	addressTypes        = []string{"ec2-multi-region"}
	protocolTypes       = []string{"default", "dse"}
	speculativeTypes    = []string{"constant", "none"}
	timestampTypes      = []string{"atomic", "server", "thread"}
	reconnectionTypes   = []string{"constant", "exponential"}
	cassandraOptionType = []string{"boolean", "boolean-list", "bytes", "bytes-list", "class", "double", "double-list",
		"duration", "duration-list", "integer", "integer-list", "long", "long-list", "string", "string-list"}
)

// isCassandraStorage is InitializeStorage's test: "cassandra".equalsIgnoreCase(storageType).
func isCassandraStorage(storageType string) bool { return strings.EqualFold(storageType, "cassandra") }

// cassandraStorage reports whether the document's storageType is cassandra, read before the
// keys are bound so that the block is decoded in document order, as Jackson does.
func cassandraStorage(root *yamldoc.Node) bool {
	v, ok, err := root.Get("storageType").Str()
	return err == nil && ok && isCassandraStorage(v)
}

// typeID resolves a @JsonTypeInfo(property = "type") value without a default type: a mapping
// whose type is one of ids. Anything else is Jackson's error at the block's path.
func (d *decoder) typeID(n *yamldoc.Node, ids []string) (string, bool) {
	if d.err != nil {
		return "", false
	}
	if n.Kind == yamldoc.KindMapping {
		if t := n.Get("type"); !t.IsAbsent() {
			v, ok := d.str(t)
			if !ok {
				return "", false
			}
			for _, id := range ids {
				if v == id {
					return id, true
				}
			}
			d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("cannot bind: unknown type id (known: " + strings.Join(ids, ", ") + ")")})
			return "", false
		}
	}
	d.fail(&yamldoc.PathError{Path: n.Path, Err: errors.New("cannot bind: missing type id property 'type'")})
	return "", false
}

// polyShape is a polymorphic block whose types each have the given fields ("type" added).
func polyShape(ids []string, fields map[string]map[string]*shape) *shape {
	types := make(map[string]*shape, len(ids))
	for _, id := range ids {
		f := map[string]*shape{"type": {read: "str"}}
		for k, s := range fields[id] {
			f[k] = s
		}
		types[id] = &shape{fields: f}
	}
	return &shape{read: "poly", types: types}
}

// cassPath prints a Jackson path as Bean Validation does ("a.b[0].c"), for refusals.
func cassPath(path string) string { return strings.ReplaceAll(path, ".[", "[") }

// decodeCassandra binds the cassandra block (n is never nil). A null block leaves c.Cassandra
// nil, which checkCassandra refuses.
func decodeCassandra(d *decoder, n *yamldoc.Node, c *Config) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	id, ok := d.typeID(n, cassandraTypes)
	if !ok {
		return
	}
	cs := &Cassandra{Type: id, Schema: SchemaOptions{
		AgreementTimeout: defaultAgreementTime, AgreementInterval: defaultAgreementIntv, AgreementWarnOnFailure: true,
	}}
	k := &cassandraBlock{c: cs}
	d.object(n, fields{
		"type":                       func(*yamldoc.Node) {},
		"sessionName":                d.warned(reasonSessionName, d.shaped(&shape{read: "str"})),
		"sessionKeyspaceName":        d.wrapStr(&cs.SessionKeyspaceName),
		"contactPoints":              func(v *yamldoc.Node) { k.contactPoints(d, v) },
		"loadBalancingPolicy":        func(v *yamldoc.Node) { k.loadBalancing(d, v) },
		"retryPolicy":                d.warned(reasonRetryPolicy, d.shaped(polyShape(retryTypes, nil))),
		"schemaOptions":              func(v *yamldoc.Node) { k.schemaOptions(d, v) },
		"requestOptionsFactory":      func(v *yamldoc.Node) { k.requestOptions(d, v) },
		"authProvider":               func(v *yamldoc.Node) { k.authProvider(d, v) },
		"ssl":                        func(v *yamldoc.Node) { k.ssl(d, v) },
		"addressTranslator":          func(v *yamldoc.Node) { k.addressTranslator(d, v) },
		"metricsEnabled":             d.warned(reasonDriverMetrics, d.shaped(&shape{read: "bool"})),
		"sessionMetrics":             d.warned(reasonDriverMetrics, d.shaped(&shape{read: "list"})),
		"nodeMetrics":                d.warned(reasonDriverMetrics, d.shaped(&shape{read: "list"})),
		"validationQuery":            d.warned(reasonCassHealth, d.shaped(&shape{read: "str"})),
		"healthCheckTimeout":         d.warned(reasonCassHealth, d.shaped(&shape{read: "dw"})),
		"shutdownGracePeriod":        d.warned(reasonCassShutdown, d.shaped(&shape{read: "dw"})),
		"compression":                d.warned(reasonCassCompress, d.shaped(&shape{read: "str"})),
		"protocolVersion":            func(v *yamldoc.Node) { k.protocolVersion(d, v) },
		"cassandraOptions":           func(v *yamldoc.Node) { k.cassandraOptions(d, v) },
		"speculativeExecutionPolicy": func(v *yamldoc.Node) { k.speculative(d, v) },
		"poolingOptions":             func(v *yamldoc.Node) { k.pooling(d, v) },
		"timestampGenerator":         func(v *yamldoc.Node) { k.timestamp(d, v) },
		"reconnectionPolicyFactory":  func(v *yamldoc.Node) { k.reconnection(d, v) },
	})
	if d.err != nil {
		return
	}
	c.Cassandra = cs
	k.check(d, n)
}

// cassandraBlock is the block being decoded and what its startup checks read.
type cassandraBlock struct {
	c *Cassandra
	// contactPointsSet: contactPoints is a list (Java's NullPointerException otherwise).
	contactPointsSet bool
	// localDCSet: loadBalancingPolicy.localDataCenter is not null.
	localDCSet bool
	// startup is the first Java startup failure found while binding, as a refusal.
	startup *StartupError
}

func (k *cassandraBlock) fails(path, message string) {
	if k.startup == nil {
		k.startup = &StartupError{Var: cassPath(path), Message: message}
	}
}

// Java: BasicCassandraFactory.build (new InetSocketAddress(host, port) for each contact point).
func (k *cassandraBlock) contactPoints(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	if n.Kind != yamldoc.KindSequence {
		d.fail(&yamldoc.PathError{Path: n.Path, Err: errNotList})
		return
	}
	k.contactPointsSet = true
	k.c.ContactPoints = []ContactPoint{}
	for _, item := range n.Items() {
		if item.Kind == yamldoc.KindNull {
			k.fails(item.Path, "is null: Java Reaper fails to start with it (NullPointerException). Give each contact point a host and a port.")
			continue
		}
		if item.Kind != yamldoc.KindMapping {
			d.fail(&yamldoc.PathError{Path: item.Path, Err: errors.New("cannot bind a contact point: expected a mapping")})
			return
		}
		var cp ContactPoint
		var hostSet, portSet bool
		d.object(item, fields{
			"host": func(v *yamldoc.Node) { cp.Host, hostSet = d.str(v) },
			"port": func(v *yamldoc.Node) { cp.Port, portSet = d.int(v) },
		})
		if d.err != nil {
			return
		}
		switch {
		case !hostSet:
			k.fails(joinPath(item.Path, "host"), "is not set: Java Reaper fails to start without it "+
				"(IllegalArgumentException: hostname can't be null). Set the address of a Cassandra node.")
		case !portSet:
			k.fails(joinPath(item.Path, "port"), "is not set: Java Reaper fails to start without it "+
				"(NullPointerException). Set the node's native transport port, such as 9042.")
		case cp.Port < 0 || cp.Port > maxPort:
			k.fails(joinPath(item.Path, "port"), "is not a port (0 to 65535): Java Reaper fails to start with it "+
				"(IllegalArgumentException: port out of range). Set the node's native transport port, such as 9042.")
		}
		k.c.ContactPoints = append(k.c.ContactPoints, cp)
	}
}

// loadBalancing binds LoadBalancingPolicyFactory. Absent or null, the driver's default policy
// applies (DefaultLoadBalancingPolicy), which is type default's.
func (k *cassandraBlock) loadBalancing(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	id, ok := d.typeID(n, loadBalancingTypes)
	if !ok {
		return
	}
	var slow, allowLocal *bool
	maxNodes := 0
	d.object(n, fields{
		"type": func(*yamldoc.Node) {},
		"localDataCenter": func(v *yamldoc.Node) {
			k.c.LocalDataCenter, k.localDCSet = d.str(v)
		},
		"slowAvoidance": func(v *yamldoc.Node) {
			if b, ok := d.bool(v); ok {
				slow = &b
			}
		},
		"dataCenterFailoverAllowLocalConsistencyLevels": func(v *yamldoc.Node) {
			if b, ok := d.bool(v); ok {
				allowLocal = &b
			}
		},
		"dcFailoverMaxNodesPerRemoteDc": d.wrapInt(&maxNodes),
	})
	if d.err != nil {
		return
	}
	if id != "default" {
		d.refuse(cassPath(joinPath(n.Path, "type")), "picks a load balancing policy Go Reaper does not support. Set it to default.")
	}
	tuned := "tunes the Java driver's load balancing, which Go Reaper does not support." + msgRemoveKey
	if slow != nil && !*slow {
		d.refuse(cassPath(joinPath(n.Path, "slowAvoidance")), tuned)
	}
	if allowLocal != nil && *allowLocal {
		d.refuse(cassPath(joinPath(n.Path, "dataCenterFailoverAllowLocalConsistencyLevels")), tuned)
	}
	if maxNodes != 0 {
		d.refuse(cassPath(joinPath(n.Path, "dcFailoverMaxNodesPerRemoteDc")), tuned)
	}
}

// schemaOptions binds SchemaOptionsFactory: Integer and Boolean fields, a null keeping the
// driver's default (Java passes nothing then).
//
// Java: CassandraStorageFacade.overrideSchemaOptions (seconds and milliseconds, master #1757)
func (k *cassandraBlock) schemaOptions(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	s := &k.c.Schema
	d.object(n, fields{
		"agreementTimeoutSeconds": func(v *yamldoc.Node) {
			if i, ok := d.int(v); ok {
				s.AgreementTimeout = time.Duration(i) * time.Second
			}
		},
		"agreementIntervalMilliseconds": func(v *yamldoc.Node) {
			if i, ok := d.int(v); ok {
				s.AgreementInterval = time.Duration(i) * time.Millisecond
			}
		},
		"agreementWarnOnFailure": d.wrapBool(&s.AgreementWarnOnFailure),
	})
}

// requestOptions binds RequestOptionsFactory, which Reaper passes to the driver as written
// (CassandraStorageFacade.overrideQueryOptions builds another one and never sets it).
func (k *cassandraBlock) requestOptions(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	queries := "changes how Reaper's queries run, which Go Reaper does not support." + msgRemoveKey
	refuseSet := func(read func(*yamldoc.Node) bool) func(*yamldoc.Node) {
		return func(v *yamldoc.Node) {
			if read(v) && d.err == nil {
				d.refuse(cassPath(v.Path), queries)
			}
		}
	}
	d.object(n, fields{
		"requestTimeout": func(v *yamldoc.Node) {
			t, _, err := v.DWDuration()
			d.fail(err)
			k.c.RequestTimeout = t
		},
		"requestDefaultIdempotence": func(v *yamldoc.Node) {
			if b, ok := d.bool(v); ok {
				k.c.RequestDefaultIdempotence = &b
			}
		},
		"requestConsistency":       refuseSet(func(v *yamldoc.Node) bool { _, ok := d.str(v); return ok }),
		"requestSerialConsistency": refuseSet(func(v *yamldoc.Node) bool { _, ok := d.str(v); return ok }),
		"requestPageSize":          refuseSet(func(v *yamldoc.Node) bool { _, ok := d.int(v); return ok }),
	})
}

// authProvider binds AuthProviderFactory (plain-text, the only type). A null username or
// password binds; the driver reads it only when Cassandra asks to authenticate.
func (k *cassandraBlock) authProvider(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	if _, ok := d.typeID(n, authTypes); !ok {
		return
	}
	a := &PlainTextAuth{}
	d.object(n, fields{
		"type":     func(*yamldoc.Node) {},
		"username": d.wrapStr(&a.Username),
		"password": d.wrapStr(&a.Password),
	})
	if d.err == nil {
		k.c.Auth = a
	}
}

// ssl binds SSLOptionsFactory. Only jdk is supported: its trust material is the JVM's, which
// Go reads from JAVA_OPTS.
func (k *cassandraBlock) ssl(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	id, ok := d.typeID(n, sslTypes)
	if !ok {
		return
	}
	d.check(n, polyShape(sslTypes, map[string]map[string]*shape{"default": {
		"cipherSuites": {read: "list"}, "hostValidation": {read: "bool"},
		"keyStorePassword": {read: "str"}, "keyStorePath": {read: "str"},
		"trustStorePassword": {read: "str"}, "trustStorePath": {read: "str"},
	}}))
	if d.err != nil {
		return
	}
	if id != "jdk" {
		d.refuse(cassPath(joinPath(n.Path, "type")), "is not supported by Go Reaper, which supports only type jdk "+
			"(the trust material the JVM reads from JAVA_OPTS). Set it to jdk.")
		return
	}
	k.c.SSL = true
}

// addressTranslator binds AddressTranslatorFactory: Java knows only ec2-multi-region (Reaper's
// multiIpPerNode is registered under systems.composable.dropwizard.cassandra.network, which
// dropwizard-cassandra 4.0.0 no longer reads), and Go does not support it.
func (k *cassandraBlock) addressTranslator(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	d.check(n, polyShape(addressTypes, nil))
	if d.err == nil {
		d.refuse(cassPath(n.Path), "translates node addresses with the EC2 multi-region translator, which Go Reaper does not support."+
			msgRemoveKey)
	}
}

func (k *cassandraBlock) protocolVersion(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	d.check(n, polyShape(protocolTypes, map[string]map[string]*shape{
		"default": {"version": {read: "enum", names: []string{"V3", "V4", "V5", "V6"}}},
		"dse":     {"version": {read: "enum", names: []string{"DSE_V1", "DSE_V2"}}},
	}))
	if d.err == nil {
		d.refuse(cassPath(n.Path), "sets the native protocol version, which Go Reaper negotiates with Cassandra."+msgRemoveKey)
	}
}

func (k *cassandraBlock) cassandraOptions(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	option := polyShape(cassandraOptionType, nil)
	for _, t := range option.types {
		t.fields["name"] = &shape{read: "str"}
		t.fields["value"] = &shape{read: "any"}
	}
	d.check(n, &shape{read: "seq", elem: option})
	if d.err == nil && len(n.Items()) > 0 {
		d.refuse(cassPath(n.Path), "sets Java driver options, which Go Reaper's Cassandra driver does not read."+msgRemoveKey)
	}
}

func (k *cassandraBlock) speculative(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	id, ok := d.typeID(n, speculativeTypes)
	if !ok {
		return
	}
	d.check(n, polyShape(speculativeTypes, map[string]map[string]*shape{
		"constant": {"delay": {read: "dw"}, "maxSpeculativeExecutions": {read: "int"}},
	}))
	if d.err == nil && id != "none" {
		d.refuse(cassPath(joinPath(n.Path, "type")), "turns on speculative executions, which Go Reaper does not support. "+
			"Remove the key or set it to none.")
	}
}

func (k *cassandraBlock) pooling(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	d.check(n, &shape{read: "object", fields: map[string]*shape{
		"maxRequestsPerConnection": {read: "int"}, "maxRemoteConnections": {read: "int"}, "maxLocalConnections": {read: "int"},
		"heartbeatInterval": {read: "dw"}, "connectionConnectTimeout": {read: "dw"},
	}})
	if d.err != nil {
		return
	}
	for _, e := range n.Entries() {
		if !e.Node.IsAbsent() {
			d.refuse(cassPath(e.Node.Path), "tunes the Java driver's connection pool, which Go Reaper does not support."+msgRemoveKey)
		}
	}
}

// timestamp: the driver's default, and Java's, is atomic: client-side timestamps.
func (k *cassandraBlock) timestamp(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return
	}
	id, ok := d.typeID(n, timestampTypes)
	if !ok {
		return
	}
	d.check(n, polyShape(timestampTypes, nil))
	if d.err == nil && id != "atomic" {
		d.refuse(cassPath(joinPath(n.Path, "type")), "changes how query timestamps are generated, which Go Reaper does not support "+
			"(it uses client-side timestamps). Remove the key or set it to atomic.")
	}
}

// reconnection: Java's default is exponential, from 1 second to 60 seconds.
func (k *cassandraBlock) reconnection(d *decoder, n *yamldoc.Node) {
	if n.Kind == yamldoc.KindNull {
		return // the driver's default: the same exponential policy
	}
	id, ok := d.typeID(n, reconnectionTypes)
	if !ok {
		return
	}
	base, maxDelay, delay := time.Second, time.Minute, 3*time.Second
	dw := func(dst *time.Duration) func(*yamldoc.Node) {
		return func(v *yamldoc.Node) {
			t, ok, err := v.DWDuration()
			d.fail(err)
			if ok {
				*dst = t
			}
		}
	}
	fs := fields{"type": func(*yamldoc.Node) {}}
	if id == "constant" {
		fs["delay"] = dw(&delay)
	} else {
		fs["baseConnectionDelay"] = dw(&base)
		fs["maxReconnectionDelay"] = dw(&maxDelay)
	}
	d.object(n, fs)
	if d.err == nil && (id != "exponential" || base != time.Second || maxDelay != time.Minute) {
		d.refuse(cassPath(n.Path), "changes the Java driver's reconnection policy, which Go Reaper does not support "+
			"(it reconnects as the default exponential policy does, from 1 second to 60 seconds)."+msgRemoveKey)
	}
}

// check refuses what Java binds and then fails to start with, once the block has bound.
//
// Java: CassandraStorageFacade's constructor, BasicCassandraFactory.build, the driver's
// MandatoryLocalDcHelper, MigrationManager (new Database(session, keyspace))
func (k *cassandraBlock) check(d *decoder, n *yamldoc.Node) {
	if !k.contactPointsSet {
		d.refuse(cassPath(joinPath(n.Path, "contactPoints")), "is not set: Java Reaper fails to start without it "+
			"(NullPointerException). List the Cassandra nodes to connect to, such as [{host: 127.0.0.1, port: 9042}].")
		return
	}
	if k.startup != nil {
		d.refuse(k.startup.Var, k.startup.Message)
		return
	}
	if len(k.c.ContactPoints) > 0 && !k.localDCSet {
		d.refuse(cassPath(joinPath(n.Path, "loadBalancingPolicy.localDataCenter")), "is not set: with contact points, "+
			"Java Reaper's driver fails to start without it (\"the local DC must be explicitly set\"). "+
			"Set the name of the datacenter Reaper connects to.")
		return
	}
	if k.c.SessionKeyspaceName == "" {
		d.refuse(cassPath(joinPath(n.Path, "sessionKeyspaceName")), "is not set: Java Reaper fails to start without it "+
			"(\"Argument keyspaceName must not be null or empty\"). Set the keyspace Reaper keeps its data in, such as "+
			javaDefaultKeyspace+".")
	}
}

// checkCassandraBlock refuses Cassandra storage without a cassandra block, or with a null one:
// Java's default BasicCassandraFactory has no contact points, and a null block fails in
// CassandraStorageFacade (NullPointerException either way).
func checkCassandraBlock(d *decoder, root *yamldoc.Node, c *Config) {
	if c.Cassandra != nil || d.err != nil {
		return
	}
	if n := root.Get("cassandra"); n != nil {
		d.refuse("cassandra", "is null while storageType is cassandra: Java Reaper fails to start with it "+
			"(NullPointerException). Set the cassandra block: type basic, contactPoints, sessionKeyspaceName and loadBalancingPolicy.")
		return
	}
	d.refuse("cassandra", "is not set while storageType is cassandra: Java Reaper fails to start without it "+
		"(NullPointerException: no contact points). Set the cassandra block: type basic, contactPoints, "+
		"sessionKeyspaceName and loadBalancingPolicy.")
}

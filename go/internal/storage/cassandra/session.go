package cassandra

// Java member (dropwizard-cassandra 4.0.0, driver 4.17.0)        | Go member                                   | Notes
// BasicCassandraFactory.build                                    | NewSession                                  | Connection errors: "cannot connect to Cassandra at <contact points>: <driver error>"; never the password.
// CassandraFactory.setUpClusterBuilder / getConfig               | clusterConfig                               |
// BasicCassandraFactory.contactPoints → new InetSocketAddress    | ClusterConfig.Hosts                         | host:port each (IPv6 bracketed); port 0 kept, as Java. Empty: 127.0.0.1:9042 (driver default).
// CassandraFactory.sessionKeyspaceName (basic.session-keyspace)  | ClusterConfig.Keyspace                      | SessionOptions.Keyspace overrides it; SessionOptions.NoKeyspace opens without one.
// CassandraFactory.sessionName (basic.session-name)              | SessionOptions.SessionName                  | Only the retry policy's log prefix; CassandraStorageFacade sets "main-<uuid>".
// DefaultPolicyFactory.localDataCenter (DefaultLoadBalancingPolicy) | PoolConfig.HostSelectionPolicy           | TokenAware(DCAwareRoundRobin(localDC)); without a local DC TokenAware(RoundRobin). gocql's DC-aware policy falls back to remote DCs once the local one is exhausted; Java's default (dc-failover.max-nodes-per-remote-dc = 0) never does.
// RequestOptionsFactory.requestTimeout (basic.request.timeout)   | ClusterConfig.Timeout                       | 2 s when not set. gocql applies it per attempt; Java's covers the request with its retries.
// RequestOptionsFactory.requestDefaultIdempotence (basic.request.default-idempotence) | ClusterConfig.DefaultIdempotence | false when not set. CassandraStorageFacade.overrideQueryOptions builds options it never applies: no effect.
// basic.request.consistency = LOCAL_ONE                          | ClusterConfig.Consistency = LocalOne        |
// basic.request.serial-consistency = SERIAL                      | ClusterConfig.SerialConsistency = Serial    |
// basic.request.page-size = 5000                                 | ClusterConfig.PageSize = 5000               |
// advanced.connection.connect-timeout = 5 seconds                | ClusterConfig.ConnectTimeout = 5 s          |
// advanced.connection.pool.local.size = 1                        | ClusterConfig.NumConns = 1                  |
// ExponentialReconnectionPolicyFactory (1 s, 60 s)               | ExponentialReconnectionPolicy{3, 1 s, 60 s} + ReconnectInterval 60 s | gocql retries a pool 3 times (its default) on the exponential delays, then every ReconnectInterval; Java retries forever on the exponential delays.
// AtomicMonotonicTimestampGeneratorFactory                       | ClusterConfig.DefaultTimestamp = true       | Client-side timestamps.
// advanced.speculative-execution-policy = NoSpeculativeExecutionPolicy | gocql's default (NonSpeculativeExecution) |
// CassandraFactory.retryPolicy                                   | ClusterConfig.RetryPolicy = NewRetryPolicy  | CassandraStorageFacade.overrideRetryPolicy always sets Reaper's.
// PlainTextAuthProviderFactory                                   | ClusterConfig.Authenticator = PasswordAuthenticator | When cfg.Auth is set.
// CassandraFactory.ssl (JDK)                                     | ClusterConfig.SslOpts from SessionOptions.TLS | Built by the caller; cfg.SSL without one is refused.
// CassandraFactory.addressTranslator (multiIpPerNode)            | ClusterConfig.AddressTranslator             | Only with translations, never today (CAS-03).
// SchemaOptionsFactory.agreementTimeoutSeconds                   | ClusterConfig.MaxWaitSchemaAgreement        | The interval and warn-on-failure are the migration's (CAS-07).
// CassandraFactory.compression = "lz4"                           | dropped: no compression                     | gocql's LZ4 needs a dependency outside the allowed list (CAS-03 warns the key).
// CassandraFactory.metricsEnabled, sessionMetrics, nodeMetrics   | dropped: no driver metrics                  |
// CassandraFactory.setUpHealthChecks (validationQuery)           | dropped: no Cassandra health check          | CAS-03 warns the keys.
// CassandraFactory.setUpLifecycle (shutdownGracePeriod)          | dropped: the caller closes the session      |
// activateQueryLogger                                            | dropped: Java master never reads it         | No Java behaviour to port (CAS-03).
// Driver logs (com.datastax.oss.driver.*)                        | ClusterConfig.Logger = driverLogger         | Logger name com.datastax.oss.driver; password fields dropped.

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

// Driver defaults of Java's driver 4.17.0, from its reference.conf.
const (
	defaultRequestTimeout = 2 * time.Second  // basic.request.timeout
	connectTimeout        = 5 * time.Second  // advanced.connection.connect-timeout
	pageSize              = 5000             // basic.request.page-size
	poolSize              = 1                // advanced.connection.pool.local.size
	reconnectBaseDelay    = time.Second      // advanced.reconnection-policy.base-delay
	reconnectMaxDelay     = 60 * time.Second // advanced.reconnection-policy.max-delay
	defaultContactPoint   = "127.0.0.1:9042" // the driver's contact point when none is given
)

// SessionOptions are what the caller adds to the cassandra block.
type SessionOptions struct {
	SessionName string      // Java: "main-<uuid>" / "migration-<uuid>"; log prefix of the retry policy
	Keyspace    string      // overrides cfg.SessionKeyspaceName when set
	NoKeyspace  bool        // open without a keyspace (CAS-07's existence check)
	TLS         *tls.Config // the client TLS configuration, required when cfg.SSL
}

// NewSession connects to Cassandra as Java's CassandraFactory does with the same block.
//
// Java: BasicCassandraFactory.build
func NewSession(cfg config.Cassandra, opts SessionOptions) (*gocql.Session, error) {
	cc, err := clusterConfig(cfg, opts)
	if err != nil {
		return nil, err
	}
	session, err := cc.CreateSession()
	if err != nil {
		return nil, fmt.Errorf("cannot connect to Cassandra at %s: %w", strings.Join(cc.Hosts, ", "), err)
	}
	return session, nil
}

// clusterConfig maps the cassandra block onto the driver's configuration.
//
// Java: CassandraFactory.setUpClusterBuilder, CassandraFactory.getConfig
func clusterConfig(cfg config.Cassandra, opts SessionOptions) (*gocql.ClusterConfig, error) {
	if cfg.SSL && opts.TLS == nil {
		return nil, errors.New("cassandra.ssl is set but no TLS configuration was given")
	}
	hosts := make([]string, 0, len(cfg.ContactPoints))
	for _, cp := range cfg.ContactPoints {
		hosts = append(hosts, net.JoinHostPort(cp.Host, strconv.Itoa(cp.Port)))
	}
	if len(hosts) == 0 {
		hosts = []string{defaultContactPoint}
	}
	cc := gocql.NewCluster(hosts...)

	switch {
	case opts.NoKeyspace:
		cc.Keyspace = ""
	case opts.Keyspace != "":
		cc.Keyspace = opts.Keyspace
	default:
		cc.Keyspace = internalName(cfg.SessionKeyspaceName)
	}

	if cfg.LocalDataCenter != "" {
		cc.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(cfg.LocalDataCenter))
	} else {
		cc.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	}

	cc.Timeout = defaultRequestTimeout
	if cfg.RequestTimeout != 0 {
		cc.Timeout = cfg.RequestTimeout
	}
	cc.DefaultIdempotence = cfg.RequestDefaultIdempotence != nil && *cfg.RequestDefaultIdempotence
	cc.Consistency = gocql.LocalOne     // basic.request.consistency
	cc.SerialConsistency = gocql.Serial // basic.request.serial-consistency
	cc.PageSize = pageSize
	cc.ConnectTimeout = connectTimeout
	cc.NumConns = poolSize
	cc.ReconnectionPolicy = &gocql.ExponentialReconnectionPolicy{
		MaxRetries: 3, InitialInterval: reconnectBaseDelay, MaxInterval: reconnectMaxDelay,
	}
	cc.ReconnectInterval = reconnectMaxDelay
	cc.DefaultTimestamp = true // advanced.timestamp-generator.class = AtomicTimestampGenerator
	cc.MaxWaitSchemaAgreement = cfg.Schema.AgreementTimeout
	cc.RetryPolicy = NewRetryPolicy(opts.SessionName + "|default")

	logger := driverLogger{}
	if cfg.Auth != nil {
		cc.Authenticator = gocql.PasswordAuthenticator{Username: cfg.Auth.Username, Password: cfg.Auth.Password}
		logger.password = cfg.Auth.Password
	}
	cc.Logger = logger
	if opts.TLS != nil {
		cc.SslOpts = &gocql.SslOptions{Config: opts.TLS}
	}
	if len(cfg.AddressTranslations) > 0 {
		translator, err := NewMultiIPPerNodeTranslator(cfg.AddressTranslations)
		if err != nil {
			return nil, err
		}
		cc.AddressTranslator = translator
	}
	return cc, nil
}

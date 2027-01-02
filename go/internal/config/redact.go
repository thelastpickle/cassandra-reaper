package config

import (
	"fmt"
	"log/slog"
	"slices"
)

// Redacted returns a copy of c with the JWT secret replaced by Java's
// "[REDACTED - length: N]" and every user, store and Cassandra password by "[REDACTED]", for logging. An
// empty value stays empty. c is not changed.
func (c *Config) Redacted() Config {
	r := *c
	if s := c.AccessControl.JWTSecret; s != "" {
		// Java: LOG.info("ACCESS CONTROL: Using JWT secret: {}", "[REDACTED - length: " + jwtSecret.length() + "]")
		r.AccessControl.JWTSecret = fmt.Sprintf("[REDACTED - length: %d]", len(s))
	}
	r.AccessControl.Users = slices.Clone(c.AccessControl.Users)
	for i := range r.AccessControl.Users {
		if r.AccessControl.Users[i].Password != "" {
			r.AccessControl.Users[i].Password = "[REDACTED]"
		}
	}
	if c.Cassandra != nil && c.Cassandra.Auth != nil && c.Cassandra.Auth.Password != "" {
		cs, auth := *c.Cassandra, *c.Cassandra.Auth
		auth.Password = "[REDACTED]"
		cs.Auth = &auth
		r.Cassandra = &cs
	}
	r.Server.ApplicationConnectors = redactConnectors(c.Server.ApplicationConnectors)
	r.Server.AdminConnectors = redactConnectors(c.Server.AdminConnectors)
	return r
}

// redactConnectors copies cs with the HTTPS store passwords redacted.
func redactConnectors(cs []Connector) []Connector {
	out := slices.Clone(cs)
	for i, c := range out {
		if c.HTTPS == nil {
			continue
		}
		h := *c.HTTPS
		for _, p := range []*string{&h.KeyStorePassword, &h.TrustStorePassword} {
			if *p != "" {
				*p = "[REDACTED]"
			}
		}
		out[i].HTTPS = &h
	}
	return out
}

// redactedConfig has Config's fields and no LogValue method, so logging it does not recurse.
type redactedConfig Config

// LogValue makes a logged *Config print its Redacted copy: no secret reaches the log.
func (c *Config) LogValue() slog.Value {
	return slog.AnyValue(redactedConfig(c.Redacted()))
}

// httpsConnectorFields has HTTPSConnector's fields and no String method.
type httpsConnectorFields HTTPSConnector

// String prints the connector's fields, as %+v would print the struct, with the store passwords
// redacted: a Connector printed with %+v (the "Effective configuration" line) shows its HTTPS
// keys instead of a pointer, and no password.
func (h *HTTPSConnector) String() string {
	if h == nil {
		return "<nil>"
	}
	r := redactConnectors([]Connector{{HTTPS: h}})[0].HTTPS
	return fmt.Sprintf("%+v", (*httpsConnectorFields)(r))
}

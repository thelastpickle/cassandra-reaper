package config

import (
	"fmt"
	"log/slog"
	"slices"
)

// Redacted returns a copy of c with the JWT secret replaced by Java's
// "[REDACTED - length: N]" and every user password by "[REDACTED]", for logging. An empty
// value stays empty. c is not changed.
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
	return r
}

// redactedConfig has Config's fields and no LogValue method, so logging it does not recurse.
type redactedConfig Config

// LogValue makes a logged *Config print its Redacted copy: no secret reaches the log.
func (c *Config) LogValue() slog.Value {
	return slog.AnyValue(redactedConfig(c.Redacted()))
}

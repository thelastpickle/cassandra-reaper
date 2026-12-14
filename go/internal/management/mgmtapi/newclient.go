package mgmtapi

import (
	"errors"
	"net/http"
)

// userAgent is sent with every request. The Management API does not look at it; Java sends the
// generated Java client's default instead.
const userAgent = "cassandra-reaper-go"

// NewClient returns a client for baseURL (scheme://host:port, no trailing slash; Java's
// rootPath is "") that sends every request through hc. A nil hc is an error, not
// http.DefaultClient: TLS settings and timeouts are the caller's (the connection factory's).
func NewClient(baseURL string, hc *http.Client) (*APIClient, error) {
	if hc == nil {
		return nil, errors.New("mgmtapi: nil *http.Client")
	}
	cfg := NewConfiguration()
	cfg.Servers = ServerConfigurations{{URL: baseURL}}
	cfg.HTTPClient = hc
	cfg.UserAgent = userAgent
	return NewAPIClient(cfg), nil
}

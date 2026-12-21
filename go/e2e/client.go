package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client is a small Reaper REST client: it logs in once (POST /login) and sends the JWT as a
// bearer token on every request.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	token   string
	// user and password of the last Login: a 401 (Reaper's JWT lasts 10 minutes) logs in again.
	user, password string
}

// NewClient returns a client of the Reaper at baseURL (http://host:port).
func NewClient(baseURL string) *Client {
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), HTTP: &http.Client{Timeout: 30 * time.Second}}
}

// Login posts the credentials as the UI does and keeps the token.
func (c *Client) Login(ctx context.Context, user, password string) error {
	form := url.Values{"username": {user}, "password": {password}, "rememberMe": {"false"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/login", strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, body, err := c.send(req)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("POST /login: %d %s", status, body)
	}
	var answer struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || answer.Token == "" {
		return fmt.Errorf("POST /login: no token in %s", body)
	}
	c.token, c.user, c.password = answer.Token, user, password
	return nil
}

// Do sends a request with query parameters (Reaper takes its POST and PUT parameters in the
// query) and returns the status and body. A 401 after a Login logs in again and retries once.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values) (int, []byte, error) {
	u := c.BaseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	do := func() (int, []byte, error) {
		req, err := http.NewRequestWithContext(ctx, method, u, nil)
		if err != nil {
			return 0, nil, err
		}
		return c.send(req)
	}
	status, body, err := do()
	if err == nil && status == http.StatusUnauthorized && c.user != "" {
		if err := c.Login(ctx, c.user, c.password); err != nil {
			return 0, nil, err
		}
		return do()
	}
	return status, body, err
}

// Call sends a request that must answer 2xx and decodes the JSON body into out (if not nil).
func (c *Client) Call(ctx context.Context, method, path string, query url.Values, out any) error {
	status, body, err := c.Do(ctx, method, path, query)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return fmt.Errorf("%s %s: %d %s", method, path, status, body)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s %s: %w in %s", method, path, err, body)
	}
	return nil
}

func (c *Client) send(req *http.Request) (int, []byte, error) {
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck // response body, only read
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

package analyticsapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
	"io"
	"net/http"
	"net/url"
	"time"
)

// ErrUnavailable means analytics could not be reached or answered with a
// server error. Nothing was queued.
var ErrUnavailable = errors.New("the analytics service is not available")

// ErrRejected means analytics refused the request: a wrong token or a bad body.
var ErrRejected = errors.New("the analytics service rejected the request")

// Client calls the internal API.
type Client struct {
	base  string
	token string
	http  *http.Client
}

// NewClient builds a client for the analytics service at baseURL.
func NewClient(baseURL, token string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("analyticsapi: %q is not a base URL such as http://analytics:8081", baseURL)
	}
	if token == "" {
		return nil, errors.New("analyticsapi: no token")
	}
	return &Client{base: u.String(), token: token, http: &http.Client{Timeout: 10 * time.Second}}, nil
}

// Submit sends the confirmed public keys and returns the request id.
func (c *Client) Submit(ctx context.Context, pubkeys []string) (string, error) {
	body, err := json.Marshal(Request{Pubkeys: pubkeys})
	if err != nil {
		return "", err
	}
	var out Accepted
	if err := c.do(ctx, http.MethodPost, "/prune", bytes.NewReader(body), http.StatusAccepted, &out); err != nil {
		return "", err
	}
	return out.ID, nil
}

// SubmitMultibyte sends the capability snapshot and returns what analytics did
// with it.
func (c *Client) SubmitMultibyte(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error) {
	body, err := json.Marshal(MultibyteRequest{Entries: snap})
	if err != nil {
		return multibyte.Result{}, err
	}
	var out multibyte.Result
	err = c.do(ctx, http.MethodPost, "/multibyte-caps", bytes.NewReader(body), http.StatusOK, &out)
	return out, err
}

// Status returns how a request stands. ErrUnknownID means analytics has no
// record of it, for instance after a restart.
func (c *Client) Status(ctx context.Context, id string) (Status, error) {
	var out Status
	err := c.do(ctx, http.MethodGet, "/prune/"+url.PathEscape(id), nil, http.StatusOK, &out)
	return out, err
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader, want int, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == want:
		return json.NewDecoder(resp.Body).Decode(out)
	case resp.StatusCode == http.StatusNotFound:
		return ErrUnknownID
	case resp.StatusCode >= 500:
		return fmt.Errorf("%w: status %d", ErrUnavailable, resp.StatusCode)
	default:
		var f Failure
		_ = json.NewDecoder(resp.Body).Decode(&f)
		return fmt.Errorf("%w: status %d: %s", ErrRejected, resp.StatusCode, f.Error)
	}
}

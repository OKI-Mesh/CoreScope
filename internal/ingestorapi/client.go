package ingestorapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

// ErrUnavailable means the ingestor could not be reached, answered with an
// error, or has produced no sample yet.
var ErrUnavailable = errors.New("the ingestor is not available")

// Client reads the ingestor's stats. It remembers each answer, including a
// failure, for ttl, so a hot endpoint such as /api/healthz costs the ingestor
// one request per ttl however often it is polled.
type Client struct {
	url   string
	token string
	http  *http.Client
	ttl   time.Duration
	now   func() time.Time

	mu        sync.Mutex
	fetchedAt time.Time
	stats     ingeststats.Stats
	err       error
}

// NewClient builds a client for the ingestor at baseURL.
func NewClient(baseURL, token string, ttl time.Duration) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("ingestorapi: %q is not a base URL such as http://ingestor:8082", baseURL)
	}
	if token == "" {
		return nil, errors.New("ingestorapi: no token")
	}
	return &Client{
		url:   u.JoinPath("stats").String(),
		token: token,
		http:  &http.Client{Timeout: 2 * time.Second},
		ttl:   ttl,
		now:   time.Now,
	}, nil
}

// Snapshot returns the ingestor's latest stats, from the cache when it is
// younger than ttl. Callers that hold a lock while waiting are fine: only one
// request is ever in flight.
func (c *Client) Snapshot(ctx context.Context) (ingeststats.Stats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.fetchedAt.IsZero() && c.now().Sub(c.fetchedAt) < c.ttl {
		return c.stats, c.err
	}
	c.stats, c.err = c.fetch(ctx)
	c.fetchedAt = c.now()
	return c.stats, c.err
}

func (c *Client) fetch(ctx context.Context) (ingeststats.Stats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return ingeststats.Stats{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return ingeststats.Stats{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ingeststats.Stats{}, fmt.Errorf("%w: status %d", ErrUnavailable, resp.StatusCode)
	}
	var st ingeststats.Stats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return ingeststats.Stats{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return st, nil
}

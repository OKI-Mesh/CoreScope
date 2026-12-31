package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/analyticsapi"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
)

const analyticsTestToken = "test-token"

// askedDeletes records the deletes the analytics service was asked to run. The
// service runs them on its own goroutines, so the record is guarded.
type askedDeletes struct {
	mu    sync.Mutex
	calls [][]string
}

func (a *askedDeletes) add(pubkeys []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, pubkeys)
}

// Count is how many deletes have been asked for so far.
func (a *askedDeletes) Count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.calls)
}

// startAnalytics serves the real internal API for srv to call. Each delete
// waits for hold to be closed, so a request stays pending until the test lets
// it finish; a nil hold lets deletes finish at once. It returns the record of
// what the deletes were asked to remove.
func startAnalytics(t *testing.T, srv *Server, hold chan struct{}, deleted int64) *askedDeletes {
	t.Helper()
	asked := &askedDeletes{}
	jobs := analyticsapi.NewJobs(func(ctx context.Context, pubkeys []string) (int64, error) {
		if hold != nil {
			<-hold
		}
		asked.add(pubkeys)
		return deleted, nil
	})
	h, err := analyticsapi.NewHandler(context.Background(), jobs, analyticsTestToken, nil, func(context.Context, multibyte.Snapshot) (multibyte.Result, error) {
		return multibyte.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h.Routes())
	client, err := analyticsapi.NewClient(ts.URL, analyticsTestToken)
	if err != nil {
		t.Fatal(err)
	}
	srv.prune = client
	t.Cleanup(func() {
		if hold != nil {
			select {
			case <-hold:
			default:
				close(hold)
			}
		}
		jobs.Wait()
		ts.Close()
	})
	return asked
}

// stubAnalyticsStatus answers every status request with st, so a test can pin
// the exact timestamps the server passes through.
func stubAnalyticsStatus(t *testing.T, srv *Server, st analyticsapi.Status) {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	}))
	t.Cleanup(ts.Close)
	client, err := analyticsapi.NewClient(ts.URL, analyticsTestToken)
	if err != nil {
		t.Fatal(err)
	}
	srv.prune = client
}

// analyticsDown points srv at an address nothing listens on.
func analyticsDown(t *testing.T, srv *Server) {
	t.Helper()
	ts := httptest.NewServer(http.NotFoundHandler())
	url := ts.URL
	ts.Close()
	client, err := analyticsapi.NewClient(url, analyticsTestToken)
	if err != nil {
		t.Fatal(err)
	}
	srv.prune = client
}

package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// ingestorFake is a real ingestor stats API (ingestorapi.Routes over a Latest)
// on a local port, with a count of the requests that reached it.
type ingestorFake struct {
	Latest   *ingestorapi.Latest
	Requests atomic.Int64
	URL      string
}

// startIngestorFake serves the stats API and returns it with nothing stored yet.
func startIngestorFake(t *testing.T) *ingestorFake {
	t.Helper()
	f := &ingestorFake{Latest: &ingestorapi.Latest{}}
	routes, err := ingestorapi.Routes(f.Latest, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.Requests.Add(1)
		routes.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	f.URL = ts.URL
	return f
}

// client returns a client for the fake that reuses an answer for ttl.
func (f *ingestorFake) client(t *testing.T, ttl time.Duration) *ingestorapi.Client {
	t.Helper()
	c, err := ingestorapi.NewClient(f.URL, "test-token", ttl)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// serveIngestorStats makes srv read st from a fake ingestor and returns the fake.
func serveIngestorStats(t *testing.T, srv *Server, st ingeststats.Stats) *ingestorFake {
	t.Helper()
	f := startIngestorFake(t)
	f.Latest.Store(st)
	srv.ingestor = f.client(t, 0)
	return f
}

// wireTime is a *WireTimeSeconds for t.
func wireTime(t time.Time) *types.WireTimeSeconds {
	return &types.WireTimeSeconds{Time: t.UTC()}
}

// ioStats is a sample whose procIO block was taken at the given time.
func ioStats(at time.Time, write float64) ingeststats.Stats {
	return ingeststats.Stats{
		SampledAt: wireTime(at),
		ProcIO: &ingeststats.IOSample{
			ReadBytesPerSec:           100,
			WriteBytesPerSec:          write,
			CancelledWriteBytesPerSec: 50,
			SyscallsRead:              5,
			SyscallsWrite:             6,
			SampledAt:                 wireTime(at),
		},
	}
}

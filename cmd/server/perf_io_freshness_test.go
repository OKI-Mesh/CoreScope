package main

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func perfIOBody(t *testing.T, srv *Server) map[string]interface{} {
	t.Helper()
	req := httptest.NewRequest("GET", "/api/perf/io", nil)
	w := httptest.NewRecorder()
	srv.handlePerfIO(w, req)
	var body map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	return body
}

// TestIngestorIOSample_NotConfigured: with no ingestor client the sample is nil
// and /api/perf/io omits the ingestor block. Issue #1167 must-fix #4.
func TestIngestorIOSample_NotConfigured(t *testing.T) {
	srv := &Server{}
	if got := srv.ingestorIOSample(t.Context()); got != nil {
		t.Fatalf("expected nil without an ingestor, got %+v", got)
	}
	if _, ok := perfIOBody(t, srv)["ingestor"]; ok {
		t.Error("expected no ingestor block when the ingestor is not configured")
	}
}

// TestIngestorIOSample_Unreachable: an ingestor that does not answer yields nil,
// not an error and not stale numbers.
func TestIngestorIOSample_Unreachable(t *testing.T) {
	srv := &Server{}
	f := startIngestorFake(t)
	srv.ingestor = f.client(t, 0)
	f.Latest.Store(ioStats(time.Now(), 200))
	if got := srv.ingestorIOSample(t.Context()); got == nil {
		t.Fatal("expected the sample while the ingestor is up")
	}
	dead := startIngestorFake(t)
	srv.ingestor = dead.client(t, 0)
	if got := srv.ingestorIOSample(t.Context()); got != nil {
		t.Fatalf("expected nil before the ingestor has produced a sample, got %+v", got)
	}
}

// TestIngestorIOSample_StaleBeyondThreshold: a sample older than the staleness
// threshold is dropped, not served as live ingestor I/O. Issue #1167 must-fix #1.
func TestIngestorIOSample_StaleBeyondThreshold(t *testing.T) {
	srv := &Server{}
	serveIngestorStats(t, srv, ioStats(time.Now().Add(-5*time.Minute), 200))
	if got := srv.ingestorIOSample(t.Context()); got != nil {
		t.Fatalf("expected nil for a stale sample, got %+v", got)
	}
	if _, ok := perfIOBody(t, srv)["ingestor"]; ok {
		t.Error("a stale ingestor must be dropped from /api/perf/io")
	}
}

// TestIngestorIOSample_FreshIsServed: a recent sample is served.
func TestIngestorIOSample_FreshIsServed(t *testing.T) {
	srv := &Server{}
	serveIngestorStats(t, srv, ioStats(time.Now(), 200))
	got := srv.ingestorIOSample(t.Context())
	if got == nil {
		t.Fatal("expected the fresh sample, got nil")
	}
	if got.WriteBytesPerSec != 200 {
		t.Errorf("writeBytesPerSec = %v, want 200", got.WriteBytesPerSec)
	}
}

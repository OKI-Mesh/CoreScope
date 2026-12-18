package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

// TestIngestorSourceLiveness_CachesWithinTTL guards the /healthz hot path (PR
// #1623 round-1 finding 4): the liveness map is read per probe, and within the
// TTL the ingestor must see one request, not one per probe.
func TestIngestorSourceLiveness_CachesWithinTTL(t *testing.T) {
	srv := &Server{}
	f := serveIngestorStats(t, srv, ingeststats.Stats{
		SourceLiveness: map[string]ingeststats.SourceLiveness{
			"mqtt-broker-a": {LastReceiptUnix: 1717000000, LastMessageUnix: 1716999990},
		},
	})
	srv.ingestor = f.client(t, time.Minute)

	for i := 0; i < 5; i++ {
		got := srv.ingestorSourceLiveness(t.Context())
		if _, ok := got["mqtt-broker-a"]; !ok {
			t.Fatalf("call %d: expected mqtt-broker-a in the liveness map, got %+v", i, got)
		}
	}
	if got := f.Requests.Load(); got != 1 {
		t.Fatalf("requests = %d across 5 reads within the TTL, want 1", got)
	}
}

// TestIngestorSourceLiveness_NilWhenUnconfigured: no ingestor, no liveness map.
func TestIngestorSourceLiveness_NilWhenUnconfigured(t *testing.T) {
	srv := &Server{}
	if got := srv.ingestorSourceLiveness(t.Context()); got != nil {
		t.Fatalf("got %+v, want nil", got)
	}
}

package main

import (
	"context"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

// IngestorStatsStaleThreshold is the maximum age (sampledAt to now) of an
// ingestor sample before it is treated as dead and dropped from the
// /api/perf/io response. The ingestor samples about once a second; five times
// that catches a wedged sampler without flapping on a missed tick.
//
// #1167 must-fix #1: serving stale procIO as live disguises a dead ingestor.
const IngestorStatsStaleThreshold = 5 * time.Second

// ingestorStatsTTL is how long the server reuses the ingestor's answer, so a hot
// endpoint such as /api/healthz costs the ingestor one request per interval
// however often it is probed.
const ingestorStatsTTL = time.Second

// newIngestorClient builds the client for the ingestor's stats API from the
// ingestorApi block and its environment variables. It returns nil, and logs
// why, when the URL or token is missing; the ingestor-backed fields then stay
// empty.
func newIngestorClient(cfg *Config) *ingestorapi.Client {
	var api *config.IngestorAPI
	if cfg != nil {
		api = cfg.IngestorAPI
	}
	if api.URLValue() == "" {
		log.Printf("[ingestor-stats] INGESTOR_API_URL and ingestorApi.url are not set: /api/perf/io, /api/perf/write-sources, /api/mqtt/status and healthz ingest liveness stay empty")
		return nil
	}
	c, err := ingestorapi.NewClient(api.URLValue(), api.TokenValue(), ingestorStatsTTL)
	if err != nil {
		log.Printf("[ingestor-stats] %v: the ingestor-backed fields stay empty", err)
		return nil
	}
	return c
}

// ingestorStats returns the ingestor's latest sample. ok is false when the
// ingestor is not configured, cannot be reached, or has produced no sample yet.
func (s *Server) ingestorStats(ctx context.Context) (st ingeststats.Stats, ok bool) {
	if s.ingestor == nil {
		return ingeststats.Stats{}, false
	}
	st, err := s.ingestor.Snapshot(ctx)
	return st, err == nil
}

// ingestorIOSample returns the ingestor's per-process I/O rates, or nil when
// there are none or the sample is older than IngestorStatsStaleThreshold (a dead
// ingestor must not show numbers as if it were live).
func (s *Server) ingestorIOSample(ctx context.Context) *ingeststats.IOSample {
	st, ok := s.ingestorStats(ctx)
	if !ok || st.ProcIO == nil {
		return nil
	}
	sampledAt, ok := st.SampleTime()
	if !ok || time.Since(sampledAt) > IngestorStatsStaleThreshold {
		return nil
	}
	return st.ProcIO
}

// ingestorSourceLiveness returns the per-MQTT-source receipt and write-path
// liveness (PR #1609 M1) for /api/healthz, or nil when the ingestor does not
// report it.
func (s *Server) ingestorSourceLiveness(ctx context.Context) map[string]ingeststats.SourceLiveness {
	st, ok := s.ingestorStats(ctx)
	if !ok {
		return nil
	}
	return st.SourceLiveness
}

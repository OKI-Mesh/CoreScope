package main

import (
	"fmt"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/httpserve"
	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
)

// StartStatsAPI serves the ingestor's live stats to the server when
// ingestorApi.listen (or INGESTOR_API_LISTEN) is set, and returns nil when it
// is not. It refuses to start without a token.
func StartStatsAPI(cfg *config.IngestorAPI, latest *ingestorapi.Latest) (*httpserve.Server, error) {
	listen := cfg.ListenValue()
	if listen == "" {
		return nil, nil
	}
	routes, err := ingestorapi.Routes(latest, cfg.TokenValue())
	if err != nil {
		return nil, fmt.Errorf("ingestorApi: set INTERNAL_API_TOKEN or ingestorApi.token: %w", err)
	}
	return httpserve.Start("stats API", listen, routes)
}

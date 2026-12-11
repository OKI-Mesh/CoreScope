package ingestorapi

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/OKI-Mesh/CoreScope/internal/bearer"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
	"github.com/go-chi/chi/v5"
)

// Routes returns the router for the stats API: GET /stats behind the bearer
// token, and GET /healthz open. token must not be empty.
func Routes(latest *Latest, token string) (http.Handler, error) {
	if token == "" {
		return nil, errors.New("ingestorapi: an empty token would leave the stats open")
	}
	r := chi.NewRouter()
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	r.Method(http.MethodGet, "/stats", bearer.Require(token, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		st, ok := latest.Load()
		if !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "no sample yet"})
			return
		}
		writeStats(w, st)
	})))
	return r, nil
}

func writeStats(w http.ResponseWriter, st ingeststats.Stats) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(st); err != nil {
		log.Printf("ingestorapi: writing stats: %v", err)
	}
}

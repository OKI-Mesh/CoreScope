package analyticsapi

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/OKI-Mesh/CoreScope/internal/bearer"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
	"github.com/go-chi/chi/v5"
)

// requestLimit caps a request body: 100000 keys of 64 hex characters.
const requestLimit = 8 << 20

// Handler serves the internal API.
type Handler struct {
	jobs  *Jobs
	token string
	ready func(ctx context.Context) error
	run   context.Context

	persistMultibyte func(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error)
}

// NewHandler builds the handler. token must not be empty. run is the context
// the deletes run under, normally the service's. ready is the readiness check
// behind GET /readyz.
// persistMultibyte stores a capability snapshot and is called under the
// request's context, since the write is a single statement.
func NewHandler(run context.Context, jobs *Jobs, token string, ready func(ctx context.Context) error,
	persistMultibyte func(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error)) (*Handler, error) {
	if token == "" {
		return nil, errors.New("analyticsapi: an empty token would leave the write endpoints open")
	}
	return &Handler{jobs: jobs, token: token, ready: ready, run: run, persistMultibyte: persistMultibyte}, nil
}

// Routes returns the router. /healthz and /readyz are open; /prune and
// /multibyte-caps need the bearer token.
func (h *Handler) Routes() http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	r.Get("/readyz", h.readyz)
	r.Group(func(r chi.Router) {
		r.Use(func(next http.Handler) http.Handler { return bearer.Require(h.token, next) })
		r.Post("/prune", h.submit)
		r.Get("/prune/{id}", h.status)
		r.Post("/multibyte-caps", h.multibyteCaps)
	})
	return r
}

func (h *Handler) readyz(w http.ResponseWriter, r *http.Request) {
	if h.ready != nil {
		if err := h.ready(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, Failure{Error: err.Error()})
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) submit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, requestLimit)
	var req Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, Failure{Error: "invalid JSON body"})
		return
	}
	id, err := h.jobs.Submit(h.run, req.Pubkeys)
	if err != nil {
		log.Printf("[prune] submit failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, Failure{Error: "could not accept the request"})
		return
	}
	log.Printf("[prune] accepted request %s for %d node(s)", id, len(req.Pubkeys))
	writeJSON(w, http.StatusAccepted, Accepted{ID: id})
}

func (h *Handler) multibyteCaps(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, requestLimit)
	var req MultibyteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, Failure{Error: "invalid JSON body"})
		return
	}
	res, err := h.persistMultibyte(r.Context(), req.Entries)
	if err != nil {
		log.Printf("[multibyte] persisting %d entries failed: %v", res.Read, err)
		writeJSON(w, http.StatusInternalServerError, Failure{Error: "could not store the capabilities"})
		return
	}
	if res.Updated > 0 {
		log.Printf("[multibyte] applied snapshot: %d entries (%d skipped); updated %d nodes", res.Read, res.Skipped, res.Updated)
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !ValidID(id) {
		writeJSON(w, http.StatusBadRequest, Failure{Error: "invalid id"})
		return
	}
	st, err := h.jobs.Get(id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, Failure{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[prune] writing response: %v", err)
	}
}

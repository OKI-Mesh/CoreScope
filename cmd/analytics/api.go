package main

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/analyticsapi"
	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/httpserve"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
)

// apiShutdownWait is how long shutdown waits for the HTTP server to drain.
const apiShutdownWait = 10 * time.Second

// InternalAPI is the running internal HTTP API.
type InternalAPI struct {
	server *httpserve.Server
	jobs   *analyticsapi.Jobs
}

// StartInternalAPI serves the internal API when internalApi.listen (or
// INTERNAL_API_LISTEN) is set and returns nil when it is not. It refuses to
// start without a token, because the API deletes nodes. Deletes keep the values
// of run but not its cancellation, so a shutdown signal does not cut one off;
// Stop waits for them to finish.
func StartInternalAPI(run context.Context, db *database.DB, cfg *config.InternalAPI, metrics *Metrics) (*InternalAPI, error) {
	listen := cfg.ListenValue()
	if listen == "" {
		return nil, nil
	}
	jobs := analyticsapi.NewJobs(func(ctx context.Context, pubkeys []string) (int64, error) {
		deleted, err := db.DeleteNodesByPubkeys(ctx, pubkeys)
		metrics.recordPrune(deleted, err)
		return deleted, err
	})
	persist := func(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error) {
		return snap.Persist(ctx, db)
	}
	handler, err := analyticsapi.NewHandler(context.WithoutCancel(run), jobs, cfg.TokenValue(), nil, persist)
	if err != nil {
		return nil, fmt.Errorf("internalApi: set INTERNAL_API_TOKEN or internalApi.token: %w", err)
	}
	server, err := httpserve.Start("internal API", listen, handler.Routes())
	if err != nil {
		return nil, err
	}
	return &InternalAPI{server: server, jobs: jobs}, nil
}

// Addr is the address the API is listening on.
func (a *InternalAPI) Addr() net.Addr { return a.server.Addr() }

// Stop stops accepting requests, then waits for running deletes to finish.
func (a *InternalAPI) Stop() {
	a.server.Stop(apiShutdownWait)
	a.jobs.Wait()
}

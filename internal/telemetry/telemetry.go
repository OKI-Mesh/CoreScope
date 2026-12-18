// Package telemetry serves a service's Prometheus metrics on a port of its own.
//
// The metrics port is separate from the public API port on purpose: the public
// port is what cloudflared and browsers reach, and metrics must never be on it.
// The port requires a bearer token, and compose publishes it on the address in
// METRICS_BIND (the WireGuard address when Prometheus is on another network).
package telemetry

import (
	"errors"
	"net/http"

	"github.com/OKI-Mesh/CoreScope/internal/bearer"
	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/httpserve"
	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRegistry returns a registry that already collects Go runtime and process
// metrics. The service's own collectors are registered on it.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// Start serves reg's metrics when the telemetry block (or TELEMETRY_LISTEN)
// sets an address, and returns nil when it does not. It refuses to start
// without a token, so metrics are never served open.
func Start(cfg *config.Telemetry, reg *prometheus.Registry) (*httpserve.Server, error) {
	listen := cfg.ListenValue()
	if listen == "" {
		return nil, nil
	}
	token := cfg.TokenValue()
	if token == "" {
		return nil, errors.New("telemetry: set TELEMETRY_TOKEN or telemetry.token; metrics are never served without a token")
	}
	r := chi.NewRouter()
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	r.Method(http.MethodGet, "/metrics", bearer.Require(token, promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})))
	return httpserve.Start("telemetry", listen, r)
}

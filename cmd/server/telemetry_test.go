package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/telemetry"
	"github.com/gorilla/mux"
	dto "github.com/prometheus/client_model/go"
)

func newMetricsServer(t *testing.T) (*Server, *mux.Router, func() []*dto.MetricFamily) {
	t.Helper()
	srv := NewServer(nil, &Config{}, NewHub())
	reg := telemetry.NewRegistry()
	srv.metrics = newServerMetrics(reg, srv)
	router := mux.NewRouter()
	router.Use(srv.metricsMiddleware)
	router.HandleFunc("/api/nodes/{pubkey}", func(w http.ResponseWriter, r *http.Request) {
		if mux.Vars(r)["pubkey"] == "missing" {
			http.Error(w, "no such node", http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte("{}"))
	}).Methods("GET")
	router.PathPrefix("/").HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("<html>")) })
	return srv, router, func() []*dto.MetricFamily {
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		return families
	}
}

func requestCount(families []*dto.MetricFamily, method, route, code string) float64 {
	for _, f := range families {
		if f.GetName() != "corescope_http_requests_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			if got["method"] == method && got["route"] == route && got["code"] == code {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestRequestsAreCountedByRouteTemplateNotByPath(t *testing.T) {
	_, router, gather := newMetricsServer(t)
	for _, path := range []string{"/api/nodes/aaaa", "/api/nodes/bbbb", "/api/nodes/missing", "/index.html", "/some/spa/page"} {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	families := gather()
	if got := requestCount(families, "GET", "/api/nodes/:pubkey", "200"); got != 2 {
		t.Errorf("200s on the node route = %v, want 2", got)
	}
	if got := requestCount(families, "GET", "/api/nodes/:pubkey", "404"); got != 1 {
		t.Errorf("404s on the node route = %v, want 1", got)
	}
	if got := requestCount(families, "GET", "static", "200"); got != 2 {
		t.Errorf("static pages = %v, want 2 under one label however many paths", got)
	}
}

func TestWebsocketUpgradesAreNotWrapped(t *testing.T) {
	_, router, gather := newMetricsServer(t)
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Upgrade", "websocket")
	router.ServeHTTP(httptest.NewRecorder(), req)
	if got := requestCount(gather(), "GET", "ws", "200"); got != 0 {
		t.Errorf("a websocket upgrade was counted: %v", got)
	}
}

func TestStoreCollectorReportsUptimeAndBuildWithoutAStore(t *testing.T) {
	_, _, gather := newMetricsServer(t)
	names := map[string]bool{}
	for _, f := range gather() {
		names[f.GetName()] = true
	}
	for _, want := range []string{"corescope_uptime_seconds", "corescope_build_info", "corescope_websocket_clients", "go_goroutines"} {
		if !names[want] {
			t.Errorf("missing metric %s", want)
		}
	}
}

func TestMetricsAreNotServedOnThePublicRouter(t *testing.T) {
	srv := NewServer(nil, &Config{}, NewHub())
	srv.metrics = newServerMetrics(telemetry.NewRegistry(), srv)
	router := mux.NewRouter()
	srv.RegisterRoutes(router)
	for _, path := range []string{"/metrics", "/api/metrics", "/debug/metrics"} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if strings.Contains(rec.Body.String(), "corescope_http_requests_total") || strings.Contains(rec.Body.String(), "go_goroutines") {
			t.Errorf("%s served metrics on the public router", path)
		}
	}
}

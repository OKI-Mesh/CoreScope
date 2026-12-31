package main

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
)

// normalizedRoute is the label for a request's route: the route template with
// {param} written as :param, or the path with hex ids replaced by :id when no
// template matched. It is the key /api/perf groups by and the "route" label of
// the Prometheus metrics, so both count the same endpoints.
func normalizedRoute(r *http.Request) string {
	key := r.URL.Path
	if route := mux.CurrentRoute(r); route != nil {
		if tmpl, err := route.GetPathTemplate(); err == nil {
			key = muxBraceParam.ReplaceAllString(tmpl, ":$1")
		}
	}
	if key == r.URL.Path {
		key = perfHexFallback.ReplaceAllString(key, ":id")
	}
	return key
}

// routeLabel bounds the cardinality of the "route" label: API routes by their
// normalized template, the websocket as "ws", and everything else (the UI's
// static files and fallback pages) as "static".
func routeLabel(r *http.Request) string {
	switch {
	case strings.HasPrefix(r.URL.Path, "/api/"):
		return normalizedRoute(r)
	case strings.HasPrefix(r.URL.Path, "/ws"):
		return "ws"
	}
	return "static"
}

// serverMetrics are the web server's Prometheus metrics.
type serverMetrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight prometheus.Gauge
}

// newServerMetrics creates the HTTP metrics and the collector over srv's store
// and websocket hub, and registers them on reg.
func newServerMetrics(reg *prometheus.Registry, srv *Server) *serverMetrics {
	m := &serverMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "corescope_http_requests_total",
			Help: "HTTP requests by method, route template and status code. Websocket upgrades are not counted.",
		}, []string{"method", "route", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "corescope_http_request_duration_seconds",
			Help:    "HTTP request latency by method and route template.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"method", "route"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "corescope_http_requests_in_flight",
			Help: "HTTP requests being served now.",
		}),
	}
	reg.MustRegister(m.requests, m.duration, m.inFlight, newStoreCollector(srv))
	return m
}

// statusWriter records the status code a handler writes. It forwards Flush and
// exposes the wrapped writer through Unwrap so http.ResponseController still
// reaches the real connection.
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// metricsMiddleware counts and times every request except websocket upgrades,
// whose connection it must not wrap.
func (s *Server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			next.ServeHTTP(w, r)
			return
		}
		m := s.metrics
		m.inFlight.Inc()
		defer m.inFlight.Dec()
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r)
		code := sw.code
		if code == 0 {
			code = http.StatusOK
		}
		route := routeLabel(r)
		m.requests.WithLabelValues(r.Method, route, strconv.Itoa(code)).Inc()
		m.duration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}

// storeCollector exposes the in-memory packet store and the websocket hub at
// scrape time.
type storeCollector struct {
	srv *Server

	packets      *prometheus.Desc
	observations *prometheus.Desc
	evicted      *prometheus.Desc
	inserts      *prometheus.Desc
	estimatedMB  *prometheus.Desc
	trackedMB    *prometheus.Desc
	maxMB        *prometheus.Desc
	loadComplete *prometheus.Desc
	loadProgress *prometheus.Desc
	loadFailed   *prometheus.Desc
	wsClients    *prometheus.Desc
	uptime       *prometheus.Desc
	buildInfo    *prometheus.Desc
}

func newStoreCollector(srv *Server) *storeCollector {
	d := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc("corescope_"+name, help, labels, nil)
	}
	return &storeCollector{
		srv:          srv,
		packets:      d("store_packets", "Transmissions held in the in-memory packet store."),
		observations: d("store_observations", "Observations held in the in-memory packet store."),
		evicted:      d("store_evicted_total", "Transmissions evicted from the in-memory store."),
		inserts:      d("store_inserts_total", "Transmissions added to the in-memory store since start."),
		estimatedMB:  d("store_estimated_memory_megabytes", "Estimated memory used by the packet store."),
		trackedMB:    d("store_tracked_memory_megabytes", "Tracked memory used by the packet store."),
		maxMB:        d("store_memory_limit_megabytes", "Configured packet store memory limit; 0 means none."),
		loadComplete: d("store_load_complete", "1 once the background load of the packet store has finished."),
		loadProgress: d("store_load_progress_percent", "Background load progress, 0 to 100."),
		loadFailed:   d("store_load_failed", "1 if the background load failed."),
		wsClients:    d("websocket_clients", "Connected websocket clients."),
		uptime:       d("uptime_seconds", "Seconds since the server started."),
		buildInfo:    d("build_info", "Always 1; the labels carry the version, commit and build time.", "version", "commit", "build_time"),
	}
}

// Describe implements prometheus.Collector.
func (c *storeCollector) Describe(ch chan<- *prometheus.Desc) {
	prometheus.DescribeByCollect(c, ch)
}

// Collect implements prometheus.Collector.
func (c *storeCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	flag := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}

	s := c.srv
	gauge(c.uptime, time.Since(s.startedAt).Seconds())
	gauge(c.buildInfo, 1, s.version, s.commit, s.buildTime)
	if s.hub != nil {
		gauge(c.wsClients, float64(s.hub.ClientCount()))
	}
	if s.store == nil {
		return
	}
	st := s.store.GetPerfStoreStatsTyped()
	gauge(c.packets, float64(st.TotalLoaded))
	gauge(c.observations, float64(st.TotalObservations))
	counter(c.evicted, float64(st.Evicted))
	counter(c.inserts, float64(st.Inserts))
	gauge(c.estimatedMB, st.EstimatedMB)
	gauge(c.trackedMB, st.TrackedMB)
	gauge(c.maxMB, float64(st.MaxMB))
	gauge(c.loadComplete, flag(st.BackgroundLoadComplete))
	gauge(c.loadProgress, float64(st.BackgroundLoadProgress))
	gauge(c.loadFailed, flag(st.BackgroundLoadFailed))
}

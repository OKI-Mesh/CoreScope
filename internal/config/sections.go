package config

import (
	"fmt"
	"os"
	"time"
)

// Retention controls how long data is kept. Zero disables a window unless the
// field says otherwise.
type Retention struct {
	ObserverDays int `json:"observerDays"`
	// ObserverPurgeDays hard-deletes observers that observerDays already
	// soft-deleted, once they are older than this and no observation,
	// metric or dropped-packet row still references them; 0 disables.
	// Only meaningful above observerDays and packetDays: below those the
	// reference guards keep every candidate row anyway.
	ObserverPurgeDays int `json:"observerPurgeDays"`
	MetricsDays       int `json:"metricsDays"`
	// PacketDays is the retention window for transmissions (#1283); 0 disables.
	PacketDays int `json:"packetDays"`
	// ClientRxDays is the retention window (by rx_at) for mobile client-RX
	// coverage rows in client_receptions and client_observers; 0 disables.
	ClientRxDays int `json:"clientRxDays"`
	// ClientRxObsDays is the retention window (by rx_at) for the diagnostic
	// client_rx_observations table; 0 disables. Shorter than clientRxDays:
	// this table is diagnostic, not archival.
	ClientRxObsDays int `json:"clientRxObsDays"`
	// ClientRfDays is the retention window (by sampled_at) for the
	// client_rf_samples table; 0 disables.
	ClientRfDays int `json:"clientRfDays"`
	// ClientRegionsDays is the retention window (by observed_at) for the
	// node_declared_regions table; 0 disables.
	ClientRegionsDays int `json:"clientRegionsDays"`
}

// DefaultActiveWindowHours is three missed adverts at the recommended
// 47-hour advert interval.
const DefaultActiveWindowHours = 141

// Nodes holds the settings that decide what a node is.
type Nodes struct {
	// ActiveWindowHours is how recently a node must have been heard to count
	// as active. Set it to a few advert intervals of your mesh: 3 missed
	// adverts at 47 hours is 141. 0 means the default; the minimum is 1.
	ActiveWindowHours int `json:"activeWindowHours"`
}

// ActiveWindow is how recently a node must have been heard to count as
// active. A nil Nodes or an unset value gives the default.
func (n *Nodes) ActiveWindow() time.Duration {
	if n == nil || n.ActiveWindowHours == 0 {
		return DefaultActiveWindowHours * time.Hour
	}
	return time.Duration(n.ActiveWindowHours) * time.Hour
}

// Validate rejects a negative window.
func (n *Nodes) Validate() error {
	if n != nil && n.ActiveWindowHours < 0 {
		return fmt.Errorf("nodes.activeWindowHours is %d: it must be at least 1, or 0 for the default of %d", n.ActiveWindowHours, DefaultActiveWindowHours)
	}
	return nil
}

// Runtime holds Go runtime tuning knobs (#1010).
type Runtime struct {
	// MaxMemoryMB is the soft memory limit (GOMEMLIMIT) in MiB applied via
	// runtime/debug.SetMemoryLimit at startup. The GOMEMLIMIT environment
	// variable, when set, takes precedence over this value. 0 means no limit
	// is applied and default Go runtime behavior is preserved.
	MaxMemoryMB int `json:"maxMemoryMB"`
}

// ClientRxCoverage gates the opt-in mobile client-RX coverage feature.
type ClientRxCoverage struct {
	Enabled bool `json:"enabled"`
}

const (
	defaultRollupInterval         = time.Hour
	defaultNeighborInterval       = 15 * time.Minute
	defaultNodeRegionsInterval    = time.Minute
	defaultScopeAuditInterval     = 5 * time.Minute
	defaultScopeAuditWeekInterval = time.Hour
	defaultRetentionInterval      = 24 * time.Hour
)

// Jobs sets how often cmd/analytics runs each periodic job. A missing or zero
// interval means the default. Not to be confused with the server's "analytics"
// block, which sets its in-memory recompute intervals.
type Jobs struct {
	// RollupInterval is how often the whole rollup window is rebuilt (1h).
	RollupInterval Duration `json:"rollupInterval,omitempty"`
	// NeighborInterval is how often today's neighbor links are rebuilt (15m).
	NeighborInterval Duration `json:"neighborInterval,omitempty"`
	// NodeRegionsInterval is how often node_regions is refreshed from the
	// latest adverts (1m).
	NodeRegionsInterval Duration `json:"nodeRegionsInterval,omitempty"`
	// ScopeAuditInterval is how often the one hour and 24 hour scope audits are
	// recomputed (5m).
	ScopeAuditInterval Duration `json:"scopeAuditInterval,omitempty"`
	// ScopeAuditWeekInterval is how often the seven day scope audit is
	// recomputed (1h). It reads a week of hops, which costs an order of
	// magnitude more than the others.
	ScopeAuditWeekInterval Duration `json:"scopeAuditWeekInterval,omitempty"`
	// RetentionInterval is how often rows older than the retention windows are
	// deleted (24h). The packet prune also runs once at the end of a one-shot
	// run.
	RetentionInterval Duration `json:"retentionInterval,omitempty"`

	// Deprecated: use rollupInterval. Whole seconds; read only when the
	// duration key is absent.
	RollupIntervalSec int `json:"rollupIntervalSec,omitempty"`
	// Deprecated: use neighborInterval.
	NeighborIntervalSec int `json:"neighborIntervalSec,omitempty"`
	// Deprecated: use nodeRegionsInterval.
	NodeRegionsIntervalSec int `json:"nodeRegionsIntervalSec,omitempty"`
}

// legacySeconds returns the interval from a deprecated seconds key when the
// duration key is not set.
func legacySeconds(current Duration, seconds int) Duration {
	if current == 0 && seconds > 0 {
		return Duration(time.Duration(seconds) * time.Second)
	}
	return current
}

// Deprecations names each deprecated key the section sets, with its
// replacement, for the startup log.
func (j *Jobs) Deprecations() []string {
	if j == nil {
		return nil
	}
	var out []string
	for _, k := range []struct {
		set              bool
		old, replacement string
	}{
		{j.RollupIntervalSec != 0, "jobs.rollupIntervalSec", "jobs.rollupInterval"},
		{j.NeighborIntervalSec != 0, "jobs.neighborIntervalSec", "jobs.neighborInterval"},
		{j.NodeRegionsIntervalSec != 0, "jobs.nodeRegionsIntervalSec", "jobs.nodeRegionsInterval"},
	} {
		if k.set {
			out = append(out, fmt.Sprintf("config: %q is deprecated, use %q with a duration such as \"15m\"", k.old, k.replacement))
		}
	}
	return out
}

// Schedule is how often each job runs.
type Schedule struct {
	Rollup      time.Duration
	Neighbors   time.Duration
	NodeRegions time.Duration
	// ScopeAudit covers the one hour and 24 hour windows, ScopeAuditWeek the
	// seven day one.
	ScopeAudit     time.Duration
	ScopeAuditWeek time.Duration
	// Retention is how often old rows are deleted.
	Retention time.Duration
}

// Schedule returns the intervals with the default for any that is not set. It
// is safe to call on a nil *Jobs.
func (j *Jobs) Schedule() Schedule {
	s := Schedule{Rollup: defaultRollupInterval, Neighbors: defaultNeighborInterval, NodeRegions: defaultNodeRegionsInterval,
		ScopeAudit: defaultScopeAuditInterval, ScopeAuditWeek: defaultScopeAuditWeekInterval, Retention: defaultRetentionInterval}
	if j == nil {
		return s
	}
	if d := legacySeconds(j.RollupInterval, j.RollupIntervalSec); d > 0 {
		s.Rollup = d.Std()
	}
	if d := legacySeconds(j.NeighborInterval, j.NeighborIntervalSec); d > 0 {
		s.Neighbors = d.Std()
	}
	if d := legacySeconds(j.NodeRegionsInterval, j.NodeRegionsIntervalSec); d > 0 {
		s.NodeRegions = d.Std()
	}
	if j.ScopeAuditInterval > 0 {
		s.ScopeAudit = j.ScopeAuditInterval.Std()
	}
	if j.ScopeAuditWeekInterval > 0 {
		s.ScopeAuditWeek = j.ScopeAuditWeekInterval.Std()
	}
	if j.RetentionInterval > 0 {
		s.Retention = j.RetentionInterval.Std()
	}
	return s
}

// Validate rejects negative intervals.
func (j *Jobs) Validate() error {
	if j == nil {
		return nil
	}
	for name, d := range map[string]Duration{
		"rollupInterval": j.RollupInterval, "neighborInterval": j.NeighborInterval, "nodeRegionsInterval": j.NodeRegionsInterval,
		"scopeAuditInterval": j.ScopeAuditInterval, "scopeAuditWeekInterval": j.ScopeAuditWeekInterval, "retentionInterval": j.RetentionInterval,
		"rollupIntervalSec": Duration(j.RollupIntervalSec), "neighborIntervalSec": Duration(j.NeighborIntervalSec), "nodeRegionsIntervalSec": Duration(j.NodeRegionsIntervalSec),
	} {
		if d < 0 {
			return fmt.Errorf("jobs.%s is %s: an interval cannot be negative", name, d.Std())
		}
	}
	return nil
}

// InternalAPI is how the server reaches the analytics service. Analytics
// listens on Listen and the server calls URL; both share the bearer token.
// Each value can come from the environment instead, which wins over the file,
// so a compose deployment needs no config.json for it.
type InternalAPI struct {
	// Listen is the address analytics serves on, such as ":8081". Empty means
	// analytics does not serve the API and the server's prune confirm answers
	// 503. Environment: INTERNAL_API_LISTEN.
	Listen string `json:"listen,omitempty"`
	// URL is the base URL the server calls, such as "http://analytics:8081".
	// Environment: INTERNAL_API_URL.
	URL string `json:"url,omitempty"`
	// Token is the shared bearer token. Environment: INTERNAL_API_TOKEN, so the
	// secret can stay out of the file.
	Token string `json:"token,omitempty"`
}

// ListenValue returns the listen address, from the environment first.
func (a *InternalAPI) ListenValue() string {
	return fromEnvThenFile("INTERNAL_API_LISTEN", a, func(a *InternalAPI) string { return a.Listen })
}

// URLValue returns the analytics base URL, from the environment first.
func (a *InternalAPI) URLValue() string {
	return fromEnvThenFile("INTERNAL_API_URL", a, func(a *InternalAPI) string { return a.URL })
}

// TokenValue returns the bearer token, from the environment first.
func (a *InternalAPI) TokenValue() string {
	return fromEnvThenFile("INTERNAL_API_TOKEN", a, func(a *InternalAPI) string { return a.Token })
}

// IngestorAPI is how the server reaches the ingestor's live stats. The ingestor
// listens on Listen and the server calls URL, with the same bearer token the
// analytics API uses. Each value can come from the environment, which wins over
// the file.
type IngestorAPI struct {
	// Listen is the address the ingestor serves its stats on, such as ":8082".
	// Empty means it serves none, and the server's perf, MQTT status and
	// healthz ingest fields stay empty. Environment: INGESTOR_API_LISTEN.
	Listen string `json:"listen,omitempty"`
	// URL is the base URL the server calls, such as "http://ingestor:8082".
	// Environment: INGESTOR_API_URL.
	URL string `json:"url,omitempty"`
	// Token is the shared bearer token. Environment: INTERNAL_API_TOKEN, the
	// same variable the analytics API reads.
	Token string `json:"token,omitempty"`
}

// ListenValue returns the listen address, from the environment first.
func (a *IngestorAPI) ListenValue() string {
	return fromEnvThenFile("INGESTOR_API_LISTEN", a, func(a *IngestorAPI) string { return a.Listen })
}

// URLValue returns the ingestor base URL, from the environment first.
func (a *IngestorAPI) URLValue() string {
	return fromEnvThenFile("INGESTOR_API_URL", a, func(a *IngestorAPI) string { return a.URL })
}

// TokenValue returns the bearer token, from the environment first.
func (a *IngestorAPI) TokenValue() string {
	return fromEnvThenFile("INTERNAL_API_TOKEN", a, func(a *IngestorAPI) string { return a.Token })
}

// Telemetry is where a service serves its Prometheus metrics. Each service
// listens on its own port, which must never be one that cloudflared or any
// other public route reaches. Each value can come from the environment, which
// wins over the file.
type Telemetry struct {
	// Listen is the address the metrics are served on, such as ":9101". Empty
	// means the service serves no metrics. Environment: TELEMETRY_LISTEN.
	Listen string `json:"listen,omitempty"`
	// Token is the bearer token Prometheus must send. One token covers every
	// service and the Caddy proxy. Environment: TELEMETRY_TOKEN.
	Token string `json:"token,omitempty"`
}

// ListenValue returns the listen address, from the environment first.
func (t *Telemetry) ListenValue() string {
	return fromEnvThenFile("TELEMETRY_LISTEN", t, func(t *Telemetry) string { return t.Listen })
}

// TokenValue returns the bearer token, from the environment first.
func (t *Telemetry) TokenValue() string {
	return fromEnvThenFile("TELEMETRY_TOKEN", t, func(t *Telemetry) string { return t.Token })
}

// fromEnvThenFile returns the environment variable when it is set, otherwise
// the value fromFile reads from block, or "" when block is nil.
func fromEnvThenFile[T any](env string, block *T, fromFile func(*T) string) string {
	if v := os.Getenv(env); v != "" {
		return v
	}
	if block == nil {
		return ""
	}
	return fromFile(block)
}

package neighbors

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

// DefaultMaxAgeDays is how many UTC days of stored links a graph covers when the
// configuration does not say.
const DefaultMaxAgeDays = 7

// Settings is the neighborGraph section of config.json, read by the server and
// the ingestor alike so that both build their graph over the same window.
type Settings struct {
	// MaxAgeDays is how many UTC days of stored links the graph covers, today
	// included. 0 means DefaultMaxAgeDays.
	MaxAgeDays int `json:"maxAgeDays"`
	// MaxEdgeKm is the geo-implausibility threshold in km. 0 means
	// DefaultMaxEdgeKm; a negative value turns the filter off.
	MaxEdgeKm float64 `json:"maxEdgeKm"`
	// CacheRecomputeIntervalSeconds is how often the server rebuilds the default
	// shape of the neighbor-graph response. 0 means the server's default. The
	// ingestor ignores it.
	CacheRecomputeIntervalSeconds int `json:"cacheRecomputeIntervalSeconds,omitempty"`
}

// Days is how many UTC days the graph covers.
func (s *Settings) Days() int {
	if s == nil || s.MaxAgeDays <= 0 {
		return DefaultMaxAgeDays
	}
	return s.MaxAgeDays
}

// EdgeKm is the distance beyond which an edge between two positioned nodes is
// rejected, 0 when the filter is off.
func (s *Settings) EdgeKm() float64 {
	switch {
	case s == nil || s.MaxEdgeKm == 0:
		return DefaultMaxEdgeKm
	case s.MaxEdgeKm < 0:
		return 0
	}
	return s.MaxEdgeKm
}

// Window is the span of stored links the graph covers as of now: Days() UTC days
// ending with today. from is the first day and to the day after the last, which
// is how ListNeighborLinks takes a range.
func (s *Settings) Window(now time.Time) (from, to time.Time) {
	today := now.UTC().Truncate(24 * time.Hour)
	return today.AddDate(0, 0, -(s.Days() - 1)), today.AddDate(0, 0, 1)
}

// Options are the graph options these settings give. trust is the path-trust
// threshold and log, when not nil, receives each disambiguation decision.
func (s *Settings) Options(trust *packetpath.TrustConfig, log func(prefix, message string)) Options {
	return Options{MaxEdgeKm: s.EdgeKm(), PathTrust: trust, Log: log}
}

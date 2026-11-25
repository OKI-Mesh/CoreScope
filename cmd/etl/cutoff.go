package main

import (
	"fmt"
	"time"
)

// Cutoff is the -since window: a transmission loads only if it was last heard
// at or after the cutoff, the same rule the retention prune applies
// (COALESCE(last_seen, first_seen) >= cutoff). The zero Cutoff loads everything.
type Cutoff struct {
	since time.Time
	set   bool
}

// ParseCutoff reads the -since flag. The empty string is no cutoff. A cutoff
// must be a UTC midnight: it becomes the prune watermark
// (rollup_state.rolled_through), and the day-grain rollups recompute whole days.
func ParseCutoff(value string) (Cutoff, error) {
	if value == "" {
		return Cutoff{}, nil
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return Cutoff{}, fmt.Errorf("-since %q: %w", value, err)
	}
	since := parsed.UTC()
	midnight := time.Date(since.Year(), since.Month(), since.Day(), 0, 0, 0, 0, time.UTC)
	if !since.Equal(midnight) {
		return Cutoff{}, fmt.Errorf("-since %q is not a UTC midnight (try %s)", value, midnight.Format(time.RFC3339))
	}
	return Cutoff{since: since, set: true}, nil
}

// IsSet reports whether the load is limited to a window.
func (c Cutoff) IsSet() bool {
	return c.set
}

// Boundary is the first instant the load keeps whole. Hours before it are rolled
// up by the ETL, hours from it on are left to the rollup job.
func (c Cutoff) Boundary() time.Time {
	return c.since
}

// Keeps reports whether a transmission last heard at lastSeen is loaded.
func (c Cutoff) Keeps(lastSeen time.Time) bool {
	return !c.set || !lastSeen.Before(c.since)
}

func (c Cutoff) String() string {
	if !c.set {
		return "none (every transmission loads)"
	}
	return c.since.Format(time.RFC3339)
}

// utcHour is the UTC hour t falls in, the form the rollup maps are keyed by.
func utcHour(t time.Time) time.Time {
	return t.UTC().Truncate(time.Hour)
}

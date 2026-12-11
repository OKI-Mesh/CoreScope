package observers

import "time"

// DefaultStaleDays is how long an observer may stay silent before it is hidden,
// when the configuration does not say.
const DefaultStaleDays = 14

// Retention is the two stages of observer retention. An observer that has not
// sent data for StaleDays is marked inactive (a soft delete that keeps the
// observations and metrics pointing at it joinable); an inactive observer that
// has been silent for PurgeDays and that nothing references any more is
// deleted for good. The zero value keeps every observer.
type Retention struct {
	// StaleDays is the silence after which an observer is marked inactive. Zero
	// or negative never hides one.
	StaleDays int
	// PurgeDays is the silence after which an inactive, unreferenced observer is
	// deleted. Zero or negative disables the purge.
	PurgeDays int
}

// NewRetention reads the retention.observerDays and retention.observerPurgeDays
// settings. observerDays 0 means unset and gives DefaultStaleDays; -1 (or any
// negative) keeps silent observers forever. observerPurgeDays 0 or negative
// disables the purge.
func NewRetention(observerDays, observerPurgeDays int) Retention {
	r := Retention{StaleDays: observerDays, PurgeDays: max(observerPurgeDays, 0)}
	switch {
	case observerDays == 0:
		r.StaleDays = DefaultStaleDays
	case observerDays < 0:
		r.StaleDays = 0
	}
	return r
}

// StaleCutoff is the instant before which an observer's last data makes it
// stale, and false when observers are never hidden.
func (r Retention) StaleCutoff(now time.Time) (time.Time, bool) {
	if r.StaleDays <= 0 {
		return time.Time{}, false
	}
	return now.UTC().AddDate(0, 0, -r.StaleDays), true
}

// PurgeCutoff is the instant before which an inactive observer may be deleted,
// and false when the purge is off.
func (r Retention) PurgeCutoff(now time.Time) (time.Time, bool) {
	if r.PurgeDays <= 0 {
		return time.Time{}, false
	}
	return now.UTC().AddDate(0, 0, -r.PurgeDays), true
}

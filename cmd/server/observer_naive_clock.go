package main

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// applyObserverNaiveClock populates the four clock_* fields on an api.Observer
// from the observer's naive-clock state as of now. The decay rule is
// observers.Observer.NaiveClock: an event older than observers.NaiveClockWindow
// is absent, so the chip and banner clear without a background sweep.
//
// Issue #1478.
func applyObserverNaiveClock(resp *api.Observer, o *observers.Observer, now time.Time) {
	clock := o.NaiveClock(now)
	if !clock.Active {
		return
	}
	resp.ClockNaive = true
	if clock.SkewSeconds != nil {
		v := int(*clock.SkewSeconds)
		resp.ClockSkewSeconds = &v
	}
	resp.ClockSkewCount24h = clock.Count24h
	resp.ClockLastNaiveAt = types.NewWireTimeSecondsPtr(clock.LastAt)
}

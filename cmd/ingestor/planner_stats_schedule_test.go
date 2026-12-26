package main

import (
	"testing"
	"time"
)

// TestPlannerStatsScheduleNoRefreshAtStart guards #265: starting the schedule
// must not run a refresh (ANALYZE). Only ensure runs at start; refresh waits
// for the first tick.
func TestPlannerStatsScheduleNoRefreshAtStart(t *testing.T) {
	var ensures, refreshes int
	tick := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		runPlannerStatsSchedule(
			func() bool { ensures++; return false },
			func() bool { refreshes++; return true },
			tick,
		)
		close(done)
	}()

	close(tick) // no ticks at all: a process that never reaches its first day
	<-done

	if ensures != 1 {
		t.Fatalf("ensure ran %d times, want 1", ensures)
	}
	if refreshes != 0 {
		t.Fatalf("refresh ran %d times with no tick, want 0 (a startup ANALYZE stalls ingest, #265)", refreshes)
	}
}

// TestPlannerStatsScheduleRefreshesPerTick: each tick refreshes once, and
// ensure still runs exactly once.
func TestPlannerStatsScheduleRefreshesPerTick(t *testing.T) {
	var ensures, refreshes int
	tick := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		runPlannerStatsSchedule(
			func() bool { ensures++; return false },
			func() bool { refreshes++; return true },
			tick,
		)
		close(done)
	}()

	for i := 0; i < 3; i++ {
		tick <- time.Now()
	}
	close(tick)
	<-done

	if ensures != 1 || refreshes != 3 {
		t.Fatalf("ensure=%d refresh=%d, want ensure=1 refresh=3", ensures, refreshes)
	}
}

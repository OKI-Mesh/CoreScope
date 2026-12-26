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

// TestNextPlannerStatsRefresh: the next Sunday 08:00 UTC strictly after now,
// whatever the input's time zone (#265).
func TestNextPlannerStatsRefresh(t *testing.T) {
	utc := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	chicago := time.FixedZone("CST", -6*3600)
	cases := []struct {
		name string
		now  time.Time
		want string
	}{
		{"midweek", utc("2026-12-23T15:00:00Z"), "2026-12-27T08:00:00Z"}, // Wednesday
		{"saturday night", utc("2026-12-26T23:59:59Z"), "2026-12-27T08:00:00Z"},
		{"sunday before slot", utc("2026-12-27T07:59:59Z"), "2026-12-27T08:00:00Z"},
		{"exactly at slot", utc("2026-12-27T08:00:00Z"), "2027-01-03T08:00:00Z"},
		{"sunday after slot", utc("2026-12-27T08:00:01Z"), "2027-01-03T08:00:00Z"},
		{"month and year rollover", utc("2026-12-30T12:00:00Z"), "2027-01-03T08:00:00Z"},
		// Saturday 21:00 CST is Sunday 03:00 UTC: the slot is that same UTC Sunday.
		{"non-UTC input", time.Date(2026, 12, 26, 21, 0, 0, 0, chicago), "2026-12-27T08:00:00Z"},
	}
	for _, c := range cases {
		got := nextPlannerStatsRefresh(c.now)
		if want := utc(c.want); !got.Equal(want) {
			t.Errorf("%s: next(%v) = %v, want %v", c.name, c.now, got, want)
		}
		if got.Location() != time.UTC {
			t.Errorf("%s: result in %v, want UTC", c.name, got.Location())
		}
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

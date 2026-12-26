package main

import (
	"sync"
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
		{"sub-second before slot", utc("2026-12-27T07:59:59.999999999Z"), "2026-12-27T08:00:00Z"},
		{"sub-second after slot", utc("2026-12-27T08:00:00.000000001Z"), "2027-01-03T08:00:00Z"},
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

// fakeClock drives plannerStatsTickLoop: sleep advances the clock, and a
// scripted step can move it (backward, for an NTP correction) after a fire.
// The loop keeps running after each send, so the test and the loop goroutine
// touch the clock concurrently: every access holds mu.
type fakeClock struct {
	mu       sync.Mutex
	t        time.Time
	maxSleep time.Duration
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) sleep(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > c.maxSleep {
		c.maxSleep = d
	}
	c.t = c.t.Add(d)
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func (c *fakeClock) longestSleep() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxSleep
}

// TestPlannerStatsTickLoopFiresEachSlotOnce: two consecutive Sundays fire, at
// their slots, with every sleep bounded by plannerStatsMaxSleep (#265).
func TestPlannerStatsTickLoopFiresEachSlotOnce(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)} // Wednesday
	ch := make(chan time.Time)
	go plannerStatsTickLoop(clk.now, clk.sleep, ch)

	first, second := <-ch, <-ch
	if want := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC); !first.Equal(want) {
		t.Fatalf("first fire %v, want %v", first, want)
	}
	if want := time.Date(2027, 1, 3, 8, 0, 0, 0, time.UTC); !second.Equal(want) {
		t.Fatalf("second fire %v, want %v (one week later, nothing in between)", second, want)
	}
	if d := clk.longestSleep(); d > plannerStatsMaxSleep {
		t.Fatalf("slept %v in one call, max %v", d, plannerStatsMaxSleep)
	}
}

// TestPlannerStatsTickLoopClockStepBackDoesNotRefire: the wall clock steps
// back across the slot right after a fire (NTP correction). The loop must wait
// for the NEXT week's slot, not re-fire this one: a re-fire is a second 15
// minute ANALYZE back to back (Gemini review on #266).
func TestPlannerStatsTickLoopClockStepBackDoesNotRefire(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 12, 27, 7, 30, 0, 0, time.UTC)}
	ch := make(chan time.Time)
	go plannerStatsTickLoop(clk.now, clk.sleep, ch)

	first := <-ch
	clk.set(first.Add(-10 * time.Minute)) // stepped back to 07:50, before the slot it just fired
	second := <-ch
	if want := time.Date(2027, 1, 3, 8, 0, 0, 0, time.UTC); !second.Equal(want) {
		t.Fatalf("after a clock step back, next fire %v, want %v", second, want)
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

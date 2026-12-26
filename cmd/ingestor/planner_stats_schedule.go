package main

import "time"

// The routine planner statistics refresh runs once a week, at a fixed UTC
// weekday and hour (#265).
//
// Fixed wall-clock time, not "every N hours since start": an interval timer
// restarts with the process, so a deployment that restarts more often than
// the interval would never refresh. A wall-clock slot fires whenever the
// process is up at that moment, however recently it started.
//
// Sunday 08:00 UTC: the quietest hour of the day on the OKI feed (about a
// third of peak, measured over 48 h of observations). ANALYZE holds the single
// write connection for its whole run (15m44s on prod's 50.9 GB database), so
// ingest queues in the buffer meanwhile; the quietest hour queues the least.
const (
	plannerStatsRefreshWeekday = time.Sunday
	plannerStatsRefreshHourUTC = 8
)

// nextPlannerStatsRefresh returns the first refresh slot strictly after now.
func nextPlannerStatsRefresh(now time.Time) time.Time {
	now = now.UTC()
	slot := time.Date(now.Year(), now.Month(), now.Day(), plannerStatsRefreshHourUTC, 0, 0, 0, time.UTC)
	days := (int(plannerStatsRefreshWeekday) - int(now.Weekday()) + 7) % 7
	slot = slot.AddDate(0, 0, days)
	if !slot.After(now) {
		slot = slot.AddDate(0, 0, 7)
	}
	return slot
}

// plannerStatsTicks sends on the returned channel at each refresh slot. It
// never closes; the receiver runs for the life of the process.
func plannerStatsTicks() <-chan time.Time {
	ch := make(chan time.Time)
	go func() {
		for {
			time.Sleep(time.Until(nextPlannerStatsRefresh(time.Now())))
			ch <- time.Now()
		}
	}()
	return ch
}

// runPlannerStatsSchedule drives planner statistics (#2058, #265).
//
// ensure runs once, at start: it builds statistics only on a database that has
// none (Store.EnsurePlannerStats), so a restart of a database that already has
// them costs one sqlite_master lookup.
//
// refresh runs on each tick and NEVER at start. The old schedule also ran a
// refresh 2 minutes after every start. ANALYZE holds the store's only write
// connection for its whole run, and on prod's 50.9 GB database with a cold
// cache that was over 13 minutes, so every deploy or restart stalled all ingest
// writes for that long (#265, Incident #264). Statistics persist in
// sqlite_stat1 across restarts, so nothing needs them rebuilt at start.
//
// Returns when tick is closed.
func runPlannerStatsSchedule(ensure func() bool, refresh func() bool, tick <-chan time.Time) {
	ensure()
	for range tick {
		refresh()
	}
}

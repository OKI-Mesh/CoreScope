package main

import "time"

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

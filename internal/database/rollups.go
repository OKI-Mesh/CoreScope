package database

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/jackc/pgx/v5"
)

// rollupName is the rollup_state row for the hourly rollups.
const rollupName = "hourly"

// RollupLockKey is the advisory lock that lets one rollup transaction run at a
// time. It is an arbitrary constant; no other code in CoreScope takes advisory
// locks. Each transaction takes it with pg_try_advisory_xact_lock, so Postgres
// drops it at commit or rollback.
const RollupLockKey int64 = 0x436f7265526f6c6c

// RollupWindowDays is how many whole UTC days the watermark trails today. Hours
// before the watermark are final; the window absorbs late observations and
// late-resolving hops. It must stay shorter than retention.packetDays.
const RollupWindowDays = 7

// RollupOptions are the settings the rollups need from the application.
type RollupOptions struct {
	// ActiveWindow is how recently a node must have been heard to count as
	// active in the daily network snapshots. It must be positive. The server's
	// /api/stats uses 7 days.
	ActiveWindow time.Duration
	// ForeignBufferMeters is the buffer around the home regions inside which a
	// node is not foreign: the geofilter's bufferKm in metres. Zero means the
	// regions themselves.
	ForeignBufferMeters float64
}

// RollupRun describes one run of the hourly rollup.
type RollupRun struct {
	// Skipped is true when another runner held the lock; nothing else is set.
	Skipped bool
	// CreatedState is true when the run created the rollup_state row.
	CreatedState bool
	// From and To bound the hours that were recomputed: [From, To).
	From, To time.Time
	// Days is how many UTC days were recomputed, each in its own transaction.
	Days int
	// RolledThrough is the watermark after the run.
	RolledThrough time.Time
	Duration      time.Duration
}

// lockedTx runs fn in one transaction that holds the rollup lock. held is false
// when another transaction has the lock; fn is then not called and nothing
// changes.
func (db *DB) lockedTx(ctx context.Context, fn func(q *pgdb.Queries) error) (held bool, err error) {
	err = db.q.InTx(ctx, func(q *pgdb.Queries) error {
		locked, err := q.TryRollupXactLock(ctx, RollupLockKey)
		if err != nil {
			return fmt.Errorf("rollup lock: %w", err)
		}
		if !locked {
			return nil
		}
		held = true
		return fn(q)
	})
	return held, err
}

// RollupWatermark returns rollup_state.rolled_through. found is false when the
// row does not exist yet.
func (db *DB) RollupWatermark(ctx context.Context) (through time.Time, found bool, err error) {
	t, err := db.q.GetRollupWatermark(ctx, rollupName)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("rollup watermark: %w", err)
	}
	return t.UTC(), true, nil
}

// RaiseRollupWatermark creates the watermark or moves it forward to through,
// which must be a whole UTC hour. It never moves it back.
func (db *DB) RaiseRollupWatermark(ctx context.Context, through time.Time) error {
	err := db.q.RaiseRollupWatermark(ctx, pgdb.RaiseRollupWatermarkParams{Name: rollupName, RolledThrough: through})
	if err != nil {
		return fmt.Errorf("raise rollup watermark: %w", err)
	}
	return nil
}

// RunHourlyRollup recomputes the hourly rollups from the raw rows, for every
// hour from the watermark through the hour containing now, one UTC day per
// transaction, then advances the watermark to RollupWindowDays before today.
// The recompute deletes and rebuilds, so running it twice gives the same rows.
//
// Every transaction takes the rollup lock first. If another runner holds it,
// the run stops and returns Skipped with no error; what it had finished stays.
// If the rollup_state row is missing (a fresh install, no ETL seed), the run
// creates it at the UTC day of the oldest transmission, or today when there
// are none.
func (db *DB) RunHourlyRollup(ctx context.Context, now time.Time, opts RollupOptions) (RollupRun, error) {
	started := time.Now()
	now = now.UTC()
	var run RollupRun
	if opts.ActiveWindow <= 0 || opts.ForeignBufferMeters < 0 {
		return run, fmt.Errorf("rollup options: active window %s and foreign buffer %g m must be positive and not negative", opts.ActiveWindow, opts.ForeignBufferMeters)
	}
	err := db.rollup(ctx, &run, now, opts)
	run.Duration = time.Since(started)
	return run, err
}

func (db *DB) rollup(ctx context.Context, run *RollupRun, now time.Time, opts RollupOptions) error {
	var through time.Time
	held, err := db.lockedTx(ctx, func(q *pgdb.Queries) error {
		var err error
		through, err = q.GetRollupWatermark(ctx, rollupName)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			through = utcDay(now)
			first, err := q.OldestTransmissionTime(ctx)
			if err == nil {
				through = utcDay(first)
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("rollup: oldest transmission: %w", err)
			}
			if err := q.RaiseRollupWatermark(ctx, pgdb.RaiseRollupWatermarkParams{Name: rollupName, RolledThrough: through}); err != nil {
				return fmt.Errorf("rollup: create watermark: %w", err)
			}
			run.CreatedState = true
		case err != nil:
			return fmt.Errorf("rollup: read watermark: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !held {
		*run = RollupRun{Skipped: true}
		return nil
	}
	through = through.UTC()
	if !through.Equal(utcDay(through)) {
		// The day tables recompute whole days; from a watermark inside a day they
		// would overwrite hours whose raw rows may already be pruned.
		return fmt.Errorf("rollup: the watermark %s is not a UTC midnight", through.Format(time.RFC3339))
	}

	end := now.Truncate(time.Hour).Add(time.Hour)
	run.From, run.To = through, end
	for from := through; from.Before(end); {
		to := utcDay(from).AddDate(0, 0, 1)
		if to.After(end) {
			to = end
		}
		held, err := db.lockedTx(ctx, func(q *pgdb.Queries) error { return recomputeHours(ctx, q, from, to, opts) })
		if err != nil {
			return err
		}
		if !held {
			run.Skipped = true
			return nil
		}
		run.Days++
		from = to
	}

	run.RolledThrough = through
	held, err = db.lockedTx(ctx, func(q *pgdb.Queries) error {
		if err := snapshotDay(ctx, q, now, opts); err != nil {
			return err
		}
		if target := utcDay(now).AddDate(0, 0, -RollupWindowDays); target.After(through) {
			if err := q.RaiseRollupWatermark(ctx, pgdb.RaiseRollupWatermarkParams{Name: rollupName, RolledThrough: target}); err != nil {
				return fmt.Errorf("rollup: advance watermark: %w", err)
			}
			run.RolledThrough = target
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !held {
		run.Skipped = true
	}
	return nil
}

// NetworkBackfill is what BackfillNetworkHistory did.
type NetworkBackfill struct {
	// Skipped is true when another runner held the rollup lock.
	Skipped bool
	// Before is the day the estimates stop short of: the first real snapshot, or
	// today when there is none.
	Before time.Time
}

// BackfillNetworkHistory estimates the daily network-size snapshots for the
// days before the first real one, from the node and advert rollups, so a
// database moved from SQLite has a history of the network instead of starting
// at the cutover. Only days on which an ADVERT was heard and that have no row
// get one; the rows are marked estimated. Run it after the rollup has filled
// node_stats_daily and observer_heard_daily. Running it twice changes nothing.
func (db *DB) BackfillNetworkHistory(ctx context.Context, now time.Time, opts RollupOptions) (NetworkBackfill, error) {
	var out NetworkBackfill
	if opts.ActiveWindow < time.Second {
		return out, fmt.Errorf("network backfill: active window %s is shorter than a second", opts.ActiveWindow)
	}
	held, err := db.lockedTx(ctx, func(q *pgdb.Queries) error {
		out.Before = utcDay(now)
		first, err := q.FirstRealNetworkSnapshotDay(ctx)
		switch {
		case err == nil:
			out.Before = utcDay(first)
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("network backfill: first snapshot: %w", err)
		}
		secs := int32(opts.ActiveWindow / time.Second)
		if err := q.BackfillNetworkNodesDays(ctx, pgdb.BackfillNetworkNodesDaysParams{ToDay: out.Before, ActiveWindowSecs: secs}); err != nil {
			return fmt.Errorf("network backfill: nodes: %w", err)
		}
		if err := q.BackfillNetworkRegionNodesDays(ctx, pgdb.BackfillNetworkRegionNodesDaysParams{ToDay: out.Before, ActiveWindowSecs: secs}); err != nil {
			return fmt.Errorf("network backfill: regions: %w", err)
		}
		return nil
	})
	out.Skipped = err == nil && !held
	return out, err
}

// recomputeHours rebuilds [from, to) of every rollup table through q, which is
// bound to the caller's transaction, so a reader sees either the old rows or
// the new, never a gap. from is a UTC midnight and to is no later than the next
// one, so the day tables rebuild the one UTC day that contains the range.
func recomputeHours(ctx context.Context, q *pgdb.Queries, from, to time.Time, opts RollupOptions) error {
	dayFrom := utcDay(from)
	dayTo := dayFrom.AddDate(0, 0, 1)
	steps := []struct {
		name string
		run  func() error
	}{
		{"delete packet stats", func() error {
			return q.DeletePacketStatsHours(ctx, pgdb.DeletePacketStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete observer stats", func() error {
			return q.DeleteObserverStatsHours(ctx, pgdb.DeleteObserverStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete channel stats", func() error {
			return q.DeleteChannelStatsHours(ctx, pgdb.DeleteChannelStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete hop stats", func() error {
			return q.DeleteHopStatsHours(ctx, pgdb.DeleteHopStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete scope code stats", func() error {
			return q.DeleteScopeCodeStatsHours(ctx, pgdb.DeleteScopeCodeStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete observer metrics", func() error {
			return q.DeleteObserverMetricsHours(ctx, pgdb.DeleteObserverMetricsHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete stored foreign heard", func() error {
			return q.DeleteStoredForeignHeardHours(ctx, pgdb.DeleteStoredForeignHeardHoursParams{FromHour: from, ToHour: to})
		}},
		{"delete observer type stats", func() error {
			return q.DeleteObserverTypeStatsDays(ctx, pgdb.DeleteObserverTypeStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete node stats", func() error {
			return q.DeleteNodeStatsDays(ctx, pgdb.DeleteNodeStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete observer heard", func() error {
			return q.DeleteObserverHeardDays(ctx, pgdb.DeleteObserverHeardDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete relay stats", func() error {
			return q.DeleteRelayStatsDays(ctx, pgdb.DeleteRelayStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete discovery stats", func() error {
			return q.DeleteDiscoveryStatsDays(ctx, pgdb.DeleteDiscoveryStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete discovery scans", func() error {
			return q.DeleteDiscoveryScansDays(ctx, pgdb.DeleteDiscoveryScansDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete discovery responders", func() error {
			return q.DeleteDiscoveryRespondersDays(ctx, pgdb.DeleteDiscoveryRespondersDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete trace stats", func() error {
			return q.DeleteTraceStatsDays(ctx, pgdb.DeleteTraceStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete node pair stats", func() error {
			return q.DeleteNodePairStatsDays(ctx, pgdb.DeleteNodePairStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete channel senders", func() error {
			return q.DeleteChannelSendersDays(ctx, pgdb.DeleteChannelSendersDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete ack stats", func() error {
			return q.DeleteAckStatsDays(ctx, pgdb.DeleteAckStatsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"delete decode errors", func() error {
			return q.DeleteDecodeErrorsDays(ctx, pgdb.DeleteDecodeErrorsDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"recompute packet stats", func() error {
			return q.RecomputePacketStatsHours(ctx, pgdb.RecomputePacketStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute observer stats", func() error {
			return q.RecomputeObserverStatsHours(ctx, pgdb.RecomputeObserverStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute channel stats", func() error {
			return q.RecomputeChannelStatsHours(ctx, pgdb.RecomputeChannelStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute hop stats", func() error {
			return q.RecomputeHopStatsHours(ctx, pgdb.RecomputeHopStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute scope code stats", func() error {
			return q.RecomputeScopeCodeStatsHours(ctx, pgdb.RecomputeScopeCodeStatsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute observer metrics", func() error {
			return q.RecomputeObserverMetricsHours(ctx, pgdb.RecomputeObserverMetricsHoursParams{FromHour: from, ToHour: to})
		}},
		{"recompute foreign heard", func() error {
			return q.RecomputeForeignHeardHours(ctx, pgdb.RecomputeForeignHeardHoursParams{
				BufferM: opts.ForeignBufferMeters, FromHour: from, ToHour: to})
		}},
		{"upsert node regions", func() error {
			return q.UpsertNodeRegions(ctx, pgdb.UpsertNodeRegionsParams{FromHour: from, ToHour: to})
		}},
		{"recompute observer type stats", func() error {
			return q.RecomputeObserverTypeStatsDays(ctx, pgdb.RecomputeObserverTypeStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute node stats", func() error {
			return q.RecomputeNodeStatsDays(ctx, pgdb.RecomputeNodeStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute observer heard", func() error {
			return q.RecomputeObserverHeardDays(ctx, pgdb.RecomputeObserverHeardDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute relay stats", func() error {
			return q.RecomputeRelayStatsDays(ctx, pgdb.RecomputeRelayStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute discovery stats", func() error {
			return q.RecomputeDiscoveryStatsDays(ctx, pgdb.RecomputeDiscoveryStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute discovery scans", func() error {
			return q.RecomputeDiscoveryScansDays(ctx, pgdb.RecomputeDiscoveryScansDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute discovery responders", func() error {
			return q.RecomputeDiscoveryRespondersDays(ctx, pgdb.RecomputeDiscoveryRespondersDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute trace stats", func() error {
			return q.RecomputeTraceStatsDays(ctx, pgdb.RecomputeTraceStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"neighbor links", func() error { return recomputeNeighborLinks(ctx, q, dayFrom) }},
		{"recompute node pair stats", func() error {
			return q.RecomputeNodePairStatsDays(ctx, pgdb.RecomputeNodePairStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute channel senders", func() error {
			return q.RecomputeChannelSendersDays(ctx, pgdb.RecomputeChannelSendersDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"recompute ack stats", func() error {
			return q.RecomputeAckStatsDays(ctx, pgdb.RecomputeAckStatsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"delete scope match", func() error {
			return q.DeleteScopeMatchDays(ctx, pgdb.DeleteScopeMatchDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"recompute scope match", func() error {
			return q.SnapshotScopeMatchDays(ctx, pgdb.SnapshotScopeMatchDaysParams{FromDay: dayFrom, ToDay: dayTo})
		}},
		{"recompute decode errors", func() error {
			return q.RecomputeDecodeErrorsDays(ctx, pgdb.RecomputeDecodeErrorsDaysParams{FromHour: dayFrom, ToHour: dayTo})
		}},
		{"upsert channels", func() error {
			return q.UpsertChannels(ctx, pgdb.UpsertChannelsParams{FromHour: from, ToHour: to})
		}},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			return fmt.Errorf("rollup hours [%s, %s): %s: %w", from.Format(time.RFC3339), to.Format(time.RFC3339), step.name, err)
		}
	}
	return nil
}

// recomputeNeighborLinks rebuilds the neighbor links of the UTC day starting at
// day through q, which is bound to the caller's transaction.
func recomputeNeighborLinks(ctx context.Context, q *pgdb.Queries, day time.Time) error {
	dayTo := day.AddDate(0, 0, 1)
	if err := q.DeleteNeighborLinksDays(ctx, pgdb.DeleteNeighborLinksDaysParams{FromDay: day, ToDay: dayTo}); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if err := q.RecomputeNeighborLinksDays(ctx, pgdb.RecomputeNeighborLinksDaysParams{FromHour: day, ToHour: dayTo}); err != nil {
		return fmt.Errorf("recompute: %w", err)
	}
	return nil
}

// neighborRefreshLookback is how far before now a neighbor refresh reaches, so
// that just after midnight UTC it also rebuilds the day that has just ended.
const neighborRefreshLookback = time.Hour

// RunNeighborRollup rebuilds the neighbor links of the UTC day that contains
// now, and of the previous day when now is within neighborRefreshLookback of
// midnight. It is the light, frequent counterpart of RunHourlyRollup, which
// rebuilds the same links for the whole window. Like every rollup it takes the
// rollup lock; when another runner holds it the run returns Skipped with no
// error, and the next run catches up because the rebuild reads raw rows.
func (db *DB) RunNeighborRollup(ctx context.Context, now time.Time) (RollupRun, error) {
	started := time.Now()
	now = now.UTC()
	var run RollupRun
	end := utcDay(now).AddDate(0, 0, 1)
	run.From, run.To = utcDay(now.Add(-neighborRefreshLookback)), end
	for day := run.From; day.Before(end); day = day.AddDate(0, 0, 1) {
		held, err := db.lockedTx(ctx, func(q *pgdb.Queries) error { return recomputeNeighborLinks(ctx, q, day) })
		if err != nil {
			run.Duration = time.Since(started)
			return run, fmt.Errorf("neighbor rollup %s: %w", day.Format("2006-01-02"), err)
		}
		if !held {
			run = RollupRun{Skipped: true, Duration: time.Since(started)}
			return run, nil
		}
		run.Days++
	}
	run.Duration = time.Since(started)
	return run, nil
}

// snapshotDay writes today's network-size and scope-matching snapshots and
// rebuilds the node add and remove totals through q, which is bound to the
// caller's transaction. Each run replaces them, so the last run of a day leaves
// the day's value.
func snapshotDay(ctx context.Context, q *pgdb.Queries, now time.Time, opts RollupOptions) error {
	dayStart := utcDay(now)
	activeSince := now.Add(-opts.ActiveWindow)
	windowSecs := int32(opts.ActiveWindow / time.Second)
	if windowSecs <= 0 {
		return fmt.Errorf("rollup snapshot: active window %s is shorter than a second", opts.ActiveWindow)
	}
	if err := q.DeleteNetworkNodesDay(ctx, dayStart); err != nil {
		return fmt.Errorf("rollup snapshot %s: delete network nodes: %w", dayStart.Format("2006-01-02"), err)
	}
	if err := q.SnapshotNetworkNodesDay(ctx, pgdb.SnapshotNetworkNodesDayParams{
		Day: dayStart, ActiveSince: activeSince, ActiveWindowSecs: windowSecs}); err != nil {
		return fmt.Errorf("rollup snapshot %s: snapshot network nodes: %w", dayStart.Format("2006-01-02"), err)
	}
	if err := q.DeleteNetworkRegionNodesDay(ctx, dayStart); err != nil {
		return fmt.Errorf("rollup snapshot %s: delete network region nodes: %w", dayStart.Format("2006-01-02"), err)
	}
	if err := q.SnapshotNetworkRegionNodesDay(ctx, pgdb.SnapshotNetworkRegionNodesDayParams{
		Day: dayStart, ActiveSince: activeSince, ActiveWindowSecs: windowSecs}); err != nil {
		return fmt.Errorf("rollup snapshot %s: snapshot network region nodes: %w", dayStart.Format("2006-01-02"), err)
	}
	if err := q.DeleteNodeChanges(ctx); err != nil {
		return fmt.Errorf("rollup snapshot %s: delete node changes: %w", dayStart.Format("2006-01-02"), err)
	}
	if err := q.RecomputeNodeChanges(ctx); err != nil {
		return fmt.Errorf("rollup snapshot %s: recompute node changes: %w", dayStart.Format("2006-01-02"), err)
	}
	return nil
}

// nodeRegionsLookback is how far back the light tick looks. It is longer than
// the tick interval so a slow or skipped tick loses nothing.
const nodeRegionsLookback = 15 * time.Minute

// RefreshNodeRegions upserts node_regions from the adverts of the last
// nodeRegionsLookback. It is idempotent, needs no lock, and runs every minute so
// a new node shows in a region filter within a minute or two; the hourly job
// covers the whole window.
func (db *DB) RefreshNodeRegions(ctx context.Context, now time.Time) error {
	now = now.UTC()
	err := db.q.UpsertNodeRegions(ctx, pgdb.UpsertNodeRegionsParams{
		FromHour: now.Add(-nodeRegionsLookback),
		ToHour:   now.Add(5 * time.Minute), // a little ahead, for a fast observer clock
	})
	if err != nil {
		return fmt.Errorf("refresh node regions: %w", err)
	}
	return nil
}

// utcDay is midnight UTC of t's UTC day.
func utcDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// PruneCutoff is a retention cutoff limited to what the rollups have finalized.
type PruneCutoff struct {
	// Wanted is the cutoff retention asks for: now minus retention.packetDays.
	Wanted time.Time
	// RolledThrough is the rollup watermark; meaningful only when HasWatermark.
	RolledThrough time.Time
	// HasWatermark is false while rollup_state has no row.
	HasWatermark bool
}

// Before is the cutoff the prune may use: the earlier of Wanted and the
// watermark. It is the zero time when there is no watermark, and Allowed is
// then false.
func (c PruneCutoff) Before() time.Time {
	if !c.HasWatermark {
		return time.Time{}
	}
	if c.RolledThrough.Before(c.Wanted) {
		return c.RolledThrough
	}
	return c.Wanted
}

// Allowed reports whether a prune may run at all.
func (c PruneCutoff) Allowed() bool { return c.HasWatermark }

// Binding reports whether the watermark, not retention, decides the cutoff:
// the rollups are further behind than retention.packetDays, so raw rows stay
// longer than configured.
func (c PruneCutoff) Binding() bool {
	return c.HasWatermark && c.RolledThrough.Before(c.Wanted)
}

// PruneCutoff limits the wanted cutoff to the rollup watermark, so no raw row
// is deleted before its hour is final in the rollups.
func (db *DB) PruneCutoff(ctx context.Context, wanted time.Time) (PruneCutoff, error) {
	through, found, err := db.RollupWatermark(ctx)
	if err != nil {
		return PruneCutoff{}, err
	}
	return PruneCutoff{Wanted: wanted.UTC(), RolledThrough: through, HasWatermark: found}, nil
}

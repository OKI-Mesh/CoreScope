package main

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/retention"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

// rollupStallAge is how far behind the watermark may be before the runner logs a
// stall. The watermark normally trails by RollupWindowDays, so this leaves two
// days of slack for a failed run or two.
const rollupStallAge = time.Duration(database.RollupWindowDays+2) * 24 * time.Hour

// stopWait is how long stop waits for the jobs to finish.
const stopWait = 5 * time.Second

// Runner runs the rollups and the other periodic jobs on their schedules.
type Runner struct {
	db       *database.DB
	schedule config.Schedule
	options  database.RollupOptions
	metrics  *Metrics
	// retention is how long each kind of row is kept.
	retention retention.Policy
}

// NewRunner builds the runner for cfg over db, recording its runs in metrics.
func NewRunner(db *database.DB, cfg *config.Config, metrics *Metrics) *Runner {
	return &Runner{
		db:        db,
		metrics:   metrics,
		schedule:  cfg.Jobs.Schedule(),
		retention: retention.PolicyFrom(cfg.Retention),
		options: database.RollupOptions{
			ActiveWindow:        cfg.Nodes.ActiveWindow(),
			ForeignBufferMeters: cfg.ForeignBufferKm() * 1000,
		},
	}
}

// RunRollup runs the hourly rollup once, logs what happened, and warns when the
// watermark has fallen behind. The prune never passes the watermark, so a stall
// keeps raw rows (the disk grows) and loses nothing.
func (r *Runner) RunRollup(ctx context.Context, now time.Time) error {
	started := time.Now()
	run, err := r.db.RunHourlyRollup(ctx, now, r.options)
	r.metrics.record("rollup", jobResult(ctx, err, run.Skipped), started, time.Now())
	switch {
	case err != nil && ctx.Err() != nil:
		log.Printf("[rollup] stopped before the run finished")
	case err != nil:
		log.Printf("[rollup] run failed after %s: %v", run.Duration.Round(time.Millisecond), err)
	case run.Skipped:
		log.Printf("[rollup] skipped: another runner holds the lock")
	default:
		log.Printf("[rollup] recomputed %d days from %s to %s in %s; rolled_through=%s (%s behind)",
			run.Days, run.From.Format(time.RFC3339), run.To.Format(time.RFC3339), run.Duration.Round(time.Millisecond),
			run.RolledThrough.Format(time.RFC3339), now.Sub(run.RolledThrough).Round(time.Hour))
		if run.CreatedState {
			log.Printf("[rollup] created rollup_state at %s: no ETL seed was found", run.RolledThrough.Format(time.RFC3339))
		}
	}

	through, found, werr := r.db.RollupWatermark(ctx)
	if werr == nil && found {
		r.metrics.rollupBehind.Set(now.Sub(through).Seconds())
	}
	if werr == nil && found && now.Sub(through) > rollupStallAge {
		log.Printf("[rollup] WARN: rolled_through=%s is %s behind; raw rows are kept until it moves",
			through.Format(time.RFC3339), now.Sub(through).Round(time.Hour))
	}
	return err
}

// jobResult classifies a finished run for the metrics.
func jobResult(ctx context.Context, err error, skipped bool) string {
	switch {
	case err != nil && ctx.Err() != nil:
		return resultStopped
	case err != nil:
		return resultError
	case skipped:
		return resultSkipped
	}
	return resultOK
}

// RunNeighbors rebuilds today's neighbor edges (and yesterday's just after
// midnight UTC) and logs what happened.
func (r *Runner) RunNeighbors(ctx context.Context, now time.Time) error {
	started := time.Now()
	run, err := r.db.RunNeighborRollup(ctx, now)
	r.metrics.record("neighbors", jobResult(ctx, err, run.Skipped), started, time.Now())
	switch {
	case err != nil && ctx.Err() != nil:
		log.Printf("[neighbors] stopped before the run finished")
	case err != nil:
		log.Printf("[neighbors] run failed after %s: %v", run.Duration.Round(time.Millisecond), err)
	case run.Skipped:
		log.Printf("[neighbors] skipped: another runner holds the lock")
	default:
		log.Printf("[neighbors] rebuilt %d day(s) in %s", run.Days, run.Duration.Round(time.Millisecond))
	}
	return err
}

// RefreshNodeRegions refreshes node_regions from the latest adverts.
func (r *Runner) RefreshNodeRegions(ctx context.Context, now time.Time) error {
	started := time.Now()
	err := r.db.RefreshNodeRegions(ctx, now)
	r.metrics.record("node_regions", jobResult(ctx, err, false), started, time.Now())
	if err != nil && ctx.Err() == nil {
		log.Printf("[rollup] node regions refresh failed: %v", err)
	}
	return err
}

// RunScopeAudit recomputes the stored scope audit of each window and logs what
// happened. A window that fails does not stop the others; the previous audit of
// a failed window stays in place and is served with its own computed_at.
func (r *Runner) RunScopeAudit(ctx context.Context, now time.Time, windows ...scopes.Window) error {
	var first error
	for _, window := range windows {
		started := time.Now()
		audit, err := r.db.RefreshScopeAudit(ctx, window, now)
		task := "scope_audit_" + string(window)
		r.metrics.record(task, jobResult(ctx, err, false), started, time.Now())
		switch {
		case err != nil && ctx.Err() != nil:
			log.Printf("[scope-audit] %s stopped before the run finished", window)
			return err
		case err != nil:
			log.Printf("[scope-audit] %s failed after %s: %v", window, time.Since(started).Round(time.Millisecond), err)
			if first == nil {
				first = err
			}
		default:
			if !audit.Verified {
				log.Printf("[scope-audit] %s: declared-region verification was unavailable", window)
			}
			if audit.VerificationTruncated {
				log.Printf("[scope-audit] %s holds more than %d unnameable packets; verification used the most recent %d and may under-report evidence",
					window, scopes.MaxWindowPackets, scopes.MaxWindowPackets)
			}
			log.Printf("[scope-audit] %s: %d repeaters in %s", window, len(audit.Repeaters), time.Since(started).Round(time.Millisecond))
		}
	}
	return first
}

// BackfillNetworkHistory estimates the network-size snapshots of the days
// before the first real one, from the rollups the hourly job has just filled, and
// logs what happened. It is part of RunOnce only: the scheduled jobs never need
// it, since they take a real snapshot every day.
func (r *Runner) BackfillNetworkHistory(ctx context.Context, now time.Time) error {
	started := time.Now()
	run, err := r.db.BackfillNetworkHistory(ctx, now, r.options)
	r.metrics.record("network_backfill", jobResult(ctx, err, run.Skipped), started, time.Now())
	switch {
	case err != nil && ctx.Err() != nil:
		log.Printf("[network] backfill stopped before the run finished")
	case err != nil:
		log.Printf("[network] backfill failed: %v", err)
	case run.Skipped:
		log.Printf("[network] backfill skipped: another runner holds the lock")
	default:
		log.Printf("[network] estimated the network history before %s", run.Before.Format("2006-01-02"))
	}
	return err
}

// RunRetention deletes the rows older than the retention windows and logs what
// went. It runs after the rollup so the watermark the packet prune waits for is
// as recent as it can be. A window that fails does not stop the others.
func (r *Runner) RunRetention(ctx context.Context, now time.Time) error {
	started := time.Now()
	res, err := r.retention.Prune(ctx, r.db, now)
	r.metrics.record("retention", jobResult(ctx, err, false), started, time.Now())
	switch {
	case err != nil && ctx.Err() != nil:
		log.Printf("[prune] stopped before the run finished")
		return err
	case err != nil:
		log.Printf("[prune] run failed: %v", err)
	}
	if r.retention.PacketDays > 0 {
		switch {
		case !res.PacketCutoff.Allowed() && err == nil:
			log.Printf("[prune] packets skipped: rollup_state has no row yet; the rollup job creates it")
		case res.PacketCutoff.Binding():
			log.Printf("[prune] WARN: rollups are final only through %s, older than the %d-day retention; pruning packets to that. Check the [rollup] log lines.",
				res.PacketCutoff.RolledThrough.Format(time.RFC3339), r.retention.PacketDays)
		}
	}
	if res.Total() > 0 {
		log.Printf("[prune] deleted %d transmissions, %d observer metrics, %d dropped packets, %d client receptions, %d client rx observations, %d client rf samples, %d declared regions",
			res.Packets, res.Metrics, res.DroppedPackets, res.ClientReceptions, res.ClientRxObservations, res.ClientRfSamples, res.DeclaredRegions)
	}
	if res.ObserversInactive > 0 {
		log.Printf("[prune] marked %d observer(s) inactive (silent for %d days) and deleted %d of their metrics",
			res.ObserversInactive, r.retention.Observers.StaleDays, res.ObserverMetrics)
	}
	if res.ObserversPurged > 0 {
		log.Printf("[prune] purged %d inactive observer(s) with no remaining data (silent for %d days)",
			res.ObserversPurged, r.retention.Observers.PurgeDays)
	}
	return err
}

// RunOnce runs every job once, in the order Start begins them, and returns what
// went wrong joined into one error. A job that fails does not stop the others.
// The retention prune comes last: the network history backfill reads the raw
// rows it would delete.
func (r *Runner) RunOnce(ctx context.Context, now time.Time) error {
	return errors.Join(
		r.RunRollup(ctx, now),
		r.BackfillNetworkHistory(ctx, now),
		r.RunNeighbors(ctx, now),
		r.RefreshNodeRegions(ctx, now),
		r.RunScopeAudit(ctx, now, scopes.Window1h, scopes.Window24h),
		r.RunScopeAudit(ctx, now, scopes.Window7d),
		r.RunRetention(ctx, now),
	)
}

// Start runs every job once at once, in the background so a large first rollup
// does not hold anything up, and then on its schedule, until the returned
// function is called. The node-regions refresh waits one interval first, as it
// always has: the rollup's own run covers the window at startup.
func (r *Runner) Start(ctx context.Context) (stop func()) {
	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	every := func(interval time.Duration, atOnce bool, job func(context.Context, time.Time) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if atOnce {
				job(runCtx, time.Now().UTC())
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					job(runCtx, time.Now().UTC())
				}
			}
		}()
	}
	every(r.schedule.Rollup, true, r.RunRollup)
	every(r.schedule.Neighbors, true, r.RunNeighbors)
	every(r.schedule.NodeRegions, false, r.RefreshNodeRegions)
	every(r.schedule.ScopeAudit, true, func(ctx context.Context, now time.Time) error {
		return r.RunScopeAudit(ctx, now, scopes.Window1h, scopes.Window24h)
	})
	every(r.schedule.ScopeAuditWeek, true, func(ctx context.Context, now time.Time) error {
		return r.RunScopeAudit(ctx, now, scopes.Window7d)
	})
	every(r.schedule.Retention, true, r.RunRetention)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(stopWait):
		}
	}
}

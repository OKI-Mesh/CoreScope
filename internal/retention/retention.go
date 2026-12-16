// Package retention deletes the rows that have aged past the windows set under
// "retention" in config.json: packets, observer metrics, dropped packets and the
// tables the opt-in client features fill.
//
// It runs in cmd/analytics, beside the rollups, because the packet prune must
// never pass the rollup watermark: a transmission is deleted only once its hour
// is final in the rollups.
package retention

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

// DefaultMetricsDays is how long observer metrics and dropped packets are kept
// when retention.metricsDays is not set.
const DefaultMetricsDays = 30

// packetBatch bounds how many transmissions (and their child observations) one
// prune transaction deletes before it commits.
//
// Batching keeps each transaction small: it bounds the WAL written per commit,
// how long the deleted rows stay locked, and how much dead space autovacuum has
// to clean up at once, so a retention-day-sized delete is never one long
// transaction.
//
// The bound is on transmissions, but the work scales with the rows actually
// deleted, and each transmission carries an unbounded number of observations.
// At about 16 observations per transmission a batch is about 4,000 row deletes;
// an instance with a denser observation ratio gets a proportionally larger
// transaction from the same batch size. 250 also keeps the commit count low (a
// 16,000-transmission day is 64 transactions, not 16,000).
const packetBatch int32 = 250

// Policy is how many days each kind of row is kept. Zero disables a window,
// except MetricsDays and Observers, which PolicyFrom fills with their defaults.
type Policy struct {
	// Observers is when a silent observer is hidden and when it is deleted.
	Observers         observers.Retention
	PacketDays        int
	MetricsDays       int
	ClientRxDays      int
	ClientRxObsDays   int
	ClientRfDays      int
	ClientRegionsDays int
}

// PolicyFrom reads the policy from the retention section. A nil section, a zero
// or a negative window disables that window, metrics fall back to
// DefaultMetricsDays, and observers to observers.DefaultStaleDays (with
// observerDays -1 keeping them forever).
func PolicyFrom(r *config.Retention) Policy {
	if r == nil {
		return Policy{MetricsDays: DefaultMetricsDays, Observers: observers.NewRetention(0, 0)}
	}
	p := Policy{
		Observers:         observers.NewRetention(r.ObserverDays, r.ObserverPurgeDays),
		PacketDays:        max(r.PacketDays, 0),
		MetricsDays:       r.MetricsDays,
		ClientRxDays:      max(r.ClientRxDays, 0),
		ClientRxObsDays:   max(r.ClientRxObsDays, 0),
		ClientRfDays:      max(r.ClientRfDays, 0),
		ClientRegionsDays: max(r.ClientRegionsDays, 0),
	}
	if p.MetricsDays <= 0 {
		p.MetricsDays = DefaultMetricsDays
	}
	return p
}

// Warnings names what is wrong with the policy, for the startup log.
func (p Policy) Warnings() []string {
	if p.PacketDays > 0 && p.PacketDays <= database.RollupWindowDays {
		return []string{fmt.Sprintf("[retention] WARN: retention.packetDays=%d is not longer than the %d-day rollup window; raw rows will be kept until their hours are final",
			p.PacketDays, database.RollupWindowDays)}
	}
	return nil
}

// Result is what one Prune deleted.
type Result struct {
	// Packets is the number of transmissions deleted, observations not counted.
	Packets int64
	// PacketCutoff is the cutoff the packet prune used, or the zero value when
	// retention.packetDays disables it.
	PacketCutoff database.PruneCutoff
	// PacketsPruned is false when the packet prune did not run: it is disabled,
	// or the rollups have not created rollup_state yet.
	PacketsPruned bool

	// ObserversInactive is the number of observers marked inactive, and
	// ObserverMetrics the metric samples deleted with them. ObserversPurged is
	// the number of inactive observers deleted for good.
	ObserversInactive int64
	ObserverMetrics   int64
	ObserversPurged   int64

	Metrics              int64
	DroppedPackets       int64
	ClientReceptions     int64
	ClientRxObservations int64
	ClientRfSamples      int64
	DeclaredRegions      int64
}

// Total is the number of rows deleted or hidden, counting transmissions but not
// the observations that went with them.
func (r Result) Total() int64 {
	return r.ObserversInactive + r.ObserverMetrics + r.ObserversPurged + r.Packets + r.Metrics + r.DroppedPackets + r.ClientReceptions +
		r.ClientRxObservations + r.ClientRfSamples + r.DeclaredRegions
}

// Prune deletes the rows older than the policy keeps, measured from now, and
// returns what it deleted. Every window runs even when an earlier one fails, and
// the failures come back joined. A canceled ctx stops it before the next window.
func (p Policy) Prune(ctx context.Context, db *database.DB, now time.Time) (Result, error) {
	return p.prune(ctx, db, now, packetBatch)
}

// prune takes the batch size as a parameter so tests can cross several batches
// with a few hundred rows instead of tens of thousands.
func (p Policy) prune(ctx context.Context, db *database.DB, now time.Time, batch int32) (Result, error) {
	var res Result
	var errs []error
	ago := func(days int) time.Time { return now.UTC().AddDate(0, 0, -days) }
	step := func(name string, days int, run func(cutoff time.Time) (int64, error), into *int64) {
		if days <= 0 || ctx.Err() != nil {
			return
		}
		n, err := run(ago(days))
		*into = n
		if err != nil {
			errs = append(errs, fmt.Errorf("prune %s: %w", name, err))
		}
	}

	// Hide silent observers first: it is cheap, and the metrics it deletes would
	// otherwise be pruned by age anyway.
	if cutoff, ok := p.Observers.StaleCutoff(now); ok && ctx.Err() == nil {
		n, err := db.MarkStaleObserversInactive(ctx, cutoff)
		res.ObserversInactive = n
		if err != nil {
			errs = append(errs, fmt.Errorf("mark stale observers inactive: %w", err))
		}
		// Their metrics go with them; the observers rows stay for the joins. This
		// runs whether or not this run marked anyone: a run that marked observers
		// and then failed to delete their metrics leaves nothing to mark next time,
		// and the delete has to be retried then.
		if res.ObserverMetrics, err = db.DeleteMetricsForInactiveObservers(ctx); err != nil {
			errs = append(errs, fmt.Errorf("delete metrics of inactive observers: %w", err))
		}
	}

	if p.PacketDays > 0 && ctx.Err() == nil {
		cutoff, err := db.PruneCutoff(ctx, ago(p.PacketDays))
		res.PacketCutoff = cutoff
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("prune transmissions: %w", err))
		case cutoff.Allowed():
			res.PacketsPruned = true
			total, _, err := pruneInBatches(ctx, cutoff.Before(), batch, db.PruneTransmissionsBatch)
			res.Packets = total
			if err != nil {
				errs = append(errs, fmt.Errorf("prune transmissions: %w", err))
			}
		}
	}
	step("observer metrics", p.MetricsDays, func(c time.Time) (int64, error) { return db.PruneObserverMetrics(ctx, c) }, &res.Metrics)
	step("dropped packets", p.MetricsDays, func(c time.Time) (int64, error) { return db.PruneDroppedPackets(ctx, c) }, &res.DroppedPackets)
	step("client receptions", p.ClientRxDays, func(c time.Time) (int64, error) { return db.PruneClientReceptions(ctx, c) }, &res.ClientReceptions)
	step("client rx observations", p.ClientRxObsDays, func(c time.Time) (int64, error) { return db.PruneClientRxObservations(ctx, c) }, &res.ClientRxObservations)
	step("client rf samples", p.ClientRfDays, func(c time.Time) (int64, error) { return db.PruneClientRfSamples(ctx, c) }, &res.ClientRfSamples)
	step("declared regions", p.ClientRegionsDays, func(c time.Time) (int64, error) { return db.PruneDeclaredRegions(ctx, c) }, &res.DeclaredRegions)
	// Purge last: an observer can go only once the packets, metrics and dropped
	// packets that named it have been pruned, and the database refuses to
	// delete one that still has any.
	if cutoff, ok := p.Observers.PurgeCutoff(now); ok && ctx.Err() == nil {
		n, err := db.PurgeStaleObservers(ctx, cutoff)
		res.ObserversPurged = n
		if err != nil {
			errs = append(errs, fmt.Errorf("purge stale observers: %w", err))
		}
	}
	if err := ctx.Err(); err != nil {
		errs = append(errs, err)
	}
	return res, errors.Join(errs...)
}

// pruneBatchFn deletes up to limit rows older than cutoff and returns how many.
type pruneBatchFn func(ctx context.Context, cutoff time.Time, limit int32) (int64, error)

// pruneInBatches calls fn until a short batch proves nothing is left below the
// cutoff. On error it returns what the earlier batches already deleted, since
// those rows are gone and reporting 0 would be wrong.
func pruneInBatches(ctx context.Context, cutoff time.Time, batch int32, fn pruneBatchFn) (total int64, batches int, err error) {
	for {
		n, err := fn(ctx, cutoff, batch)
		if err != nil {
			return total, batches, err
		}
		batches++
		total += n
		if n < int64(batch) {
			return total, batches, nil
		}
	}
}

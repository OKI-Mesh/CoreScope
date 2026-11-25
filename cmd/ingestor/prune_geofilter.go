package main

import (
	"context"
	"log"
	"time"
)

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

func (s *Store) PruneOldPackets(ctx context.Context, days int) (int64, error) {
	return s.pruneOldPackets(ctx, days, pruneBatchTransmissions)
}

// pruneOldPackets takes the batch size as a parameter so tests can cross several
// batches with a few hundred rows instead of tens of thousands.
func (s *Store) pruneOldPackets(ctx context.Context, days int, batch int32) (int64, error) {
	if days <= 0 {
		return 0, nil
	}
	// A transmission is deleted only once its hour is final in the hourly
	// rollups (5.13), so the cutoff never passes the rollup watermark.
	limit, err := s.db.PruneCutoff(ctx, time.Now().UTC().AddDate(0, 0, -days))
	if err != nil {
		return 0, err
	}
	if !limit.Allowed() {
		log.Printf("[prune] skipped: rollup_state has no row yet; the rollup job creates it")
		return 0, nil
	}
	if limit.Binding() {
		log.Printf("[prune] WARN: rollups are final only through %s, older than the %d-day retention; pruning to that. Check the [rollup] log lines.",
			limit.RolledThrough.Format(time.RFC3339), days)
	}
	total, _, err := pruneInBatches(ctx, limit.Before(), batch, s.db.PruneTransmissionsBatch)
	if err != nil {
		return total, err
	}
	if total > 0 {
		log.Printf("[prune] deleted %d transmissions last heard before %s", total, limit.Before().Format(time.RFC3339))
	}
	return total, nil
}

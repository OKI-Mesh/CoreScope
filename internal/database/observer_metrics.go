package database

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/observers"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/jackc/pgx/v5/pgtype"
)

// truncUnit is the date_trunc unit of a bucketed resolution, "" for raw.
func truncUnit(r observers.Resolution) string {
	switch r {
	case observers.Hourly:
		return "hour"
	case observers.Daily:
		return "day"
	}
	return ""
}

// CreateOrUpdateObserverMetrics stores a sample, replacing the stored one with
// the same observer and timestamp.
func (db *DB) CreateOrUpdateObserverMetrics(ctx context.Context, input observers.MetricsInput) error {
	err := db.q.CreateOrUpdateObserverMetrics(ctx, pgdb.CreateOrUpdateObserverMetricsParams{
		ObserverID:  normalizeKey(input.ObserverID),
		Timestamp:   input.Timestamp,
		NoiseFloor:  toPgFloat8Ptr(input.NoiseFloor),
		TxAirSecs:   toPgInt8FromInt(input.TxAirSecs),
		RxAirSecs:   toPgInt8FromInt(input.RxAirSecs),
		RecvErrors:  toPgInt8FromInt(input.RecvErrors),
		BatteryMv:   toPgInt8FromInt(input.BatteryMv),
		PacketsSent: toPgInt8FromInt(input.PacketsSent),
		PacketsRecv: toPgInt8FromInt(input.PacketsRecv),
	})
	if err != nil {
		return fmt.Errorf("store observer metrics for %s: %w", input.ObserverID, err)
	}
	return nil
}

// PruneObserverMetrics deletes samples older than cutoff and returns how many
// were removed.
func (db *DB) PruneObserverMetrics(ctx context.Context, cutoff time.Time) (int64, error) {
	removed, err := db.q.PruneObserverMetrics(ctx, cutoff)
	if err != nil {
		return 0, fmt.Errorf("prune observer metrics: %w", err)
	}
	return removed, nil
}

// GetObserverMetrics returns the observer's samples oldest first. Hourly and
// daily resolutions return the last sample per UTC hour or day, stamped with
// the bucket start; raw returns every sample. since and until are inclusive and
// optional.
func (db *DB) GetObserverMetrics(ctx context.Context, pubkey string, since, until *time.Time, resolution observers.Resolution) ([]observers.Metric, error) {
	pubkey = normalizeKey(pubkey)
	if unit := truncUnit(resolution); unit != "" {
		rows, err := db.q.ListObserverMetricsBucketed(ctx, pgdb.ListObserverMetricsBucketedParams{
			Bucket: unit, ObserverID: pubkey, Since: toPgTimestamptzPtr(since), Until: toPgTimestamptzPtr(until),
		})
		if err != nil {
			return nil, fmt.Errorf("list observer metrics (%s): %w", resolution, err)
		}
		out := make([]observers.Metric, len(rows))
		for i, r := range rows {
			out[i] = observerMetric(r.Timestamp, r.NoiseFloor, r.TxAirSecs, r.RxAirSecs, r.RecvErrors, r.BatteryMv, r.PacketsSent, r.PacketsRecv)
		}
		return out, nil
	}
	rows, err := db.q.ListObserverMetrics(ctx, pgdb.ListObserverMetricsParams{
		ObserverID: pubkey, Since: toPgTimestamptzPtr(since), Until: toPgTimestamptzPtr(until),
	})
	if err != nil {
		return nil, fmt.Errorf("list observer metrics: %w", err)
	}
	out := make([]observers.Metric, len(rows))
	for i, r := range rows {
		out[i] = observerMetric(r.Timestamp, r.NoiseFloor, r.TxAirSecs, r.RxAirSecs, r.RecvErrors, r.BatteryMv, r.PacketsSent, r.PacketsRecv)
	}
	return out, nil
}

func observerMetric(ts time.Time, noise pgtype.Float8, tx, rx, errs, battery, sent, recv pgtype.Int8) observers.Metric {
	m := observers.Metric{
		Timestamp: ts.UTC(), NoiseFloor: fromPgFloat8(noise),
		TxAirSecs: fromPgInt8(tx), RxAirSecs: fromPgInt8(rx), RecvErrors: fromPgInt8(errs),
		PacketsSent: fromPgInt8(sent), PacketsRecv: fromPgInt8(recv),
	}
	m.BatteryMv = fromPgInt8ToInt(battery)
	return m
}

// GetMetricsSummary summarizes every observer with metrics at or after since,
// ordered by max noise floor descending (NULLs last), then pubkey.
func (db *DB) GetMetricsSummary(ctx context.Context, since time.Time) ([]observers.MetricsSummary, error) {
	rows, err := db.q.ListMetricsSummarySamples(ctx, since)
	if err != nil {
		return nil, fmt.Errorf("list metrics summary samples: %w", err)
	}

	out := []observers.MetricsSummary{}
	// Rows arrive grouped by observer, oldest sample first.
	for start := 0; start < len(rows); {
		end := start
		for end < len(rows) && rows[end].ObserverID == rows[start].ObserverID {
			end++
		}
		out = append(out, summarizeMetrics(rows[start:end]))
		start = end
	}

	slices.SortFunc(out, func(a, b observers.MetricsSummary) int {
		switch {
		case a.MaxNF == nil && b.MaxNF == nil:
			return strings.Compare(a.ObserverID, b.ObserverID)
		case a.MaxNF == nil:
			return 1
		case b.MaxNF == nil:
			return -1
		case *a.MaxNF != *b.MaxNF:
			return cmp.Compare(*b.MaxNF, *a.MaxNF)
		}
		return strings.Compare(a.ObserverID, b.ObserverID)
	})
	return out, nil
}

// summarizeMetrics reduces one observer's samples (oldest first, never empty).
func summarizeMetrics(g []pgdb.ListMetricsSummarySamplesRow) observers.MetricsSummary {
	last := g[len(g)-1]
	s := observers.MetricsSummary{
		ObserverID:    last.ObserverID,
		ObserverName:  last.Name,
		IATA:          last.Iata,
		CurrentNF:     fromPgFloat8(last.NoiseFloor),
		CurrentBattMv: fromPgInt8ToInt(last.BatteryMv),
		SampleCount:   len(g),
		Sparkline:     make([]*float64, 0, len(g)),
	}

	var sum, maxNF float64
	n := 0
	for _, r := range g {
		nf := fromPgFloat8(r.NoiseFloor)
		s.Sparkline = append(s.Sparkline, nf)
		if nf == nil {
			continue
		}
		sum += *nf
		if n == 0 || *nf > maxNF {
			maxNF = *nf
		}
		n++
	}
	if n > 0 {
		avg := sum / float64(n)
		s.AvgNF, s.MaxNF = &avg, &maxNF
	}
	return s
}

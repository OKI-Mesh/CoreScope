package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/lora"
	"github.com/jackc/pgx/v5"
)

// metricKey identifies a metric row the way Postgres will: the observer by its
// position in the loaded observers and the time at the microsecond precision of
// timestamptz. It is 16 bytes, because the table has tens of millions of rows
// and the set of keys seen is held in memory for the whole load.
type metricKey struct {
	observer uint32
	atMicro  int64
}

// loadObserverMetrics streams the table, which is large. observer_id is
// lowercased to match observers.pubkey, and a row whose observer was not loaded
// is skipped because the foreign key would reject it.
func loadObserverMetrics(ctx context.Context, src *Source, tx pgx.Tx, observers *LoadedObservers, report *Report) error {
	report.Add("observer_metrics: noise floor 0 set to no reading", 0) // listed even when it changed nothing
	known := make(map[string]uint32, len(observers.Pubkeys))
	for _, pubkey := range observers.Pubkeys {
		if _, ok := known[pubkey]; !ok {
			known[pubkey] = uint32(len(known))
		}
	}

	rows, err := src.db.QueryContext(ctx, `SELECT observer_id, timestamp, noise_floor, tx_air_secs, rx_air_secs,
		recv_errors, battery_mv, packets_sent, packets_recv
		FROM observer_metrics ORDER BY rowid`)
	if err != nil {
		return fmt.Errorf("read observer_metrics: %w", err)
	}
	defer rows.Close()

	seen := map[metricKey]struct{}{}
	next := func() ([]any, error) {
		for rows.Next() {
			var (
				observerID                                                  string
				timestamp                                                   any
				noise                                                       sql.NullFloat64
				txAir, rxAir, recvErrors, battery, packetsSent, packetsRecv sql.NullInt64
			)
			if err := rows.Scan(&observerID, &timestamp, &noise, &txAir, &rxAir, &recvErrors, &battery, &packetsSent, &packetsRecv); err != nil {
				return nil, fmt.Errorf("scan observer_metrics: %w", err)
			}
			id := strings.ToLower(strings.TrimSpace(observerID))
			observer, loaded := known[id]
			if !loaded {
				report.Problem("observer_metrics: skipped, observer not loaded", observerID)
				continue
			}
			at := report.Time("observer_metrics.timestamp", timestamp)
			if at == nil {
				report.Add("observer_metrics: skipped, unusable timestamp", 1)
				continue
			}
			key := metricKey{observer, at.UnixMicro()}
			if _, dup := seen[key]; dup {
				report.Add("observer_metrics: duplicate after lowercasing, dropped", 1)
				continue
			}
			seen[key] = struct{}{}
			report.Add("observer_metrics: loaded", 1)
			return []any{id, *at, noiseFloorReading(report, "observer_metrics", noise),
				ptr(txAir.Int64, txAir.Valid), ptr(rxAir.Int64, rxAir.Valid), ptr(recvErrors.Int64, recvErrors.Valid),
				ptr(battery.Int64, battery.Valid), ptr(packetsSent.Int64, packetsSent.Valid), ptr(packetsRecv.Int64, packetsRecv.Valid)}, nil
		}
		return nil, rows.Err()
	}

	columns := []string{"observer_id", "timestamp", "noise_floor", "tx_air_secs", "rx_air_secs",
		"recv_errors", "battery_mv", "packets_sent", "packets_recv"}
	_, err = copyStream(ctx, tx, "observer_metrics", columns, next)
	return err
}

// noiseFloorReading returns the stored noise floor, or nil when it was never
// measured. The firmware reports 0 until its first calibration, which is not a
// reading, and a real floor of exactly 0 dBm is not possible on these radios.
func noiseFloorReading(report *Report, table string, floor sql.NullFloat64) *float64 {
	if floor.Valid && !lora.NoiseFloor(floor.Float64).Measured() {
		report.Add(table+": noise floor 0 set to no reading", 1)
		return nil
	}
	return ptr(floor.Float64, floor.Valid)
}

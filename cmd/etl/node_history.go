package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/decoder"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5"
)

var nodeHistoryColumns = []string{"node_pubkey", "reported_at", "name", "lat", "lon", "battery_mv", "temperature_c"}

// loadNodeHistory builds node_history from the adverts that were loaded. The
// source has no history table, so every node's history starts here: each
// node's adverts are replayed oldest first through the rule the ingestor
// applies to a live advert, and the battery and temperature the old nodes row
// held are kept (see carryTelemetry). It reads the adverts back from the
// target, so the history comes from exactly what was stored.
func loadNodeHistory(ctx context.Context, tx pgx.Tx, loaded *LoadedNodes, report *Report) error {
	rows, err := tx.Query(ctx,
		`SELECT from_pubkey, first_seen, decoded_json FROM transmissions
		 WHERE payload_type = $1 AND from_pubkey IS NOT NULL AND decoded_json IS NOT NULL
		 ORDER BY from_pubkey, first_seen, id`, int(types.PayloadADVERT))
	if err != nil {
		return fmt.Errorf("read adverts for node history: %w", err)
	}

	var entries []nodes.HistoryEntry
	var group []nodes.Advert
	var groupKey string
	seen := map[string]bool{}
	flush := func() {
		if groupKey == "" {
			return
		}
		replayed := nodes.Replay(group)
		replayed = carryTelemetry(groupKey, replayed, loaded.Carried[groupKey], report)
		entries = append(entries, withoutRepeatedTimes(replayed, report)...)
		group = group[:0]
	}
	for rows.Next() {
		var key, decodedJSON string
		var firstSeen time.Time
		if err := rows.Scan(&key, &firstSeen, &decodedJSON); err != nil {
			rows.Close()
			return fmt.Errorf("scan advert for node history: %w", err)
		}
		var payload decoder.Payload
		if err := json.Unmarshal([]byte(decodedJSON), &payload); err != nil {
			report.Problem("node_history: decoded_json does not parse, advert skipped", fmt.Sprintf("%s at %s: %v", key, firstSeen.UTC().Format(time.RFC3339), err))
			continue
		}
		if key != groupKey {
			flush()
			groupKey = key
		}
		seen[key] = true
		group = append(group, nodes.Advert{
			PublicKey:  key,
			Name:       payload.Name,
			Position:   nodes.PositionOf(payload.Lat, payload.Lon),
			Telemetry:  nodes.Telemetry{BatteryMv: payload.BatteryMv, TemperatureC: payload.TemperatureC},
			ReportedAt: firstSeen.UTC(),
		})
		report.Add("node_history: adverts replayed", 1)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read adverts for node history: %w", err)
	}
	rows.Close()
	flush()

	for key, carried := range loaded.Carried {
		if !seen[key] {
			entries = append(entries, carryTelemetry(key, nil, carried, report)...)
		}
	}

	out := make([][]any, 0, len(entries))
	for _, e := range entries {
		var lat, lon *float64
		if e.Position != nil {
			lat, lon = &e.Position.Lat, &e.Position.Lon
		}
		out = append(out, []any{e.PublicKey, e.ReportedAt, e.Name, lat, lon, e.Telemetry.BatteryMv, e.Telemetry.TemperatureC})
	}
	if len(out) > 0 {
		if err := copyRows(ctx, tx, "node_history", nodeHistoryColumns, out); err != nil {
			return err
		}
	}
	report.Add("node_history: loaded", int64(len(out)))
	return nil
}

// carryTelemetry keeps the battery and temperature the old nodes row held for
// a node whose loaded adverts do not carry them: the source stores them without
// a time, and the adverts they came from may be older than the cutoff. They go
// onto the node's newest entry, or into a new entry at the node's last_seen when
// it has none. A value some loaded advert already carries is left alone.
func carryTelemetry(key string, entries []nodes.HistoryEntry, carried carriedTelemetry, report *Report) []nodes.HistoryEntry {
	var missing nodes.Telemetry
	if carried.Telemetry.BatteryMv != nil && !hasBattery(entries) {
		missing.BatteryMv = carried.Telemetry.BatteryMv
	}
	if carried.Telemetry.TemperatureC != nil && !hasTemperature(entries) {
		missing.TemperatureC = carried.Telemetry.TemperatureC
	}
	if !missing.Present() {
		return entries
	}
	report.Add("node_history: telemetry carried over from the nodes row", 1)
	if len(entries) == 0 {
		return []nodes.HistoryEntry{{PublicKey: key, ReportedAt: carried.At, Telemetry: missing}}
	}
	newest := &entries[len(entries)-1]
	if missing.BatteryMv != nil {
		newest.Telemetry.BatteryMv = missing.BatteryMv
	}
	if missing.TemperatureC != nil {
		newest.Telemetry.TemperatureC = missing.TemperatureC
	}
	return entries
}

func hasBattery(entries []nodes.HistoryEntry) bool {
	for _, e := range entries {
		if e.Telemetry.BatteryMv != nil {
			return true
		}
	}
	return false
}

func hasTemperature(entries []nodes.HistoryEntry) bool {
	for _, e := range entries {
		if e.Telemetry.TemperatureC != nil {
			return true
		}
	}
	return false
}

// withoutRepeatedTimes drops an entry that has the same node and time as the
// one before it. The table's key is (node, reported_at), and a live insert at an
// occupied time is ignored the same way.
func withoutRepeatedTimes(entries []nodes.HistoryEntry, report *Report) []nodes.HistoryEntry {
	kept := entries[:0]
	for _, e := range entries {
		if n := len(kept); n > 0 && kept[n-1].ReportedAt.Equal(e.ReportedAt) {
			report.Add("node_history: dropped, same node and time as the entry before", 1)
			continue
		}
		kept = append(kept, e)
	}
	return kept
}

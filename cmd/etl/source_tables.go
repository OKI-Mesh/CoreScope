package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// readTables are the source tables the ETL reads or checks.
var readTables = []string{
	"nodes",
	"inactive_nodes",
	"observers",
	"transmissions",
	"observations",
	"observer_metrics",
	"dropped_packets",
	"client_receptions",
	"client_observers",
	"client_rx_observations",
	"node_declared_regions",
	"client_rf_samples",
}

// rebuiltTables are source tables the ETL leaves out on purpose: the analytics
// job builds their Postgres counterparts from the loaded packets.
var rebuiltTables = []string{
	"neighbor_edges",
	"scope_match_totals",
}

// reportUnloadedTables names every source table the ETL does not read and that
// holds rows, so a table added to SQLite after this loader was written cannot be
// dropped without a line in the report. A table that is rebuilt on purpose is
// counted; any other is a problem to look at before the commit.
func reportUnloadedTables(ctx context.Context, src *Source, report *Report) error {
	rows, err := src.db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY name`)
	if err != nil {
		return fmt.Errorf("list source tables: %w", err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return fmt.Errorf("list source tables: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	report.Add("source tables not loaded, rebuilt by the analytics job", 0) // listed even when there are none
	for _, name := range names {
		if slices.Contains(readTables, name) {
			continue
		}
		var populated bool
		query := fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM "%s")`, strings.ReplaceAll(name, `"`, `""`))
		if err := src.db.QueryRowContext(ctx, query).Scan(&populated); err != nil {
			return fmt.Errorf("check source table %s: %w", name, err)
		}
		if !populated {
			continue
		}
		if slices.Contains(rebuiltTables, name) {
			report.Add("source tables not loaded, rebuilt by the analytics job", 1)
			continue
		}
		report.Problem("source table has rows and the ETL does not load it", name)
	}
	return nil
}

package main

import (
	"context"
	"testing"
)

func TestReportUnloadedTablesNamesWhatItDoesNotLoad(t *testing.T) {
	src := newSnapshot(t,
		`CREATE TABLE neighbor_edges (a TEXT, b TEXT)`,
		`INSERT INTO neighbor_edges VALUES ('aa', 'bb')`,
		`CREATE TABLE scope_match_totals (k TEXT)`,
		`CREATE TABLE brand_new_table (id INTEGER)`,
		`INSERT INTO brand_new_table VALUES (1)`,
		`CREATE TABLE empty_new_table (id INTEGER)`,
	)
	report := newReport()

	if err := reportUnloadedTables(context.Background(), src, report); err != nil {
		t.Fatalf("reportUnloadedTables: %v", err)
	}

	if got := report.Count("source tables not loaded, rebuilt by the analytics job"); got != 1 {
		t.Errorf("rebuilt tables with rows = %d, want 1 (neighbor_edges; scope_match_totals is empty)", got)
	}
	if got := report.Count("source table has rows and the ETL does not load it"); got != 1 {
		t.Errorf("unknown tables with rows = %d, want 1 (brand_new_table; empty_new_table is empty)", got)
	}
	samples := report.samples["source table has rows and the ETL does not load it"]
	if len(samples) != 1 || samples[0] != "brand_new_table" {
		t.Errorf("the problem should name the table, got %v", samples)
	}
}

func TestReportUnloadedTablesSaysNothingForAKnownSchema(t *testing.T) {
	src := newSnapshot(t)
	report := newReport()

	if err := reportUnloadedTables(context.Background(), src, report); err != nil {
		t.Fatalf("reportUnloadedTables: %v", err)
	}
	if got := report.Count("source table has rows and the ETL does not load it"); got != 0 {
		t.Errorf("a snapshot with only the known tables reported %d problems", got)
	}
}

func TestObserverMetricsDuplicateIsJudgedAtPostgresPrecision(t *testing.T) {
	ctx := context.Background()
	src := newSnapshot(t,
		`INSERT INTO observers (rowid, id, name, iata, last_seen, first_seen) VALUES
			(1, 'AB01', 'One', 'CVG', '2026-04-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		`INSERT INTO observer_metrics (observer_id, timestamp, noise_floor) VALUES
			('AB01', '2026-03-01T00:00:00Z', -110),
			('ab01', '2026-03-01T00:00:00.0000004Z', -111),
			('ab01', '2026-03-01T00:00:00.000002Z', -112)`)
	tx := beginTx(t, newTarget(t))
	report := newReport()

	if err := load(ctx, src, tx, Cutoff{}, report); err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := report.Count("observer_metrics: loaded"); got != 2 {
		t.Errorf("loaded = %d, want 2 (the second row is the same microsecond as the first)", got)
	}
	if got := report.Count("observer_metrics: duplicate after lowercasing, dropped"); got != 1 {
		t.Errorf("duplicates = %d, want 1", got)
	}
}

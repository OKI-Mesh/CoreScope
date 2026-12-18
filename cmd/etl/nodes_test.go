package main

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

func text(s string) *string {
	return &s
}

type loadedNode struct {
	ID            int
	PublicKey     string
	Name          *string
	ForeignAdvert bool
	AdvertCount   int
	MultibyteSup  int
	FirstSeen     *string
	LastSeen      *string
}

func TestLoadNodes(t *testing.T) {
	ctx := context.Background()
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role, last_seen, first_seen, advert_count, foreign_advert, multibyte_sup, battery_mv, temperature_c) VALUES
			('aa01', 'Alpha', 'repeater', '2026-03-01T00:00:00Z', '2026-01-02T00:00:00Z', 5, 0, 1, 3700, NULL),
			('bb02', NULL, NULL, '2026-03-02T00:00:00Z', 'not a time', 1, 1, 0, NULL, NULL),
			('CC03', 'Spam', 'type-7', '2026-03-03T00:00:00Z', '2026-03-03T00:00:00Z', 1, 0, 0, NULL, NULL)`,
		`INSERT INTO inactive_nodes (public_key, name, role, last_seen, first_seen, advert_count, foreign_advert, multibyte_sup, battery_mv, temperature_c) VALUES
			('aa01', 'Alpha (old)', 'repeater', '2025-12-01T00:00:00Z', '2026-01-01T00:00:00Z', 9, 0, 0, 3000, 20.5),
			('dd04', 'Dormant', 'companion', '2025-11-01T00:00:00Z', '2025-10-01T00:00:00Z', 2, 0, 0, 3500, NULL),
			('ee05', NULL, 'type-3', '2025-11-01T00:00:00Z', '2025-10-01T00:00:00Z', 1, 0, 0, NULL, NULL)`)
	tx := beginTx(t, newTarget(t))
	report := newReport()

	loaded, err := loadNodes(ctx, src, tx, report)
	if err != nil {
		t.Fatalf("loadNodes: %v", err)
	}

	wantIDs := map[string]int32{"aa01": 1, "bb02": 2, "dd04": 3}
	if !reflect.DeepEqual(loaded.IDs, wantIDs) {
		t.Errorf("IDs = %v, want %v", loaded.IDs, wantIDs)
	}
	wantTypeN := map[string]bool{"cc03": true, "ee05": true}
	if !reflect.DeepEqual(loaded.TypeN, wantTypeN) {
		t.Errorf("TypeN = %v, want %v", loaded.TypeN, wantTypeN)
	}

	rows, err := tx.Query(ctx, `SELECT id, public_key, name, foreign_advert, advert_count, multibyte_sup,
		to_char(first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		to_char(last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
		FROM nodes ORDER BY id`)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	defer rows.Close()
	var got []loadedNode
	for rows.Next() {
		var n loadedNode
		if err := rows.Scan(&n.ID, &n.PublicKey, &n.Name, &n.ForeignAdvert, &n.AdvertCount,
			&n.MultibyteSup, &n.FirstSeen, &n.LastSeen); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, n)
	}
	rows.Close()
	want := []loadedNode{
		{1, "aa01", text("Alpha"), false, 9, 1, text("2026-01-01T00:00:00Z"), text("2026-03-01T00:00:00Z")},
		{2, "bb02", nil, true, 1, 0, text("2026-03-02T00:00:00Z"), text("2026-03-02T00:00:00Z")},
		{3, "dd04", text("Dormant"), false, 2, 0, text("2025-10-01T00:00:00Z"), text("2025-11-01T00:00:00Z")},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("nodes = %+v\nwant   %+v", got, want)
	}

	if len(loaded.Carried) != 2 {
		t.Fatalf("carried telemetry for %d nodes, want 2 (aa01 and dd04): %+v", len(loaded.Carried), loaded.Carried)
	}
	alpha := loaded.Carried["aa01"].Telemetry
	if alpha.BatteryMv == nil || *alpha.BatteryMv != 3700 || alpha.TemperatureC == nil || *alpha.TemperatureC != 20.5 {
		t.Errorf("aa01 carried %v mV and %v C, want 3700 from the active row and 20.5 from the inactive one", alpha.BatteryMv, alpha.TemperatureC)
	}
	dormant := loaded.Carried["dd04"]
	if dormant.Telemetry.BatteryMv == nil || *dormant.Telemetry.BatteryMv != 3500 || dormant.Telemetry.TemperatureC != nil ||
		!dormant.At.Equal(time.Date(2025, 11, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("dd04 carried %+v, want 3500 mV and no temperature at its last_seen", dormant)
	}

	var next int
	if err := tx.QueryRow(ctx, `INSERT INTO nodes (public_key, last_seen, first_seen) VALUES ('zz99', now(), now()) RETURNING id`).Scan(&next); err != nil {
		t.Fatalf("insert after load: %v", err)
	}
	if next != 4 {
		t.Errorf("next node id = %d, want 4 (sequence not reset)", next)
	}

	counts := map[string]int64{
		"nodes: key in both nodes and inactive_nodes, nodes row wins": 1,
		"nodes: skipped, type-N role":                                 1,
		"inactive_nodes: skipped, type-N role":                        1,
		"nodes: loaded active":                                        2,
		"nodes: loaded inactive":                                      1,
		"nodes.first_seen: unparseable timestamp, loaded as NULL":     1,
		"nodes: no first_seen, set to last_seen":                      1,
	}
	for name, want := range counts {
		if got := report.Count(name); got != want {
			t.Errorf("report %q = %d, want %d", name, got, want)
		}
	}
}

func TestLoadNodesStopsOnUnknownRole(t *testing.T) {
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role) VALUES ('aa01', 'Odd', 'wizard')`)
	tx := beginTx(t, newTarget(t))

	_, err := loadNodes(context.Background(), src, tx, newReport())
	if err == nil || !strings.Contains(err.Error(), "nodes_role_valid") {
		t.Fatalf("err = %v, want one naming nodes_role_valid", err)
	}
}

func TestLoadNodesStopsOnKeysThatCollideAfterLowercasing(t *testing.T) {
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role) VALUES ('AB12', 'Upper', 'repeater'), ('ab12', 'Lower', 'repeater')`)
	tx := beginTx(t, newTarget(t))

	_, err := loadNodes(context.Background(), src, tx, newReport())
	if err == nil || !strings.Contains(err.Error(), "appears twice") {
		t.Fatalf("err = %v, want a duplicate-key error", err)
	}
}

func TestLoadNodesFillsMissingTimes(t *testing.T) {
	ctx := context.Background()
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role, last_seen, first_seen, advert_count, foreign_advert, multibyte_sup) VALUES
			('aa01', 'NoLast', 'repeater', NULL, '2026-01-02T00:00:00Z', 1, 0, 0),
			('bb02', 'NoFirst', 'repeater', '2026-03-04T00:00:00Z', NULL, 1, 0, 0),
			('cc03', 'Neither', 'repeater', NULL, NULL, 1, 0, 0)`)
	tx := beginTx(t, newTarget(t))
	report := newReport()

	if _, err := loadNodes(ctx, src, tx, report); err != nil {
		t.Fatalf("loadNodes: %v", err)
	}

	type times struct{ First, Last string }
	got := map[string]times{}
	rows, err := tx.Query(ctx, `SELECT public_key,
		to_char(first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		to_char(last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') FROM nodes`)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var seen times
		if err := rows.Scan(&key, &seen.First, &seen.Last); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[key] = seen
	}
	want := map[string]times{
		"aa01": {"2026-01-02T00:00:00Z", "2026-01-02T00:00:00Z"},
		"bb02": {"2026-03-04T00:00:00Z", "2026-03-04T00:00:00Z"},
		"cc03": {"1970-01-01T00:00:00Z", "1970-01-01T00:00:00Z"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("times = %v, want %v", got, want)
	}
	for name, wantCount := range map[string]int64{
		"nodes: no last_seen, set to first_seen":                   1,
		"nodes: no first_seen, set to last_seen":                   1,
		"nodes: no first_seen or last_seen, both set to the epoch": 1,
	} {
		if n := report.Count(name); n != wantCount {
			t.Errorf("report %q = %d, want %d", name, n, wantCount)
		}
	}
}

func TestLoadNodesKeepsDefaultScope(t *testing.T) {
	ctx := context.Background()
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role, default_scope) VALUES
			('aa01', 'Alpha', 'repeater', '#oh'),
			('bb02', 'Beta', 'repeater', NULL),
			('cc03', 'Gamma', 'repeater', ''),
			('ee05', 'Echo', 'repeater', NULL)`,
		`INSERT INTO inactive_nodes (public_key, name, role, default_scope) VALUES
			('dd04', 'Dormant', 'companion', '#ky'),
			('ee05', 'Echo (old)', 'repeater', '#old')`)
	tx := beginTx(t, newTarget(t))

	if _, err := loadNodes(ctx, src, tx, newReport()); err != nil {
		t.Fatalf("loadNodes: %v", err)
	}

	rows, err := tx.Query(ctx, `SELECT public_key, default_scope FROM nodes ORDER BY public_key`)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	defer rows.Close()
	got := map[string]*string{}
	for rows.Next() {
		var key string
		var scope *string
		if err := rows.Scan(&key, &scope); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[key] = scope
	}
	rows.Close()
	want := map[string]*string{
		"aa01": text("#oh"),
		"bb02": nil,
		"cc03": text(""),
		"dd04": text("#ky"),
		"ee05": nil,
	}
	if !reflect.DeepEqual(got, want) {
		for key, scope := range want {
			if !reflect.DeepEqual(got[key], scope) {
				t.Errorf("default_scope of %s = %s, want %s", key, deref(got[key]), deref(scope))
			}
		}
	}
}

func TestLoadNodesLoadsConfiguredScopeAsDeclaredRegions(t *testing.T) {
	ctx := context.Background()
	src := newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role, last_seen, configured_scope, configured_scope_at) VALUES
			('aa01', 'Alpha', 'repeater', '2026-03-05T00:00:00Z', '#cvg,#dayton,*', '2026-03-02T00:00:00Z'),
			('bb02', 'Beta', 'repeater', '2026-03-06T00:00:00Z', '', '2026-03-03T00:00:00Z'),
			('cc03', 'Gamma', 'repeater', '2026-03-07T00:00:00Z', '#lex', NULL),
			('dd04', 'Delta', 'repeater', '2026-03-08T00:00:00Z', NULL, NULL)`)
	tx := beginTx(t, newTarget(t))
	report := newReport()

	if _, err := loadNodes(ctx, src, tx, report); err != nil {
		t.Fatalf("loadNodes: %v", err)
	}

	rows, err := tx.Query(ctx, `SELECT target || '|' || source || '|' || rx_pubkey || '|' || array_to_string(regions, ',') || '|' ||
		to_char(observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') FROM node_declared_regions ORDER BY target`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
	}
	rows.Close()
	want := []string{
		"aa01|neighbors_report|unknown|#cvg,#dayton,*|2026-03-02",
		"bb02|neighbors_report|unknown||2026-03-03",
		"cc03|neighbors_report|unknown|#lex|2026-03-07",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("declared regions = %v, want %v", got, want)
	}
	if n := report.Count("nodes: configured_scope loaded as declared regions"); n != 3 {
		t.Errorf("declared regions loaded = %d, want 3", n)
	}
	if n := report.Count("nodes: configured_scope has no time, declared at last_seen"); n != 1 {
		t.Errorf("timeless scopes = %d, want 1", n)
	}
}

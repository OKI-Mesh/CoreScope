package main

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func mustTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed
}

func mustCutoff(t *testing.T, value string) Cutoff {
	t.Helper()
	cutoff, err := ParseCutoff(value)
	if err != nil {
		t.Fatalf("ParseCutoff(%q): %v", value, err)
	}
	return cutoff
}

// seedWindow is a snapshot of seven transmissions spread over four UTC days,
// (a scope needs a transport route, so those two use route 0) built so a cutoff at 2026-03-03T00:00:00Z has rows on both sides:
//
//	id  first_seen            last heard            kept at 03-03  payload route scope  channel
//	1   03-01 10:00:00        = first_seen          no             4       1     -      -
//	2   03-02 23:59:59        = first_seen          no             4       1     -      -
//	3   03-02 12:00:00        03-03 00:00:00        yes (re-seen)  2       0     #oh    -
//	4   03-03 00:00:00        = first_seen          yes (at it)    5       1     -      wardriving
//	5   03-04 08:00:00        = first_seen          yes            5       0     #oh    enc_3A
//	6   03-01 05:00:00        = first_seen          no             5       1     -      enc_3A
//	7   03-02 01:00:00        = first_seen          no             NULL    NULL  -      -
//
// Observation 2 repeats observation 1 after normalising (dropped), observation 9
// has no timestamp (skipped) and observation 11 names a transmission that does
// not exist (skipped). The other eight are what a full load stores: four on
// transmissions the cutoff keeps (5, 6, 7, 8) and four on ones it cuts.
func seedWindow(t *testing.T) *Source {
	t.Helper()
	at := func(value string) int64 { return mustTime(t, value).Unix() }
	base := at("2026-03-01T00:00:00Z")
	return newSnapshot(t,
		`INSERT INTO nodes (public_key, name, role) VALUES ('aa01', 'Alpha', 'repeater'), ('bb02', 'Beta', 'repeater')`,
		`INSERT INTO observers (rowid, id, name, iata, last_seen, first_seen) VALUES
			(1, 'AB01', 'One', 'CVG', '2026-04-01T00:00:00Z', '2026-01-01T00:00:00Z'),
			(2, 'ab02', 'Two', 'DAY', '2026-04-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		fmt.Sprintf(`INSERT INTO transmissions (id, raw_hex, hash, first_seen, route_type, payload_type, decoded_json, channel_hash, scope_name, last_seen) VALUES
			(1, '010001', 'h1', '2026-03-01T10:00:00Z', 1, 4, '{"type":"ADVERT","pubKey":"AA01"}', NULL, NULL, 0),
			(2, '010002', 'h2', '2026-03-02T23:59:59Z', 1, 4, NULL, NULL, NULL, 0),
			(3, '08CE6F000000AABB03', 'h3', '2026-03-02T12:00:00Z', 0, 2, '{"srcPubKey":"aa01","destPubKey":"BB02"}', NULL, '#oh', %d),
			(4, '010004', 'h4', '2026-03-03T00:00:00Z', 1, 5, '{"pubKey":"ffff"}', 'wardriving', NULL, 0),
			(5, '08CE6F000000AABB05', 'h5', '2026-03-04T08:00:00Z', 0, 5, '{"pubKey":', 'enc_3A', '#oh', 0),
			(6, '010006', 'h6', '2026-03-01T05:00:00Z', 1, 5, NULL, 'enc_3A', NULL, 0),
			(7, '010007', 'h7', '2026-03-02T01:00:00Z', NULL, NULL, NULL, NULL, NULL, 0)`, at("2026-03-03T00:00:00Z")),
		fmt.Sprintf(`INSERT INTO observations (id, transmission_id, observer_idx, direction, snr, rssi, score, path_json, timestamp, resolved_path, raw_hex) VALUES
			(1, 1, 1, 'RX', 5.5, -90, 1, '["AA"]', %[1]d, NULL, NULL),
			(2, 1, 1, 'RX', 6.5, -91, 1, '["aa"]', %[2]d, NULL, NULL),
			(3, 1, 2, NULL, NULL, NULL, NULL, '[]', %[3]d, NULL, NULL),
			(4, 2, 2, NULL, 2.0, -100, NULL, '[]', %[4]d, NULL, NULL),
			(5, 3, 1, 'RX', 3.0, -80, 2, '["AA","BB"]', %[5]d, '["aa01","bb02"]', NULL),
			(6, 3, NULL, NULL, 1.0, NULL, NULL, '[]', %[6]d, NULL, NULL),
			(7, 4, 2, NULL, -1.5, -110, NULL, '[]', %[7]d, NULL, NULL),
			(8, 5, 1, NULL, 7.0, -70, NULL, '[]', %[8]d, NULL, NULL),
			(9, 5, 1, NULL, 8.0, -60, NULL, '["CC"]', 0, NULL, NULL),
			(10, 6, 2, NULL, 4.0, NULL, NULL, '[]', %[9]d, NULL, NULL),
			(11, 99, 1, NULL, 9.0, -50, NULL, '[]', %[10]d, NULL, NULL)`,
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8, base+9, base+10))
}

// loadInto runs the whole load against a fresh migrated database and returns
// the open transaction, which is rolled back when the test ends.
func loadInto(t *testing.T, src *Source, cutoff Cutoff) (pgx.Tx, *Report) {
	t.Helper()
	tx := beginTx(t, newTarget(t))
	report := newReport()
	if err := load(context.Background(), src, tx, cutoff, report); err != nil {
		t.Fatalf("load with cutoff %s: %v", cutoff, err)
	}
	return tx, report
}

func queryStrings(t *testing.T, tx pgx.Tx, query string, args ...any) []string {
	t.Helper()
	rows, err := tx.Query(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatalf("scan %q: %v", query, err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return values
}

func expectCounts(t *testing.T, report *Report, want map[string]int64) {
	t.Helper()
	for name, count := range want {
		if got := report.Count(name); got != count {
			t.Errorf("report %q = %d, want %d", name, got, count)
		}
	}
}

func TestLoadWithCutoff(t *testing.T) {
	cutoff := mustCutoff(t, "2026-03-03T00:00:00Z")
	tx, report := loadInto(t, seedWindow(t), cutoff)

	if got, want := queryStrings(t, tx, `SELECT id::text FROM transmissions ORDER BY id`), []string{"3", "4", "5"}; !reflect.DeepEqual(got, want) {
		t.Errorf("loaded transmissions = %v, want %v (3 was re-seen at the cutoff, 4 is exactly at it)", got, want)
	}
	if got, want := queryStrings(t, tx, `SELECT id::text FROM observations ORDER BY id`), []string{"5", "6", "7", "8"}; !reflect.DeepEqual(got, want) {
		t.Errorf("loaded observations = %v, want %v (observations of cut transmissions never load)", got, want)
	}

	expectCounts(t, report, map[string]int64{
		"transmissions: loaded":                                            3,
		"transmissions: excluded by the cutoff":                            4,
		"observations: loaded":                                             4,
		"observations: excluded by the cutoff":                             4,
		"observations: duplicate of a lower id after normalising, dropped": 1,
		"observations: skipped, no usable timestamp":                       1,
		"observations: skipped, transmission missing":                      1,
		"rollups: transmissions counted over all hours":                    7,
		"rollups: observations counted over all hours":                     8,
		"rollups: packet_stats_hourly rows written":                        5,
		"rollups: observer_stats_hourly rows written":                      5,
		"rollups: channel_stats_hourly rows written":                       1,
		"rollups: rollup_state rows written":                               1,
	})
}

func TestLoadWithCutoffSeedsTheHoursBeforeIt(t *testing.T) {
	cutoff := mustCutoff(t, "2026-03-03T00:00:00Z")
	tx, _ := loadInto(t, seedWindow(t), cutoff)
	contents := readRollups(t, tx, mustTime(t, "2026-01-01T00:00:00Z"), mustTime(t, "2027-01-01T00:00:00Z"), true)

	want := rollupContents{
		packets: []string{
			`("2026-03-01 05:00:00",5,1,,1,0,1,1,3)`,
			`("2026-03-01 10:00:00",4,1,,1,0,1,2,3)`,
			`("2026-03-02 01:00:00",-1,-1,,,0,1,0,3)`,
			`("2026-03-02 12:00:00",2,0,#oh,1,0,1,2,9)`,
			`("2026-03-02 23:00:00",4,1,,1,0,1,1,3)`,
		},
		observers: []string{
			`("2026-03-01 05:00:00",2,1,1,4,4,4,0,,,)`,
			`("2026-03-01 10:00:00",1,1,1,5.5,5.5,5.5,1,-90,-90,-90)`,
			`("2026-03-01 10:00:00",2,1,0,,,,0,,,)`,
			`("2026-03-02 12:00:00",1,1,1,3,3,3,1,-80,-80,-80)`,
			`("2026-03-02 23:00:00",2,1,1,2,2,2,1,-100,-100,-100)`,
		},
		channels: []string{`("2026-03-01 05:00:00",3A,t,1)`},
	}
	if !reflect.DeepEqual(contents, want) {
		t.Errorf("seeded rollups = %+v\nwant            %+v", contents, want)
	}
	if got, want := queryStrings(t, tx, `SELECT to_char(rolled_through AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') FROM rollup_state WHERE name = 'hourly'`), []string{"2026-03-03T00:00:00Z"}; !reflect.DeepEqual(got, want) {
		t.Errorf("rolled_through = %v, want %v", got, want)
	}
}

func TestLoadWithoutCutoffLoadsEverythingAndSeedsNothing(t *testing.T) {
	tx, report := loadInto(t, seedWindow(t), Cutoff{})

	if got, want := queryStrings(t, tx, `SELECT count(*)::text FROM transmissions`), []string{"7"}; !reflect.DeepEqual(got, want) {
		t.Errorf("transmissions = %v, want %v", got, want)
	}
	if got, want := queryStrings(t, tx, `SELECT count(*)::text FROM observations`), []string{"8"}; !reflect.DeepEqual(got, want) {
		t.Errorf("observations = %v, want %v", got, want)
	}
	contents := readRollups(t, tx, mustTime(t, "2026-01-01T00:00:00Z"), mustTime(t, "2027-01-01T00:00:00Z"), true)
	if len(contents.packets)+len(contents.observers)+len(contents.channels) != 0 {
		t.Errorf("rollup rows after a full load = %+v, want none (the job computes every hour)", contents)
	}
	if got, want := queryStrings(t, tx, `SELECT to_char(rolled_through AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') FROM rollup_state WHERE name = 'hourly'`), []string{"2026-03-01T00:00:00Z"}; !reflect.DeepEqual(got, want) {
		t.Errorf("rolled_through = %v, want %v (midnight of the oldest loaded day)", got, want)
	}
	expectCounts(t, report, map[string]int64{
		"transmissions: excluded by the cutoff": 0,
		"observations: excluded by the cutoff":  0,
	})
}

func TestLoadTransmissionsCutoffKeepsEntriesForCutRows(t *testing.T) {
	ctx := context.Background()
	src := seedWindow(t)
	tx := beginTx(t, newTarget(t))
	report := newReport()
	nodes, err := loadNodes(ctx, src, tx, report)
	if err != nil {
		t.Fatalf("loadNodes: %v", err)
	}
	loaded, err := loadTransmissions(ctx, src, tx, nodes, mustCutoff(t, "2026-03-03T00:00:00Z"), newRollups(), report)
	if err != nil {
		t.Fatalf("loadTransmissions: %v", err)
	}

	for id, wantKept := range map[int64]bool{1: false, 2: false, 3: true, 4: true, 5: true, 6: false, 7: false} {
		entry, found := loaded.Find(id)
		if !found || entry.kept != wantKept {
			t.Errorf("Find(%d) = (kept %v, found %v), want kept %v", id, entry.kept, found, wantKept)
		}
		if loaded.Has(id) != wantKept {
			t.Errorf("Has(%d) = %v, want %v", id, loaded.Has(id), wantKept)
		}
	}
	if _, found := loaded.Find(8); found {
		t.Error("Find(8) found a transmission the source does not have")
	}

	var next int64
	if err := tx.QueryRow(ctx, `INSERT INTO transmissions (raw_hex, hash, first_seen, last_seen) VALUES ('\x00', 'next', now(), now()) RETURNING id`).Scan(&next); err != nil {
		t.Fatalf("insert after load: %v", err)
	}
	if next != 6 {
		t.Errorf("next transmission id = %d, want 6 (the sequence follows the highest loaded id)", next)
	}
}

func TestReconciliationFailsWhenTheCutoffBucketIsMiscounted(t *testing.T) {
	ctx := context.Background()
	cutoff := mustCutoff(t, "2026-03-03T00:00:00Z")
	src := seedWindow(t)
	tx, report := loadInto(t, src, cutoff)

	report.Add("observations: excluded by the cutoff", 1)
	err := validate(ctx, src, tx, cutoff, newRollups(), report)
	if err == nil {
		t.Fatal("validate accepted an observations bucket that is one too large")
	}
}

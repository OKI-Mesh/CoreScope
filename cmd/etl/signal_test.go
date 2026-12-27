package main

import (
	"context"
	"reflect"
	"testing"
)

func seedSignals(t *testing.T) *Source {
	t.Helper()
	return newSnapshot(t,
		`INSERT INTO observers (rowid, id, name, iata, last_seen, first_seen, noise_floor) VALUES
			(1, 'AB01', 'One', 'CVG', '2026-04-01T00:00:00Z', '2026-01-01T00:00:00Z', 0),
			(2, 'ab02', 'Two', 'DAY', '2026-04-01T00:00:00Z', '2026-01-01T00:00:00Z', -112.5)`,
		`INSERT INTO transmissions (id, raw_hex, hash, first_seen, route_type, payload_type) VALUES
			(1, '010099', 'h1', '2026-03-01T00:00:00Z', 1, 0)`,
		`INSERT INTO observations (id, transmission_id, observer_idx, snr, rssi, path_json, timestamp, raw_hex) VALUES
			(1, 1, 1, 5.5, -90, '["aa"]', 1773532800, NULL),
			(2, 1, 1, -12, 119, '["bb"]', 1773532801, NULL),
			(3, 1, 1, 0, 0, '["cc"]', 1773532802, NULL),
			(4, 1, 1, 3.25, 0, '["dd"]', 1773532803, NULL),
			(5, 1, 1, 0, -95, '["ee"]', 1773532804, NULL),
			(6, 1, 2, 2, NULL, '["aa"]', 1773532805, NULL)`,
		`INSERT INTO observer_metrics (observer_id, timestamp, noise_floor, battery_mv) VALUES
			('ab01', '2026-03-01T00:00:00Z', 0, 4000),
			('ab01', '2026-03-01T00:05:00Z', -110.5, 4000)`)
}

// The load stores what the radio measured: a wrapped RSSI becomes its dBm, the 0
// of an empty pair becomes no reading, and a noise floor of 0 becomes no reading.
func TestLoadStoresTheMeasuredSignalAndNoiseFloor(t *testing.T) {
	ctx := context.Background()
	src := seedSignals(t)
	tx, report := loadInto(t, src, Cutoff{})

	type signal struct {
		ID        int64
		SNR, RSSI *float64
	}
	rows, err := tx.Query(ctx, `SELECT id, snr, rssi FROM observations ORDER BY id`)
	if err != nil {
		t.Fatalf("read observations: %v", err)
	}
	var got []signal
	for rows.Next() {
		var s signal
		if err := rows.Scan(&s.ID, &s.SNR, &s.RSSI); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, s)
	}
	rows.Close()
	f := func(v float64) *float64 { return &v }
	want := []signal{
		{1, f(5.5), f(-90)},
		{2, f(-12), f(-137)},
		{3, nil, nil},
		{4, f(3.25), nil},
		{5, f(0), f(-95)},
		{6, f(2), nil},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("observations = %v, want %v", got, want)
	}

	var observerFloor *float64
	if err := tx.QueryRow(ctx, `SELECT noise_floor FROM observers WHERE pubkey = 'ab01'`).Scan(&observerFloor); err != nil || observerFloor != nil {
		t.Errorf("observer ab01 noise_floor = %v, %v, want none", observerFloor, err)
	}
	var metricFloors []*float64
	metricRows, err := tx.Query(ctx, `SELECT noise_floor FROM observer_metrics ORDER BY timestamp`)
	if err != nil {
		t.Fatalf("read observer_metrics: %v", err)
	}
	for metricRows.Next() {
		var v *float64
		if err := metricRows.Scan(&v); err != nil {
			t.Fatalf("scan metric: %v", err)
		}
		metricFloors = append(metricFloors, v)
	}
	metricRows.Close()
	if !reflect.DeepEqual(metricFloors, []*float64{nil, f(-110.5)}) {
		t.Errorf("observer_metrics noise floors = %v, want [none -110.5]", metricFloors)
	}

	expectCounts(t, report, map[string]int64{
		"observations: wrapped RSSI converted to dBm":         1,
		"observations: RSSI 0 set to no reading":              2,
		"observations: SNR 0 beside RSSI 0 set to no reading": 1,
		"observers: noise floor 0 set to no reading":          1,
		"observer_metrics: noise floor 0 set to no reading":   1,
	})
}

// The sampled comparison of source rows with stored rows must expect the measured
// signal, or every correct load that holds a wrapped RSSI would fail it.
func TestCompareSamplesExpectsTheMeasuredSignal(t *testing.T) {
	src := seedSignals(t)
	tx, report := loadInto(t, src, Cutoff{})
	if err := compareSamples(context.Background(), src, tx, report); err != nil {
		t.Fatalf("compareSamples on a correct load: %v", err)
	}
}

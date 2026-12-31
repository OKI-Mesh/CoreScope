package main

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These tests load a real snapshot, so they skip unless ETL_SNAPSHOT points at
// one and ETL_SINCE holds the cutoff to load it with (a UTC midnight, RFC3339).
// The parity test loads the snapshot twice, so it also needs ETL_PARITY=1. Run
// them with a long timeout, for example: go test -timeout 3h -run Snapshot -v.

func snapshotAndCutoff(t *testing.T) (*Source, Cutoff) {
	t.Helper()
	path, since := os.Getenv("ETL_SNAPSHOT"), os.Getenv("ETL_SINCE")
	if path == "" || since == "" {
		t.Skip("ETL_SNAPSHOT and ETL_SINCE are not both set")
	}
	cutoff := mustCutoff(t, since)
	if !cutoff.IsSet() {
		t.Fatal("ETL_SINCE is empty")
	}
	src, err := openSource(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src, cutoff
}

func TestSnapshotRollupTotalsEqualTheSourceCounts(t *testing.T) {
	src, cutoff := snapshotAndCutoff(t)
	ctx := context.Background()
	tx, report := loadInto(t, src, cutoff)

	var sourceTransmissions, sourceObservations int64
	if err := src.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM transmissions), (SELECT count(*) FROM observations)`).
		Scan(&sourceTransmissions, &sourceObservations); err != nil {
		t.Fatal(err)
	}

	var seededTransmissions, seededObservations, liveTransmissions, liveObservations int64
	if err := tx.QueryRow(ctx, `SELECT
		COALESCE((SELECT sum(transmissions) FROM packet_stats_hourly), 0)::bigint,
		COALESCE((SELECT sum(observations) FROM packet_stats_hourly), 0)::bigint,
		(SELECT count(*) FROM transmissions WHERE first_seen >= $1),
		(SELECT count(*) FROM observations o JOIN transmissions t ON t.id = o.transmission_id WHERE t.first_seen >= $1)`, cutoff.Boundary()).
		Scan(&seededTransmissions, &seededObservations, &liveTransmissions, &liveObservations); err != nil {
		t.Fatal(err)
	}

	if got := seededTransmissions + liveTransmissions; got != sourceTransmissions {
		t.Errorf("transmissions over all hours = %d, source has %d", got, sourceTransmissions)
	}
	dropped := report.Count("observations: duplicate of a lower id after normalising, dropped") +
		report.Count("observations: skipped, transmission missing") +
		report.Count("observations: skipped, no usable timestamp")
	if got := seededObservations + liveObservations; got != sourceObservations-dropped {
		t.Errorf("observations over all hours = %d, source has %d less %d counted drops = %d", got, sourceObservations, dropped, sourceObservations-dropped)
	}
	t.Logf("transmissions %d, observations %d (%d dropped), cutoff %s", sourceTransmissions, sourceObservations, dropped, cutoff)
}

// independentNodeKeys reads the three key fields without the decoder package's
// extractor, so a mistake in it cannot hide itself.
func independentNodeKeys(decodedJSON string) []string {
	var fields map[string]any
	if json.Unmarshal([]byte(decodedJSON), &fields) != nil {
		return nil
	}
	seen := map[string]bool{}
	var keys []string
	for _, name := range []string{"pubKey", "destPubKey", "srcPubKey"} {
		value, ok := fields[name].(string)
		key := strings.ToLower(strings.TrimSpace(value))
		if ok && key != "" && !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func TestSnapshotNodeKeysMatchAnIndependentParse(t *testing.T) {
	src, cutoff := snapshotAndCutoff(t)
	ctx := context.Background()
	tx, _ := loadInto(t, src, cutoff)

	ids := queryStrings(t, tx, `SELECT id::text FROM transmissions ORDER BY random() LIMIT 5000`)
	if len(ids) == 0 {
		t.Fatal("no transmissions loaded")
	}
	mismatches := 0
	for _, idText := range ids {
		id, err := strconv.ParseInt(idText, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		var decodedJSON *string
		if err := src.db.QueryRowContext(ctx, `SELECT decoded_json FROM transmissions WHERE id = ?`, id).Scan(&decodedJSON); err != nil {
			t.Fatal(err)
		}
		var want []string
		if decodedJSON != nil {
			want = independentNodeKeys(*decodedJSON)
		}
		got := queryStrings(t, tx, `SELECT pubkey FROM transmission_nodes WHERE transmission_id = $1 ORDER BY pubkey`, id)
		if len(want) == 0 && len(got) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			mismatches++
			if mismatches <= maxReportedMismatches {
				t.Errorf("transmission %d: transmission_nodes holds %v, an independent parse gives %v", id, got, want)
			}
		}
	}
	t.Logf("compared %d transmissions, %d mismatched", len(ids), mismatches)
}

func TestSnapshotSeededRollupsMatchAFullLoad(t *testing.T) {
	if os.Getenv("ETL_PARITY") == "" {
		t.Skip("ETL_PARITY is not set; this test loads the snapshot twice")
	}
	src, cutoff := snapshotAndCutoff(t)

	oracle, _ := loadInto(t, src, Cutoff{})
	var first, end time.Time
	if err := oracle.QueryRow(context.Background(),
		`SELECT date_trunc('hour', min(first_seen), 'UTC'), date_trunc('hour', max(first_seen), 'UTC') + interval '1 hour' FROM transmissions`).Scan(&first, &end); err != nil {
		t.Fatal(err)
	}
	recomputeRollups(t, oracle, first, end)
	windowed, _ := loadInto(t, src, cutoff)

	want, got := readRollups(t, oracle, first, cutoff.Boundary(), false), readRollups(t, windowed, first, cutoff.Boundary(), false)
	if !reflect.DeepEqual(want, got) {
		t.Errorf("seeded hours differ from the recompute of a full load: %d packet, %d observer, %d channel rows against %d, %d, %d",
			len(got.packets), len(got.observers), len(got.channels), len(want.packets), len(want.observers), len(want.channels))
	}
	if differences := sameSums(observerSums(t, oracle, first, cutoff.Boundary()), observerSums(t, windowed, first, cutoff.Boundary())); len(differences) > 0 {
		t.Errorf("seeded observer sums differ from the recompute: %v", differences)
	}

	recomputeRollups(t, windowed, cutoff.Boundary(), end)
	want, got = readRollups(t, oracle, first, end, false), readRollups(t, windowed, first, end, false)
	if !reflect.DeepEqual(want, got) {
		t.Errorf("rollups after the job ran differ from the oracle")
	}
	if differences := sameSums(observerSums(t, oracle, first, end), observerSums(t, windowed, first, end)); len(differences) > 0 {
		t.Errorf("observer sums after the job ran differ from the oracle: %v", differences)
	}
}

package main

import (
	"context"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5"
)

func TestRollupsCountTransmissionsAndObservationsInTheFirstSeenHour(t *testing.T) {
	rollups := newRollups()
	scope := "#oh"
	channel := "wardriving"
	march1 := time.Date(2026, 3, 1, 23, 59, 59, 0, time.UTC)
	march2 := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

	oneByte, twoBytes := types.RawFrame{0x11, 0x00, 0xAA}, types.RawFrame{0x11, 0x40, 0xAA, 0xBB}
	unscoped := rollups.AddTransmission(march1, 4, 1, 0, nil, nil, false, oneByte)
	sameKey := rollups.AddTransmission(march1.Add(-30*time.Minute), 4, 1, 0, nil, nil, false, oneByte)
	scoped := rollups.AddTransmission(march1, 4, 1, 0, &scope, nil, false, oneByte)
	nextHour := rollups.AddTransmission(march2, 5, 1, 0, nil, &channel, false, oneByte)
	otherSize := rollups.AddTransmission(march1, 4, 1, 0, nil, nil, false, twoBytes)
	if otherSize == unscoped {
		t.Error("transmissions with different path hash sizes share a bucket")
	}
	if got := rollups.packets[unscoped].bytes; got != 6 {
		t.Errorf("bytes of the two one-byte-hash transmissions = %d, want 6", got)
	}
	if unscoped != sameKey {
		t.Errorf("two transmissions with one key got buckets %d and %d, want the same", unscoped, sameKey)
	}
	if unscoped == scoped {
		t.Error("a scoped and an unscoped transmission share a bucket")
	}

	observer := int64(7)
	snr, rssi := 5.5, -90.0
	lowSNR := -1.0
	rollups.AddObservation(unscoped, &observer, &snr, &rssi)
	rollups.AddObservation(unscoped, &observer, &lowSNR, nil)
	rollups.AddObservation(unscoped, nil, &snr, &rssi)
	rollups.AddObservation(nextHour, &observer, nil, nil)

	if got, want := rollups.TotalsBefore(march2), (RollupTotals{Transmissions: 4, Observations: 3, ObserverObservations: 2}); got != want {
		t.Errorf("TotalsBefore(03-02 00:00) = %+v, want %+v", got, want)
	}
	if got, want := rollups.TotalsFrom(march2), (RollupTotals{Transmissions: 1, Observations: 1, ObserverObservations: 1, ChannelMessages: 1}); got != want {
		t.Errorf("TotalsFrom(03-02 00:00) = %+v, want %+v", got, want)
	}
	if got, want := rollups.TotalsFrom(time.Time{}).Transmissions, int64(5); got != want {
		t.Errorf("transmissions over all hours = %d, want %d", got, want)
	}

	oldest, found := rollups.OldestHour()
	if !found || !oldest.Equal(time.Date(2026, 3, 1, 23, 0, 0, 0, time.UTC)) {
		t.Errorf("OldestHour() = (%v, %v), want 2026-03-01 23:00", oldest, found)
	}
	if _, found := newRollups().OldestHour(); found {
		t.Error("OldestHour() found an hour in an empty accumulator")
	}
}

func TestMeasurementKeepsCountSumMinimumAndMaximum(t *testing.T) {
	var m measurement
	if sum, lowest, highest := m.stats(); sum != nil || lowest != nil || highest != nil {
		t.Errorf("an empty measurement has stats (%v, %v, %v), want none", sum, lowest, highest)
	}
	for _, v := range []float64{2, -3.5, 7} {
		m.add(v)
	}
	sum, lowest, highest := m.stats()
	if m.count != 3 || *sum != 5.5 || *lowest != -3.5 || *highest != 7 {
		t.Errorf("measurement = (count %d, sum %v, min %v, max %v), want (3, 5.5, -3.5, 7)", m.count, *sum, *lowest, *highest)
	}
}

// rollupContents is every row of the three rollup tables as text, in a fixed order.
type rollupContents struct {
	packets   []string
	observers []string
	channels  []string
}

// readRollups reads the rollup rows for the hours in [from, to). Without sums
// the observer rows leave out snr_sum and rssi_sum, which a full-size
// comparison has to check with a tolerance because floating-point sums depend
// on the order of the additions.
func readRollups(t *testing.T, tx pgx.Tx, from, to time.Time, withSums bool) rollupContents {
	t.Helper()
	observerColumns := "hour AT TIME ZONE 'UTC', observer_idx, observations, snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max"
	if !withSums {
		observerColumns = "hour AT TIME ZONE 'UTC', observer_idx, observations, snr_count, snr_min, snr_max, rssi_count, rssi_min, rssi_max"
	}
	return rollupContents{
		packets: queryStrings(t, tx, `SELECT ROW(hour AT TIME ZONE 'UTC', payload_type, route_type, scope_name, hash_size, payload_version, transmissions, observations, bytes)::text
			FROM packet_stats_hourly WHERE hour >= $1 AND hour < $2
			ORDER BY hour, payload_type, route_type, COALESCE(scope_name, ''), COALESCE(hash_size, 0)`, from, to),
		observers: queryStrings(t, tx, `SELECT ROW(`+observerColumns+`)::text
			FROM observer_stats_hourly WHERE hour >= $1 AND hour < $2 ORDER BY hour, observer_idx`, from, to),
		channels: queryStrings(t, tx, `SELECT ROW(hour AT TIME ZONE 'UTC', channel_hash, channel_encrypted, messages)::text
			FROM channel_stats_hourly WHERE hour >= $1 AND hour < $2 ORDER BY hour, channel_hash, channel_encrypted`, from, to),
	}
}

// observerSums are the floating-point sums per observer and hour.
func observerSums(t *testing.T, tx pgx.Tx, from, to time.Time) map[string][2]float64 {
	t.Helper()
	rows, err := tx.Query(context.Background(), `SELECT hour::text || '/' || observer_idx, COALESCE(snr_sum, 0), COALESCE(rssi_sum, 0)
		FROM observer_stats_hourly WHERE hour >= $1 AND hour < $2`, from, to)
	if err != nil {
		t.Fatalf("read observer sums: %v", err)
	}
	defer rows.Close()
	sums := map[string][2]float64{}
	for rows.Next() {
		var key string
		var snr, rssi float64
		if err := rows.Scan(&key, &snr, &rssi); err != nil {
			t.Fatalf("scan observer sums: %v", err)
		}
		sums[key] = [2]float64{snr, rssi}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read observer sums: %v", err)
	}
	return sums
}

// sameSums reports the observer-hours whose sums differ by more than rounding.
func sameSums(want, got map[string][2]float64) []string {
	var differences []string
	for key, expected := range want {
		actual, found := got[key]
		if !found {
			differences = append(differences, key+" is missing")
			continue
		}
		for i, name := range []string{"snr_sum", "rssi_sum"} {
			if math.Abs(expected[i]-actual[i]) > 1e-6*math.Max(1, math.Abs(expected[i])) {
				differences = append(differences, key+" "+name)
			}
		}
	}
	for key := range got {
		if _, found := want[key]; !found {
			differences = append(differences, key+" is unexpected")
		}
	}
	return differences
}

const rollupQueriesPath = "../../internal/database/postgres/queries/rollups.sql"

// rollupQuery returns the text of one named query from rollups.sql, the file
// the rollup job's sqlc code is generated from, with its two named parameters
// as $1 (@from_hour) and $2 (@to_hour).
func rollupQuery(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(rollupQueriesPath)
	if err != nil {
		t.Fatalf("read %s: %v", rollupQueriesPath, err)
	}
	blocks := strings.Split(string(data), "-- name: ")
	for _, block := range blocks[1:] {
		header, body, _ := strings.Cut(block, "\n")
		if strings.Fields(header)[0] != name {
			continue
		}
		var lines []string
		for _, line := range strings.Split(body, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "--") {
				lines = append(lines, line)
			}
		}
		query := strings.TrimSuffix(strings.TrimSpace(strings.Join(lines, "\n")), ";")
		return strings.NewReplacer("@from_hour", "$1", "@to_hour", "$2").Replace(query)
	}
	t.Fatalf("%s has no query named %s", rollupQueriesPath, name)
	return ""
}

// recomputeRollups replaces the rollup rows for the hours in [from, to) with
// what the job's recompute queries make of the raw rows.
func recomputeRollups(t *testing.T, tx pgx.Tx, from, to time.Time) {
	t.Helper()
	for _, name := range []string{"DeletePacketStatsHours", "DeleteObserverStatsHours", "DeleteChannelStatsHours",
		"RecomputePacketStatsHours", "RecomputeObserverStatsHours", "RecomputeChannelStatsHours"} {
		if _, err := tx.Exec(context.Background(), rollupQuery(t, name), from, to); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestSeededRollupsMatchTheJobRecompute is the parity test. A full load is the
// oracle: the job's own recompute SQL, run over every hour of it, says what the
// rollups should hold. The load with a cutoff must have seeded exactly those
// rows for the hours before the cutoff, and the same recompute run on the
// windowed database must give the oracle's rows for the hours from it on.
func TestSeededRollupsMatchTheJobRecompute(t *testing.T) {
	src := seedWindow(t)
	cutoff := mustCutoff(t, "2026-03-03T00:00:00Z")
	first := mustTime(t, "2026-03-01T00:00:00Z")
	end := mustTime(t, "2026-03-05T00:00:00Z")

	oracle, _ := loadInto(t, src, Cutoff{})
	recomputeRollups(t, oracle, first, end)
	windowed, _ := loadInto(t, src, cutoff)

	if want, got := readRollups(t, oracle, first, cutoff.Boundary(), true), readRollups(t, windowed, first, cutoff.Boundary(), true); !reflect.DeepEqual(want, got) {
		t.Errorf("seeded hours differ from the recompute of a full load\nseeded   %+v\nrecomputed %+v", got, want)
	}
	if len(readRollups(t, oracle, first, cutoff.Boundary(), true).packets) == 0 {
		t.Fatal("the oracle has no rollup rows before the cutoff, the comparison proves nothing")
	}

	recomputeRollups(t, windowed, cutoff.Boundary(), end)
	if want, got := readRollups(t, oracle, first, end, true), readRollups(t, windowed, first, end, true); !reflect.DeepEqual(want, got) {
		t.Errorf("rollups after the job ran differ from the oracle\njob    %+v\noracle %+v", got, want)
	}
}

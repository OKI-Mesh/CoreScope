package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

func ptrTo[T any](v T) *T { return &v }

func TestCarryTelemetryKeepsWhatNoLoadedAdvertCarries(t *testing.T) {
	at := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	later := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	carried := carriedTelemetry{Telemetry: nodes.Telemetry{BatteryMv: ptrTo(3000), TemperatureC: ptrTo(20.0)}, At: at}

	t.Run("a node with no entries gets one at its last_seen", func(t *testing.T) {
		report := newReport()
		got := carryTelemetry("aa", nil, carried, report)
		if len(got) != 1 || got[0].PublicKey != "aa" || !got[0].ReportedAt.Equal(at) ||
			*got[0].Telemetry.BatteryMv != 3000 || *got[0].Telemetry.TemperatureC != 20.0 {
			t.Fatalf("entries = %+v, want one entry at %v with 3000 mV and 20 C", got, at)
		}
		if report.Count("node_history: telemetry carried over from the nodes row") != 1 {
			t.Error("the carry-over must be counted")
		}
	})

	t.Run("a value an advert already carries is left alone", func(t *testing.T) {
		entries := []nodes.HistoryEntry{
			{PublicKey: "aa", ReportedAt: at, Telemetry: nodes.Telemetry{BatteryMv: ptrTo(3700)}},
			{PublicKey: "aa", ReportedAt: later},
		}
		got := carryTelemetry("aa", entries, carried, newReport())
		if *got[0].Telemetry.BatteryMv != 3700 || got[1].Telemetry.BatteryMv != nil {
			t.Errorf("battery moved: %+v", got)
		}
		if got[1].Telemetry.TemperatureC == nil || *got[1].Telemetry.TemperatureC != 20.0 {
			t.Errorf("the missing temperature must go on the newest entry, got %+v", got[1])
		}
	})

	t.Run("nothing to carry changes nothing", func(t *testing.T) {
		report := newReport()
		entries := []nodes.HistoryEntry{{PublicKey: "aa", ReportedAt: at, Telemetry: nodes.Telemetry{BatteryMv: ptrTo(3700), TemperatureC: ptrTo(1.0)}}}
		got := carryTelemetry("aa", entries, carried, report)
		if len(got) != 1 || *got[0].Telemetry.BatteryMv != 3700 || *got[0].Telemetry.TemperatureC != 1.0 {
			t.Errorf("entries changed: %+v", got)
		}
		if report.Count("node_history: telemetry carried over from the nodes row") != 0 {
			t.Error("nothing was carried, so nothing should be counted")
		}
		if got := carryTelemetry("aa", nil, carriedTelemetry{}, newReport()); len(got) != 0 {
			t.Errorf("a node with no old telemetry got entries: %+v", got)
		}
	})
}

func TestWithoutRepeatedTimesKeepsTheFirst(t *testing.T) {
	at := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	report := newReport()
	got := withoutRepeatedTimes([]nodes.HistoryEntry{
		{PublicKey: "aa", ReportedAt: at, Name: ptrTo("first")},
		{PublicKey: "aa", ReportedAt: at, Name: ptrTo("second")},
		{PublicKey: "aa", ReportedAt: at.Add(time.Minute), Name: ptrTo("third")},
	}, report)
	if len(got) != 2 || *got[0].Name != "first" || *got[1].Name != "third" {
		t.Errorf("entries = %+v, want first and third", got)
	}
	if report.Count("node_history: dropped, same node and time as the entry before") != 1 {
		t.Error("the dropped entry must be counted")
	}
}

func TestLoadNodeHistoryReplaysTheLoadedAdverts(t *testing.T) {
	ctx := context.Background()
	tx := beginTx(t, newTarget(t))
	at := func(day, hour int) time.Time { return time.Date(2026, 3, day, hour, 0, 0, 0, time.UTC) }

	for _, key := range []string{"aa01", "bb02", "cc03", "dd04"} {
		if _, err := tx.Exec(ctx, `INSERT INTO nodes (public_key, last_seen, first_seen) VALUES ($1, $2, $2)`, key, at(2, 12)); err != nil {
			t.Fatalf("node %s: %v", key, err)
		}
	}
	for i, advert := range []struct {
		key, json string
		at        time.Time
	}{
		{"aa01", `{"name":"Alpha","lat":39.1,"lon":-84.5}`, at(2, 10)},
		{"aa01", `{"name":"Alpha","lat":39.1,"lon":-84.5}`, at(2, 11)},
		{"aa01", `{"name":"Alpha","lat":39.1,"lon":-84.5,"battery_mv":3700}`, at(2, 12)},
		{"bb02", `{"name":"Beta"}`, at(2, 10)},
		{"dd04", `not json`, at(2, 10)},
	} {
		if _, err := tx.Exec(ctx, `INSERT INTO transmissions (raw_hex, hash, first_seen, route_type, payload_type, decoded_json, from_pubkey, last_seen)
			VALUES ('\x1100', $1, $2, 1, 4, $3, $4, $2)`, fmt.Sprintf("hash%02d", i), advert.at, advert.json, advert.key); err != nil {
			t.Fatalf("advert %d: %v", i, err)
		}
	}

	loaded := &LoadedNodes{Carried: map[string]carriedTelemetry{
		"aa01": {Telemetry: nodes.Telemetry{BatteryMv: ptrTo(3000), TemperatureC: ptrTo(20.0)}, At: at(2, 12)},
		"cc03": {Telemetry: nodes.Telemetry{BatteryMv: ptrTo(3600)}, At: at(1, 9)},
	}}
	report := newReport()
	if err := loadNodeHistory(ctx, tx, loaded, report); err != nil {
		t.Fatalf("loadNodeHistory: %v", err)
	}

	rows, err := tx.Query(ctx, `SELECT node_pubkey, to_char(reported_at AT TIME ZONE 'UTC', 'MM-DD HH24:MI'), name, lat, lon, battery_mv, temperature_c
		FROM node_history ORDER BY node_pubkey, reported_at`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var key, when string
		var name *string
		var lat, lon, temp *float64
		var battery *int32
		if err := rows.Scan(&key, &when, &name, &lat, &lon, &battery, &temp); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s", key, when, historyCell(name), historyCell(lat), historyCell(lon), historyCell(battery), historyCell(temp)))
	}
	want := []string{
		"aa01|03-02 10:00|Alpha|39.1|-84.5|-|-",
		"aa01|03-02 12:00|Alpha|39.1|-84.5|3700|20",
		"bb02|03-02 10:00|Beta|-|-|-|-",
		"cc03|03-01 09:00|-|-|-|3600|-",
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %q, want %q", i, got[i], want[i])
		}
	}

	for name, count := range map[string]int64{
		"node_history: loaded":                                    4,
		"node_history: adverts replayed":                          4,
		"node_history: telemetry carried over from the nodes row": 2,
	} {
		if got := report.Count(name); got != count {
			t.Errorf("%s = %d, want %d", name, got, count)
		}
	}
	if got := report.Count("node_history: decoded_json does not parse, advert skipped"); got != 1 {
		t.Errorf("unparsable adverts = %d, want 1", got)
	}
}

func historyCell[T any](v *T) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprint(*v)
}

package main

import (
	"context"
	"strings"
	"testing"
)

func TestCompareSamplesAcceptsAFaithfulLoad(t *testing.T) {
	src := seedWindow(t)
	tx, loadReport := loadInto(t, src, Cutoff{})
	expectCounts(t, loadReport, map[string]int64{
		"validation: transmissions sampled": 7,
		"validation: observations sampled":  8,
	})

	report := newReport()
	if err := compareSamples(context.Background(), src, tx, report); err != nil {
		t.Fatalf("compareSamples: %v", err)
	}
	expectCounts(t, report, map[string]int64{
		"validation: transmissions sampled": 7,
		"validation: observations sampled":  8,
	})
}

func TestCompareSamplesCatchesWhatTheRowCountsMiss(t *testing.T) {
	cases := []struct {
		name   string
		tamper string
		want   string
	}{
		{"a measurement changed", `UPDATE observations SET snr = snr + 1 WHERE id = 5`, "observation 5 column snr"},
		{"columns swapped", `UPDATE observations SET snr = rssi, rssi = snr WHERE id = 5`, "observation 5 column snr"},
		{"a path hash lost", `UPDATE observations SET path_hash = NULL WHERE id = 5`, "observation 5 column path_hash"},
		{"a resolved hop lost", `UPDATE observations SET hop_nodes = '{}' WHERE id = 5`, "observation 5 column hop_nodes"},
		{"an observer moved", `UPDATE observations SET observer_idx = 2 WHERE id = 5`, "observation 5 column observer_idx"},
		{"a route type changed", `UPDATE transmissions SET route_type = 2 WHERE id = 1`, "transmission 1 column route_type"},
		{"a channel flag lost", `UPDATE transmissions SET channel_encrypted = false WHERE id = 6`, "transmission 6 column channel_encrypted"},
		{"a last_seen moved", `UPDATE transmissions SET last_seen = last_seen + interval '1 second' WHERE id = 3`, "transmission 3 column last_seen"},
		{"a sender dropped", `UPDATE transmissions SET from_pubkey = NULL WHERE id = 1`, "transmission 1 column from_pubkey"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src := seedWindow(t)
			tx, report := loadInto(t, src, Cutoff{})
			if _, err := tx.Exec(context.Background(), c.tamper); err != nil {
				t.Fatalf("tamper: %v", err)
			}
			err := compareSamples(context.Background(), src, tx, report)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("compareSamples = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

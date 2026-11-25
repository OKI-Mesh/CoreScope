package main

import (
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/telemetry"
	dto "github.com/prometheus/client_model/go"
)

func gatherValue(t *testing.T, store *Store, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	reg := telemetry.NewRegistry()
	reg.MustRegister(newIngestCollector(store))
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if labelsMatch(m.GetLabel(), labels) {
				if f.GetType() == dto.MetricType_COUNTER {
					return m.GetCounter().GetValue(), true
				}
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func labelsMatch(have []*dto.LabelPair, want map[string]string) bool {
	if len(have) != len(want) {
		return false
	}
	for _, l := range have {
		if want[l.GetName()] != l.GetValue() {
			return false
		}
	}
	return true
}

func TestIngestCollectorExposesTheCounters(t *testing.T) {
	store := newTestStore(t)
	store.Stats.TransmissionsInserted.Add(5)
	store.Stats.ObservationsInserted.Add(7)
	store.Stats.WriteErrors.Add(2)
	store.Stats.SignatureDrops.Add(1)

	for name, want := range map[string]float64{
		"corescope_ingest_transmissions_inserted_total": 5,
		"corescope_ingest_observations_inserted_total":  7,
		"corescope_ingest_write_errors_total":           2,
		"corescope_ingest_signature_drops_total":        1,
	} {
		got, ok := gatherValue(t, store, name, map[string]string{})
		if !ok || got != want {
			t.Errorf("%s = %v (present %v), want %v", name, got, ok, want)
		}
	}
}

func TestIngestCollectorLabelsBackfillsByName(t *testing.T) {
	store := newTestStore(t)
	store.Stats.IncBackfill("path_hops")
	store.Stats.IncBackfill("path_hops")
	got, ok := gatherValue(t, store, "corescope_ingest_backfill_updates_total", map[string]string{"name": "path_hops"})
	if !ok || got != 2 {
		t.Fatalf("backfill = %v (present %v), want 2", got, ok)
	}
}

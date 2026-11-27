package main

import (
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// decodedJSONFixtureBytes is the size of the synthetic decoded_json payload used
// below: ~0.3 MB, chosen so the per-component byte breakdown registers a
// measurable, predictable TxDecodedJsonMB rather than rounding to zero.
const decodedJSONFixtureBytes = 300_000

// TestStoreMemoryBreakdown exercises the opt-in /api/perf?mem=1 diagnostic: the
// flood-forward (route_type 0/1) share and the per-component byte breakdown,
// over a hand-built store.
func TestStoreMemoryBreakdown(t *testing.T) {
	rt0, rt1, rt2 := types.RouteType(0), types.RouteType(1), types.RouteType(2)
	obs := func(id, pj string) *StoreObs {
		return &StoreObs{ObserverID: id, ObserverName: "obs-" + id, PathJSON: pj}
	}
	bigJSON := strings.Repeat("x", decodedJSONFixtureBytes)
	s := &PacketStore{}
	s.packets = []*StoreTx{
		{Transmission: transmissions.Transmission{RouteType: rt0, RawHex: "aabbccdd", DecodedJSON: bigJSON}, PathJSON: "[]",
			Observations: []*StoreObs{obs("a", "[1]"), obs("b", "[2]"), obs("c", "[3]")}},
		{Transmission: transmissions.Transmission{RouteType: rt1, RawHex: "ee"}, PathJSON: "[]",
			Observations: []*StoreObs{obs("a", "[1]")}},
		{Transmission: transmissions.Transmission{RouteType: rt2, RawHex: "ff0011"}, PathJSON: "[]",
			Observations: []*StoreObs{obs("a", "[1]"), obs("b", "[2]")}},
		{Transmission: transmissions.Transmission{RouteType: types.RouteUnknown, RawHex: "22"}, PathJSON: "[]"}, // unknown route_type, no obs
	}

	b := s.GetStoreMemoryBreakdown()
	if b.TotalTx != 4 {
		t.Errorf("TotalTx: want 4, got %d", b.TotalTx)
	}
	if b.FloodTx != 2 {
		t.Errorf("FloodTx (route_type 0/1): want 2, got %d", b.FloodTx)
	}
	if b.FloodTxSharePct != 50 {
		t.Errorf("FloodTxSharePct: want 50, got %v", b.FloodTxSharePct)
	}
	if b.Observations != 6 {
		t.Errorf("Observations: want 6, got %d", b.Observations)
	}
	if b.ObsPerTx != 1.5 {
		t.Errorf("ObsPerTx: want 1.5, got %v", b.ObsPerTx)
	}
	// decodedJSONFixtureBytes (+ a few string headers) over 1 MiB is ~0.286 MB,
	// which rounds to 0.29 at 2 dp. Assert the real magnitude, not merely > 0,
	// so a units/rounding regression in the byte accounting is caught.
	wantDecodedMB := float64(decodedJSONFixtureBytes) / (1024 * 1024)
	if math.Abs(b.TxDecodedJsonMB-wantDecodedMB) > 0.02 {
		t.Errorf("TxDecodedJsonMB: want ≈%.2f, got %v", wantDecodedMB, b.TxDecodedJsonMB)
	}
	if b.TotalTxEstimatedMB <= 0 {
		t.Errorf("TotalTxEstimatedMB should be > 0, got %v", b.TotalTxEstimatedMB)
	}
	// The route_type 0 flood tx carries the ~0.3 MB decoded_json, so the flood
	// share of estimated bytes must register above the 2-dp MB rounding floor.
	if b.FloodTxEstimatedMB == 0 {
		t.Errorf("expected FloodTxEstimatedMB > 0, got %v", b.FloodTxEstimatedMB)
	}
	if b.FloodTxEstimatedMB > b.TotalTxEstimatedMB {
		t.Error("flood estimated bytes cannot exceed total")
	}
	if b.ObsStringsMB < 0 || b.ObsPathJsonMB < 0 || b.TxRawHexMB < 0 {
		t.Error("byte breakdown components must be >= 0")
	}
}

// TestStoreMemoryBreakdown_Empty: an empty store yields all-zero, no divide.
func TestStoreMemoryBreakdown_Empty(t *testing.T) {
	s := &PacketStore{}
	b := s.GetStoreMemoryBreakdown()
	if b.TotalTx != 0 || b.FloodTx != 0 || b.FloodTxSharePct != 0 || b.Observations != 0 || b.ObsPerTx != 0 {
		t.Errorf("empty store: want all zero, got %+v", b)
	}
}

// TestObsRawHexNotRetainedOnLoad locks in the behavior change: even when the
// DB carries a non-empty observations.raw_hex, the production load path
// (LoadChunked) must NOT retain it on the in-memory StoreObs (it duplicates the
// parent tx.RawHex), and the read/enrich path must still serve raw_hex by
// falling back to the parent transmission. If this regresses, obs raw_hex would
// be silently lost — so this is the safety gate for dropping obs.RawHex.
func TestEnrichObsRawHexComesFromTransmission(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)

	const txHex = "DEADBEEFCAFE"
	const hash = "0123456789abcdef"

	now := time.Now().UTC().Truncate(time.Second)
	txTime := now.Add(-time.Minute)

	observerIdx := seedObserver(t, db, padKey("0b51"), "BRU", txTime)

	txID, _, err := db.CreateOrUpdateTransmission(ctx, database.TransmissionInput{
		Hash:        hash,
		RawHex:      txHex,
		RouteType:   types.RouteFlood,
		PayloadType: types.PayloadType(5),
		DecodedJSON: `{"type":"CHAN"}`,
	}, txTime)
	if err != nil {
		t.Fatalf("insert tx: %v", err)
	}
	if _, _, err := db.InsertObservationWithHops(ctx, database.ObservationInput{
		TransmissionID: txID,
		ObserverIdx:    &observerIdx,
		SNR:            fptr(5.0),
		RSSI:           fptr(-95.0),
		Timestamp:      txTime,
	}, []string{"aa"}, []*string{nil}); err != nil {
		t.Fatalf("insert obs: %v", err)
	}

	store := newBareStore(db)
	if err := store.LoadChunked(ctx, 5); err != nil {
		t.Fatalf("LoadChunked: %v", err)
	}

	tx := store.byHash[hash]
	if tx == nil {
		t.Fatal("transmission not loaded")
	}
	if len(tx.Observations) != 1 {
		t.Fatalf("expected 1 observation, got %d", len(tx.Observations))
	}
	obs := tx.Observations[0]

	if obs.RawHex != "" {
		t.Errorf("obs.RawHex should be empty after load, got %q", obs.RawHex)
	}

	out, err := store.observationDetails(ctx, []*StoreObs{obs})
	if err != nil {
		t.Fatalf("observationDetails: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 enriched observation, got %d", len(out))
	}
	rh := deref(out[0].RawHex)
	if rh != txHex {
		t.Errorf("observationDetails raw_hex: want parent tx fallback %q, got %q", txHex, rh)
	}
}

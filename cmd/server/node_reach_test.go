package main

import (
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"strconv"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestScanReachRows_CapTruncates(t *testing.T) {
	defer func(orig int) { reachScanRowLimit = orig }(reachScanRowLimit)
	reachScanRowLimit = 1
	db := reachFixtureDB(t, 2, 1)
	srv := &Server{db: db}
	rows, truncated, err := srv.scanReachRows(t.Context(), map[string]bool{"01fa": true}, time.Time{})
	if err != nil {
		t.Fatalf("scanReachRows: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("scan must hard-cap at reachScanRowLimit (1), got %d rows", len(rows))
	}
	if !truncated {
		t.Fatalf("2 rows matched a cap of 1, so truncated must be true")
	}
}

func TestReachCacheEviction_BoundedNotWiped(t *testing.T) {
	srv := &Server{}
	resetReachState(t, srv)
	for i := 0; i < reachCacheMax+50; i++ {
		srv.reachCachePut("k"+strconv.Itoa(i), []byte("x"))
	}
	srv.reach.cacheMu.RLock()
	n := len(srv.reach.cache)
	srv.reach.cacheMu.RUnlock()
	// Bounded at the cap and NOT a full wipe (the old crude reset would leave 1).
	if n != reachCacheMax {
		t.Fatalf("cache size after overflow = %d, want %d (bounded, evict-oldest not full-wipe)", n, reachCacheMax)
	}
}

func TestScanReachRows_DecodesRows(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	now := time.Now().UTC()
	sender := scopeKey(0xff00)

	if err := db.CreateOrUpdateNode(ctx, nodes.Input{
		PublicKey: sender,
		Name:      "sender",
		Role:      "repeater",
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed sender: %v", err)
	}
	observerIdx, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID:        "obs1",
		Name:      ptr("obs1"),
		LastSeen:  now,
		IngestNow: now,
	})
	if err != nil {
		t.Fatalf("seed observer: %v", err)
	}

	seeds := []struct {
		hash    string
		payload types.PayloadType
		from    string
		hops    []string
	}{
		{"decode-advert", types.PayloadType(4), sender, []string{"aa", "01fa", "bb"}},
		{"decode-grp", types.PayloadType(5), "", []string{"aa", "01fa", "cc"}},
		{"decode-nomatch", types.PayloadType(5), "", []string{"aa", "cc", "bb"}},
	}
	for _, s := range seeds {
		var advert *nodes.Input
		if s.from != "" {
			advert = &nodes.Input{PublicKey: s.from, Name: "sender", Role: "repeater", RxTime: now, IngestNow: now}
		}
		txID, _, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash:        s.hash,
			RawHex:      "AA",
			RouteType:   types.RouteType(1),
			PayloadType: s.payload,
			Advert:      advert,
		}, now)
		if err != nil {
			t.Fatalf("seed tx %s: %v", s.hash, err)
		}
		_, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: txID,
			ObserverIdx:    ptr(observerIdx),
			Direction:      ptr("RX"),
			SNR:            ptr(-7.0),
			Timestamp:      now,
		}, s.hops, nil)
		if err != nil {
			t.Fatalf("seed observation %s: %v", s.hash, err)
		}
		if !inserted {
			t.Fatalf("expected observation to be inserted for tx %d", txID)
		}
	}

	srv := &Server{db: db}
	rows, truncated, err := srv.scanReachRows(ctx, map[string]bool{"01fa": true}, time.Time{})
	if err != nil {
		t.Fatalf("scanReachRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 matching rows (non-matching path excluded), got %d", len(rows))
	}
	if truncated {
		t.Fatalf("expected truncated to be false, got true")
	}
	var got *transmissions.PathRow
	for i := range rows {
		if rows[i].PayloadType == 4 {
			got = &rows[i]
		}
	}
	if got == nil {
		t.Fatalf("advert row not returned: %+v", rows)
	}
	if got.Observer != "obs1" || got.From != sender {
		t.Fatalf("decoded fields wrong: %+v", *got)
	}
	if len(got.Path) != 3 || got.Path[1] != "01fa" {
		t.Fatalf("path not parsed (hop prefixes stay lowercase): %v", got.Path)
	}
	if !got.SNRValid || got.SNR != -7.0 {
		t.Fatalf("snr not decoded: valid=%v val=%v", got.SNRValid, got.SNR)
	}
}

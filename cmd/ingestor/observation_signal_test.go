package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// What InsertTransmission stores for the SNR and RSSI an observer reported: a
// companion's wrapped RSSI byte becomes its dBm, and the 0 of an empty pair is
// stored as no reading.
func TestInsertTransmissionStoresTheMeasuredSignal(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Microsecond)
	observerID := strings.Repeat("0b", 32)
	if err := store.UpsertObserver(ctx, observerID, ptr("observer-1"), "", nil); err != nil {
		t.Fatalf("UpsertObserver: %v", err)
	}

	cases := []struct {
		name      string
		snr, rssi *float64
		wantSNR   *float64
		wantRSSI  *float64
	}{
		{"plain reception", ptr(5.5), ptr(-90.0), ptr(5.5), ptr(-90.0)},
		{"wrapped RSSI", ptr(-12.0), ptr(119.0), ptr(-12.0), ptr(-137.0)},
		{"empty pair", ptr(0.0), ptr(0.0), nil, nil},
		{"RSSI 0 with a real SNR", ptr(3.25), ptr(0.0), ptr(3.25), nil},
		{"SNR 0 with a real RSSI", ptr(0.0), ptr(-95.0), ptr(0.0), ptr(-95.0)},
		{"no RSSI reported", ptr(2.0), nil, ptr(2.0), nil},
	}
	for i, c := range cases {
		pkt := &PacketData{
			RawHex:      fmt.Sprintf("%08x", i+1),
			Timestamp:   at,
			ObserverID:  observerID,
			Hash:        fmt.Sprintf("%016x", i+1),
			RouteType:   types.RouteFlood,
			PayloadType: types.PayloadTXT_MSG,
			PathJSON:    "[]",
			DecodedJSON: "{}",
			SNR:         c.snr,
			RSSI:        c.rssi,
		}
		if _, err := store.InsertTransmission(ctx, pkt); err != nil {
			t.Fatalf("%s: InsertTransmission: %v", c.name, err)
		}
		obs, err := store.db.GetObservationsForHash(ctx, pkt.Hash)
		if err != nil || len(obs) != 1 {
			t.Fatalf("%s: observations of %s: %+v, %v", c.name, pkt.Hash, obs, err)
		}
		if !sameFloat(obs[0].SNR, c.wantSNR) || !sameFloat(obs[0].RSSI, c.wantRSSI) {
			t.Errorf("%s: stored snr %s rssi %s, want snr %s rssi %s",
				c.name, showFloat(obs[0].SNR), showFloat(obs[0].RSSI), showFloat(c.wantSNR), showFloat(c.wantRSSI))
		}
	}
}

func sameFloat(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func showFloat(v *float64) string {
	if v == nil {
		return "none"
	}
	return fmt.Sprint(*v)
}

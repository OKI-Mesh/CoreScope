package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestPacketDataHopsTransmitted(t *testing.T) {
	cases := []struct {
		name        string
		route       types.RouteType
		payload     types.PayloadType
		decodeError string
		want        bool
	}{
		{"flood text message", types.RouteFlood, types.PayloadTXT_MSG, "", true},
		{"transport flood text message", types.RouteTransportFlood, types.PayloadTXT_MSG, "", true},
		{"flood advert", types.RouteFlood, types.PayloadADVERT, "", true},
		{"direct text message", types.RouteDirect, types.PayloadTXT_MSG, "", false},
		{"transport direct text message", types.RouteTransportDirect, types.PayloadTXT_MSG, "", false},
		{"flood trace", types.RouteFlood, types.PayloadTRACE, "", false},
		{"direct trace", types.RouteDirect, types.PayloadTRACE, "", false},
		{"flood frame the decoder rejected", types.RouteFlood, types.PayloadADVERT, "too short for advert", false},
		{"unknown route", types.RouteUnknown, types.PayloadTXT_MSG, "", false},
	}
	for _, c := range cases {
		p := &PacketData{RouteType: c.route, PayloadType: c.payload, DecodeError: c.decodeError}
		if got := p.HopsTransmitted(); got != c.want {
			t.Errorf("%s: HopsTransmitted() = %v, want %v", c.name, got, c.want)
		}
	}
}

// A hop that four nodes share is stored as the node the neighbor links back,
// but that node has not been shown to have transmitted, so its last_seen stays
// where it was. A hop only one node can be refreshes it.
func TestInsertTransmissionTouchesOnlyHopsOneNodeCanBe(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Microsecond)
	f := newAffinityFixture(t, store, at)
	if _, err := store.db.RunNeighborRollup(ctx, at); err != nil {
		t.Fatalf("RunNeighborRollup: %v", err)
	}
	if err := store.RefreshResolver(ctx, at); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}
	before := nodeLastSeen(t, store, f.b)

	later := at.Add(time.Hour)
	if got := f.ingest(t, store, later, f.a, `["5c"]`); got != f.b {
		t.Fatalf("stored path for hop 5c = %q, want %q: the links back b", got, f.b)
	}
	if got := nodeLastSeen(t, store, f.b); !got.Equal(before) {
		t.Errorf("b last_seen after an ambiguous hop = %v, want it unchanged at %v", got, before)
	}

	if got := f.ingest(t, store, later, f.a, `["5cb0"]`); got != f.b {
		t.Fatalf("stored path for hop 5cb0 = %q, want %q", got, f.b)
	}
	if got := nodeLastSeen(t, store, f.b); !got.Equal(later) {
		t.Errorf("b last_seen after a hop only b can be = %v, want %v", got, later)
	}
}

// Through InsertTransmission with a real store: a relay hop refreshes the
// node's last_seen only when the frame is a flood frame the decoder accepted.
// Each case has its own relay node, so the touch debounce cannot hide a result.
func TestInsertTransmissionTouchesRelaysOnlyForFloodFrames(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Microsecond)
	silentSince := at.Add(-48 * time.Hour).Truncate(time.Microsecond)

	observerID := strings.Repeat("0b", 32)
	if err := store.UpsertObserver(ctx, observerID, ptr("observer-1"), "", nil); err != nil {
		t.Fatalf("UpsertObserver: %v", err)
	}

	cases := []struct {
		name        string
		prefix      string
		route       types.RouteType
		payload     types.PayloadType
		decodeError string
		touched     bool
	}{
		{"flood text message", "7e01", types.RouteFlood, types.PayloadTXT_MSG, "", true},
		{"transport flood text message", "7e02", types.RouteTransportFlood, types.PayloadTXT_MSG, "", true},
		{"direct text message", "7e03", types.RouteDirect, types.PayloadTXT_MSG, "", false},
		{"transport direct text message", "7e04", types.RouteTransportDirect, types.PayloadTXT_MSG, "", false},
		{"flood trace", "7e05", types.RouteFlood, types.PayloadTRACE, "", false},
		{"flood frame the decoder rejected", "7e06", types.RouteFlood, types.PayloadADVERT, "too short for advert", false},
	}
	relays := make([]string, len(cases))
	for i, c := range cases {
		relays[i] = c.prefix + strings.Repeat("0", 60)
		seedRelayNode(t, store, relays[i], "relay "+c.name, silentSince)
	}
	if err := store.RefreshResolver(ctx, at); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}

	for i, c := range cases {
		pkt := &PacketData{
			RawHex:      fmt.Sprintf("%08x", i+1),
			Timestamp:   at,
			ObserverID:  observerID,
			Hash:        fmt.Sprintf("%016x", i+1),
			RouteType:   c.route,
			PayloadType: c.payload,
			PathJSON:    `["` + c.prefix + `"]`,
			DecodedJSON: "{}",
			DecodeError: c.decodeError,
		}
		if _, err := store.InsertTransmission(ctx, pkt); err != nil {
			t.Fatalf("%s: InsertTransmission: %v", c.name, err)
		}
		want := silentSince
		if c.touched {
			want = at
		}
		if got := nodeLastSeen(t, store, relays[i]); !got.Equal(want) {
			t.Errorf("%s: relay last_seen = %v, want %v", c.name, got, want)
		}
	}
}

package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Coverage for the direct-RF attribution rule behind the node detail
// "Heard By" card.
//
// The card used to credit every observer that saw traffic *involving* a
// node — originated by it, addressed to it, or relayed through it — and
// printed an SNR/RSSI next to each. Those signal numbers belong to
// whichever node last transmitted the copy the observer received, not to
// the node the row names.
//
// The rule these tests pin, derived from the firmware:
//
//   - Only flood routes carry a travelled path. For ROUTE_TYPE_DIRECT the
//     forwarder removes itself from the front before retransmitting
//     (firmware Mesh.cpp:103 removeSelfFromPath), so path_json is the
//     REMAINING route and says nothing about who was heard.
//   - On a flood, the last hop is the node the observer heard on air
//     (firmware Mesh.cpp:349 — a repeater appends its own hash before
//     retransmitting).
//   - An empty flood path means the originator was heard directly. Only
//     ADVERTs carry the originator's pubkey in the clear.
//   - An ambiguous hop prefix credits nobody. Same gate as
//     resolvePathForObsColdLoad: under-attribute rather than guess.
//
// Fixture pubkeys are lowercase hex placeholders only (AGENTS.md PII rule).

// directHeardNodes are three repeaters, two of which collide on the 1-byte
// prefix "a4" — the shape that produced the original report, where a 433 MHz
// repeater was credited with 868 MHz traffic it could not have relayed.
var directHeardNodes = []nodeInfo{
	{PublicKey: "a433ec0000000000000000000000000000000000000000000000000000000001", Role: "repeater", Name: "collideA"},
	{PublicKey: "a4ef4b0000000000000000000000000000000000000000000000000000000002", Role: "repeater", Name: "collideB"},
	{PublicKey: "bb11220000000000000000000000000000000000000000000000000000000003", Role: "repeater", Name: "unique"},
}

const (
	dhCollideA = "a433ec0000000000000000000000000000000000000000000000000000000001"
	dhUnique   = "bb11220000000000000000000000000000000000000000000000000000000003"
)

func dhRoute(rt types.RouteType) *types.RouteType { return &rt }

func dhPayload(pt types.PayloadType) *types.PayloadType { return &pt }

func dhTx(routeType types.RouteType, payloadType types.PayloadType, decoded string) *StoreTx {
	return &StoreTx{
		Transmission: transmissions.Transmission{RouteType: *dhRoute(routeType) /* CHECK POINTER */, PayloadType: *dhPayload(payloadType) /* CHECK POINTER */, DecodedJSON: decoded},
	}
}

func TestComputeDirectHeardAggregates(t *testing.T) {
	snr := func(v float64) *float64 { return &v }
	tx := dhTx(types.RouteFlood, types.PayloadTXT_MSG, "")
	tx.Observations = []*StoreObs{
		{ObserverID: "obsA", ObserverName: "A", PathJSON: `["BB11"]`, SNR: snr(10), RSSI: snr(-50)},
		{ObserverID: "obsA", ObserverName: "A", PathJSON: `["BB11"]`, SNR: snr(20), RSSI: snr(-70)},
		{ObserverID: "obsB", ObserverName: "B", PathJSON: `["BB11","A433"]`, SNR: snr(5)},
		// Ambiguous last hop: contributes to nobody.
		{ObserverID: "obsC", ObserverName: "C", PathJSON: `["A4"]`, SNR: snr(1)},
	}

	pm := buildPrefixMap(directHeardNodes)
	idx := buildDirectHeardIndex([]*StoreTx{tx}, transmissions.NewHeard(neighbors.NewResolver(pm.directory, nil), time.Now()))

	byObs := idx[dhUnique]
	if len(byObs) != 1 {
		t.Fatalf("unique node has %d direct observers, want 1: %#v", len(byObs), byObs)
	}
	a := byObs["obsA"]
	if a == nil || a.Count != 2 {
		t.Fatalf("obsA aggregate = %#v, want Count 2", a)
	}
	if a.SNRCount != 2 || a.SNRSum != 30 {
		t.Fatalf("obsA SNR = %v over %d, want 30 over 2", a.SNRSum, a.SNRCount)
	}
	if a.RSSICount != 2 || a.RSSISum != -120 {
		t.Fatalf("obsA RSSI = %v over %d, want -120 over 2", a.RSSISum, a.RSSICount)
	}

	if got := len(idx[dhCollideA]); got != 1 {
		t.Fatalf("collideA has %d direct observers, want 1 (obsB heard it as last hop)", got)
	}
	for pk, m := range idx {
		if _, ok := m["obsC"]; ok {
			t.Fatalf("observer with an ambiguous last hop was credited to %s", pk)
		}
	}
}

func TestBuildDirectObserverRowsSortedAndAveraged(t *testing.T) {
	byObs := map[string]*directHeardAgg{
		"low":  {ObserverName: "low", Count: 1, SNRSum: 3, SNRCount: 1},
		"high": {ObserverName: "high", Count: 9, SNRSum: 18, SNRCount: 2, RSSISum: -100, RSSICount: 2},
		"none": {ObserverName: "none", Count: 4},
	}
	rows := buildDirectObserverRows(byObs, nil, nil)
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(rows))
	}
	if rows[0].ObserverId != "high" || rows[1].ObserverId != "none" || rows[2].ObserverId != "low" {
		t.Fatalf("rows not sorted by packet count desc: %#v", rows)
	}
	if rows[0].AvgSnr == nil || *rows[0].AvgSnr != 9 {
		t.Fatalf("avgSnr = %v, want 9", rows[0].AvgSnr)
	}
	if rows[0].AvgRssi == nil || *rows[0].AvgRssi != -50 {
		t.Fatalf("avgRssi = %v, want -50", rows[0].AvgRssi)
	}
	if rows[1].AvgSnr != nil || rows[1].AvgRssi != nil {
		t.Fatalf("observer with no signal samples must report null, got %#v", rows[1])
	}
}

// TestBuildDirectObserverRows_CanRelayTriState mirrors the nodes.js badge:
// nil means "no repeat field ever seen", false means listener, true means
// confirmed repeater (PR #1624).
func TestBuildDirectObserverRows_CanRelayTriState(t *testing.T) {
	byObs := map[string]*directHeardAgg{
		"unknown":  {Count: 3},
		"listener": {Count: 2},
		"repeater": {Count: 1},
	}
	seen := map[string]struct{}{"listener": {}, "repeater": {}}
	nonRelay := map[string]struct{}{"listener": {}}
	rows := buildDirectObserverRows(byObs, nonRelay, seen)

	got := map[string]*bool{}
	for _, r := range rows {
		got[r.ObserverId] = r.CanRelay
	}
	if got["unknown"] != nil {
		t.Fatalf("unknown observer must report nil can_relay, got %v", *got["unknown"])
	}
	if got["listener"] == nil || *got["listener"] {
		t.Fatalf("listener must report can_relay false, got %v", got["listener"])
	}
	if got["repeater"] == nil || !*got["repeater"] {
		t.Fatalf("repeater must report can_relay true, got %v", got["repeater"])
	}
}

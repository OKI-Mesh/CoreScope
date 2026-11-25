package database_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestListNeighborLinksReturnsTheStoredLinksOfTheRequestedDays(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	str := func(v string) *string { return &v }
	fl := func(v float64) *float64 { return &v }
	day := time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)
	at := day.Add(10 * time.Hour)

	origin := "0f" + strings.Repeat("0", 62)
	relayA := "aa11" + strings.Repeat("0", 60)
	relayB := "bb22" + strings.Repeat("0", 60)
	relayC := "bb33" + strings.Repeat("0", 60)
	observerKey := "e100" + strings.Repeat("0", 60)

	observer, err := db.CreateOrUpdateObserver(ctx, database.ObserverInput{
		ID: observerKey, Name: str("ob"), IATA: "BRU", LastSeen: at, IngestNow: at})
	if err != nil {
		t.Fatalf("observer: %v", err)
	}
	for name, key := range map[string]string{"a": relayA, "b": relayB, "c": relayC} {
		if err := db.CreateOrUpdateNode(ctx, database.NodeInput{PublicKey: key, Name: name, Role: types.RoleRepeater, RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("node %s: %v", name, err)
		}
	}
	id, isNew, err := db.CreateOrUpdateTransmission(ctx, database.TransmissionInput{
		Hash: "ee001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
		Advert: &database.NodeInput{PublicKey: origin, Name: "o", Role: types.RoleCompanion, RxTime: at, IngestNow: at},
	}, at)
	if err != nil || !isNew {
		t.Fatalf("packet: isNew=%v err=%v", isNew, err)
	}
	heard := at.Add(30 * time.Second)
	if _, inserted, err := db.InsertObservationWithHops(ctx, database.ObservationInput{
		TransmissionID: id, ObserverIdx: &observer, SNR: fl(6.5), RSSI: fl(-88), Timestamp: heard},
		[]string{"aa", "bb"}, []*string{nil, nil}); err != nil || !inserted {
		t.Fatalf("observation: inserted=%v err=%v", inserted, err)
	}
	if _, err := db.RunNeighborRollup(ctx, at); err != nil {
		t.Fatalf("rollup: %v", err)
	}

	got, err := db.ListNeighborLinks(ctx, day, day.AddDate(0, 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	want := []neighbors.Link{
		{
			Day: day, Kind: neighbors.FirstHop, Sender: origin, ReceiverPrefix: "aa", Receiver: relayA,
			Transmissions: 1, Observations: 1, FirstSeen: heard, LastSeen: heard,
		},
		{
			Day: day, Kind: neighbors.LastHop, SenderPrefix: "bb", Receiver: observerKey,
			SenderCandidates: []string{relayB, relayC}, Transmissions: 1, Observations: 1,
			SNR:       neighbors.Signal{Count: 1, Sum: 6.5, Min: 6.5, Max: 6.5},
			RSSI:      neighbors.Signal{Count: 1, Sum: -88, Min: -88, Max: -88},
			FirstSeen: heard, LastSeen: heard,
		},
		{
			Day: day, Kind: neighbors.MidHop, Sender: relayA, SenderPrefix: "aa", ReceiverPrefix: "bb",
			ReceiverCandidates: []string{relayB, relayC}, Transmissions: 1, Observations: 1, FirstSeen: heard, LastSeen: heard,
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("links:\n got  %+v\n want %+v", got, want)
	}
	if !got[1].Ambiguous() || got[1].Resolved() || !got[0].Resolved() {
		t.Errorf("Resolved/Ambiguous disagree with the stored ends: %+v", got)
	}

	for name, window := range map[string][2]time.Time{
		"the day before": {day.AddDate(0, 0, -1), day},
		"the day after":  {day.AddDate(0, 0, 1), day.AddDate(0, 0, 2)},
		"an empty range": {day, day},
	} {
		links, err := db.ListNeighborLinks(ctx, window[0], window[1])
		if err != nil || len(links) != 0 {
			t.Errorf("%s: %d links, %v; want none", name, len(links), err)
		}
	}
}

func TestListNodePubkeysByRegionNamesTheNodesHeardInThoseRegions(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	str := func(v string) *string { return &v }
	at := time.Date(2026, 3, 10, 14, 0, 0, 0, time.UTC)

	nodeBru := "aa11" + strings.Repeat("0", 60)
	nodeLax := "bb22" + strings.Repeat("0", 60)
	nodeBoth := "cc33" + strings.Repeat("0", 60)
	observers := map[string]int64{}
	for iata, id := range map[string]string{"BRU": "e100" + strings.Repeat("0", 60), "LAX": "e200" + strings.Repeat("0", 60)} {
		idx, err := db.CreateOrUpdateObserver(ctx, database.ObserverInput{ID: id, Name: str(iata), IATA: iata, LastSeen: at, IngestNow: at})
		if err != nil {
			t.Fatalf("observer %s: %v", iata, err)
		}
		observers[iata] = idx
	}
	n := 0
	heard := func(node string, iata string) {
		t.Helper()
		n++
		first := at.Add(time.Duration(n) * time.Minute)
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, database.TransmissionInput{
			Hash: "ad" + strings.Repeat("0", 2) + string(rune('a'+n)), RawHex: "1100" + strings.Repeat("0", 1) + string(rune('A'+n)),
			RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
			Advert: &database.NodeInput{PublicKey: node, Name: "n", Role: types.RoleRepeater, RxTime: first, IngestNow: first},
		}, first)
		if err != nil || !isNew {
			t.Fatalf("advert %d: isNew=%v err=%v", n, isNew, err)
		}
		dbtest.Observation(t, db, id, observers[iata], first.Add(time.Second), 5, -90)
	}
	heard(nodeBru, "BRU")
	heard(nodeLax, "LAX")
	heard(nodeBoth, "BRU")
	heard(nodeBoth, "LAX")
	if err := db.RefreshNodeRegions(ctx, at.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}

	for region, want := range map[string][]string{
		"BRU":     {nodeBru, nodeBoth},
		"bru":     {nodeBru, nodeBoth},
		"LAX":     {nodeLax, nodeBoth},
		"BRU,LAX": {nodeBru, nodeLax, nodeBoth},
		"SJC":     {},
		"":        nil,
		"All":     nil,
	} {
		got, err := db.ListNodePubkeysByRegion(ctx, region)
		if err != nil {
			t.Fatalf("region %q: %v", region, err)
		}
		slices.Sort(got)
		slices.Sort(want)
		if len(got) != len(want) || (len(got) > 0 && !slices.Equal(got, want)) {
			t.Errorf("region %q = %v, want %v", region, got, want)
		}
	}
}

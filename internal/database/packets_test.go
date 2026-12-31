package database_test

import (
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestRecordPacketStoresTheTransmissionAndItsObservation(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	name := "ob"
	observer, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: "e100" + strings.Repeat("0", 60), Name: &name, IATA: "BRU", LastSeen: at, IngestNow: at})
	if err != nil {
		t.Fatalf("observer: %v", err)
	}

	txID, isNew, inserted, err := db.RecordPacket(ctx,
		transmissions.Input{Hash: "ff001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: `{}`},
		transmissions.ObservationInput{ObserverIdx: &observer, Timestamp: at},
		[]string{"aa"}, []*string{nil}, at)
	if err != nil {
		t.Fatalf("RecordPacket: %v", err)
	}
	if !isNew || !inserted || txID == 0 {
		t.Fatalf("RecordPacket = (%d, new=%v, inserted=%v), want a new transmission and a new observation", txID, isNew, inserted)
	}

	again, isNew, inserted, err := db.RecordPacket(ctx,
		transmissions.Input{Hash: "ff001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: `{}`},
		transmissions.ObservationInput{ObserverIdx: &observer, Timestamp: at.Add(time.Second)},
		[]string{"aa"}, []*string{nil}, at.Add(time.Second))
	if err != nil {
		t.Fatalf("second RecordPacket: %v", err)
	}
	if again != txID || isNew {
		t.Errorf("a second copy gave transmission %d (new=%v), want %d and not new", again, isNew, txID)
	}
}

func TestRecordPacketKeepsNothingWhenTheObservationFails(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	advertiser := "0f" + strings.Repeat("0", 62)

	_, _, _, err := db.RecordPacket(ctx,
		transmissions.Input{
			Hash: "ff002", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{}`,
			Advert: &nodes.Input{PublicKey: advertiser, Name: "adv", Role: types.RoleCompanion, RxTime: at, IngestNow: at},
		},
		transmissions.ObservationInput{Timestamp: at, RawHex: "not hex"},
		nil, nil, at)
	if err == nil {
		t.Fatal("RecordPacket accepted an observation with a frame that is not hex")
	}

	if n, err := db.CountTransmissions(ctx); err != nil || n != 0 {
		t.Errorf("transmissions = %d (err %v), want 0: the failed copy must leave nothing behind", n, err)
	}
	if node, err := db.GetNodeByPubkey(ctx, advertiser); err == nil && node != nil {
		t.Errorf("the advertising node %s was kept although the packet was not", advertiser)
	}
}

func TestTextFromTheRadioIsStoredWithoutNULOrInvalidUTF8(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	advertiser := "0f" + strings.Repeat("0", 62)

	_, isNew, _, err := db.RecordPacket(ctx,
		transmissions.Input{
			Hash: "ff003", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{}`,
			Advert: &nodes.Input{PublicKey: advertiser, Name: "Hill\x00top \xff", Role: types.RoleRepeater, RxTime: at, IngestNow: at},
		},
		transmissions.ObservationInput{Timestamp: at},
		nil, nil, at)
	if err != nil || !isNew {
		t.Fatalf("a name with a NUL and a bad byte lost the packet: new=%v err=%v", isNew, err)
	}
	node, err := db.GetNodeByPubkey(ctx, advertiser)
	if err != nil || node == nil {
		t.Fatalf("node: %v %v", node, err)
	}
	if node.Name == nil || *node.Name != "Hilltop \uFFFD" {
		t.Errorf("name = %v, want %q", node.Name, "Hilltop \uFFFD")
	}
}

func TestAnObserverNameWithNULIsStored(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	name := "Roof\x00 relay"
	model := "T-Echo\x00"

	if _, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: "e100" + strings.Repeat("0", 60), Name: &name, IATA: "BRU", LastSeen: at, IngestNow: at,
		Meta: &observers.Meta{Model: &model}}); err != nil {
		t.Fatalf("an observer whose name carried a NUL was refused: %v", err)
	}
}

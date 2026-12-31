package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// pollerCursorFixture is a database holding one transmission that the store has
// loaded and two more that the store has not, with a hub client listening for
// what the poller broadcasts. It stands for a server whose startup load is
// still running: the store holds part of the window and the database more.
type pollerCursorFixture struct {
	db     *database.DB
	store  *PacketStore
	hub    *Hub
	client *Client
	obsIdx int64
}

func newPollerCursorFixture(t *testing.T) *pollerCursorFixture {
	t.Helper()
	ctx := t.Context()

	f := &pollerCursorFixture{
		db:     setupTestDB(t),
		hub:    NewHub(),
		client: &Client{send: make(chan []byte, 256)},
	}
	f.hub.mu.Lock()
	f.hub.clients[f.client] = true
	f.hub.mu.Unlock()
	t.Cleanup(func() {
		f.hub.mu.Lock()
		delete(f.hub.clients, f.client)
		f.hub.mu.Unlock()
	})

	now := time.Now().UTC().Truncate(time.Second)
	f.obsIdx = seedObserver(t, f.db, padKey("0b51"), "BRU", now)

	f.insert(t, "aa11bb22cc33dd01", "AA01", now.Add(-3*time.Hour))

	f.store = newPacketStoreForTest(t, f.db)
	if err := f.store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache: %v", err)
	}
	if err := f.store.LoadChunked(ctx, 1000); err != nil {
		t.Fatalf("LoadChunked: %v", err)
	}

	f.insert(t, "aa11bb22cc33dd02", "AA02", now.Add(-2*time.Hour))
	f.insert(t, "aa11bb22cc33dd03", "AA03", now.Add(-1*time.Hour))
	return f
}

// insert stores a transmission with one observation, as the ingestor would.
func (f *pollerCursorFixture) insert(t *testing.T, hash, rawHex string, at time.Time) {
	t.Helper()
	ctx := t.Context()
	txID, _, err := f.db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash:        hash,
		RawHex:      rawHex,
		RouteType:   types.RouteFlood,
		PayloadType: types.PayloadType(4),
	}, at)
	if err != nil {
		t.Fatalf("insert transmission %s: %v", hash, err)
	}
	_, inserted, err := f.db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
		TransmissionID: txID,
		ObserverIdx:    &f.obsIdx,
		SNR:            fptr(5.0),
		RSSI:           fptr(-90.0),
		Timestamp:      at,
	}, []string{"aa"}, []*string{nil})
	if err != nil {
		t.Fatalf("insert observation for %s: %v", hash, err)
	}
	if !inserted {
		t.Fatalf("expected the observation of %s to be inserted", hash)
	}
}

// nextBroadcastHash reads the next broadcast the client receives and returns
// the hash of the packet in it.
func (f *pollerCursorFixture) nextBroadcastHash(t *testing.T) string {
	t.Helper()
	select {
	case msg := <-f.client.send:
		var parsed struct {
			Data struct {
				Packet struct {
					Hash string `json:"hash"`
				} `json:"packet"`
			} `json:"data"`
		}
		if err := json.Unmarshal(msg, &parsed); err != nil {
			t.Fatalf("parse broadcast: %v", err)
		}
		return parsed.Data.Packet.Hash
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a broadcast")
		return ""
	}
}

// TestPollerFollowsFromTheCursorsItIsGiven asserts that a poller given the
// database's newest ids does not replay the transmissions up to them, even
// though the store has not loaded them, and still broadcasts one inserted
// afterwards.
func TestPollerFollowsFromTheCursorsItIsGiven(t *testing.T) {
	ctx := t.Context()
	f := newPollerCursorFixture(t)

	tipTx, err := f.db.GetMaxTransmissionID(ctx)
	if err != nil {
		t.Fatalf("GetMaxTransmissionID: %v", err)
	}
	tipObs, err := f.db.GetMaxObservationID(ctx)
	if err != nil {
		t.Fatalf("GetMaxObservationID: %v", err)
	}

	poller := NewPoller(f.db, f.store, f.hub, 50*time.Millisecond)
	poller.SetCursors(tipTx, tipObs)
	go poller.Start(ctx)
	defer poller.Stop()

	time.Sleep(400 * time.Millisecond)
	if n := len(f.client.send); n != 0 {
		t.Fatalf("poller broadcast %d messages for transmissions that were in the database before its cursors", n)
	}

	f.insert(t, "aa11bb22cc33dd04", "AA04", time.Now().UTC().Truncate(time.Second))
	if got := f.nextBroadcastHash(t); got != "aa11bb22cc33dd04" {
		t.Fatalf("first broadcast is for %q, want the transmission inserted after the cursors", got)
	}
}

// TestPollerWithoutCursorsFollowsFromTheStoresIds documents the fallback: a
// poller that is not given cursors follows from the newest id the store holds,
// so it replays the transmissions the store has not loaded yet. This is the
// behaviour SetCursors exists to avoid at startup, and it is what makes the
// test above able to fail.
func TestPollerWithoutCursorsFollowsFromTheStoresIds(t *testing.T) {
	ctx := t.Context()
	f := newPollerCursorFixture(t)

	poller := NewPoller(f.db, f.store, f.hub, 50*time.Millisecond)
	go poller.Start(ctx)
	defer poller.Stop()

	first := f.nextBroadcastHash(t)
	second := f.nextBroadcastHash(t)
	if first != "aa11bb22cc33dd02" || second != "aa11bb22cc33dd03" {
		t.Fatalf("replayed %q then %q, want the two transmissions the store had not loaded", first, second)
	}
}

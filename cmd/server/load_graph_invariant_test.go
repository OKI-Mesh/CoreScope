package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
)

// TestLoadChunked_LoadsTheNeighborGraphWhenNoneIsLoaded pins the startup-ordering
// invariant (munger R1 #2). Graph-load-before-packet-load is the entire premise
// of PR #1643's fix: without an in-memory neighbor graph, the path_json relay-hop
// fallback cannot resolve hops, so relay-node analytics history collapses.
// main.go loads the graph first; a caller that did not gets it loaded by
// LoadChunked rather than a history built without relays.
func TestLoadChunked_LoadsTheNeighborGraphWhenNoneIsLoaded(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)

	nodeA, nodeB := paddedKey("aaaa0001"), paddedKey("bbbb0002")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	if err := db.CreateOrUpdateNode(ctx, database.NodeInput{PublicKey: nodeA, Name: "A", Role: "repeater", RxTime: at, IngestNow: at}); err != nil {
		t.Fatalf("seed node: %v", err)
	}
	observer := mustCreateTestObserver(t, ctx, db, nodeB, "B", "", at)
	seedZeroHopAdverts(t, db, nodeA, observer, 4, at)
	if _, err := db.RunNeighborRollup(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("rollup: %v", err)
	}

	// Deliberately DO NOT call store.graph.Store(...).
	store := NewPacketStore(db, &PacketStoreConfig{RetentionHours: 72})
	if store.graph.Load() != nil {
		t.Fatal("a new store already has a graph")
	}
	if err := store.LoadChunked(ctx, 1000); err != nil {
		t.Fatalf("LoadChunked(): %v", err)
	}
	g := store.graph.Load()
	if g == nil {
		t.Fatal("LoadChunked left the store without a neighbor graph")
	}
	if edges := g.Edges(); len(edges) != 1 || edges[0].Transmissions != 4 {
		t.Fatalf("edges = %+v, want the one stored link with 4 transmissions", edges)
	}
}

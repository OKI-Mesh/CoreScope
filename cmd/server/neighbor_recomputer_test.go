package main

import (
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgtest"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
)

// TestNeighborGraphRecomputerLoadsStoredLinks: the server builds its in-memory
// neighbor graph from the links the rollup stores. After the rollup stores another
// link, the reloader's atomic-swap must reflect it.
func TestNeighborGraphRecomputerLoadsStoredLinks(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)

	nodeA := paddedKey("aaaa0001")
	nodeB := paddedKey("bbbb0002")
	nodeC := paddedKey("cccc0003")
	nodeD := paddedKey("dddd0004")

	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	for _, n := range []database.NodeInput{
		{PublicKey: nodeA, Name: "A", Role: "repeater", RxTime: at, IngestNow: at},
		{PublicKey: nodeC, Name: "C", Role: "repeater", RxTime: at, IngestNow: at},
	} {
		if err := db.CreateOrUpdateNode(ctx, n); err != nil {
			t.Fatalf("seed %s: %v", n.Name, err)
		}
	}
	observerB := mustCreateTestObserver(t, ctx, db, nodeB, "B", "", at)
	observerD := mustCreateTestObserver(t, ctx, db, nodeD, "D", "", at)

	seedZeroHopAdverts(t, db, nodeA, observerB, 5, at)
	if _, err := db.RunNeighborRollup(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("rollup: %v", err)
	}

	store := &PacketStore{db: db}
	store.graph.Store(graphBuiltAt(time.Now()))

	store.refreshNeighborGraphFromSnapshot(ctx)
	g := store.graph.Load()
	if g == nil {
		t.Fatal("graph nil after refresh")
	}
	edges := g.Edges()
	if len(edges) != 1 || edges[0].Transmissions != 5 {
		t.Fatalf("after the first refresh: %+v", edges)
	}

	seedZeroHopAdverts(t, db, nodeC, observerD, 2, at)
	if _, err := db.RunNeighborRollup(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("rollup: %v", err)
	}
	store.refreshNeighborGraphFromSnapshot(ctx)
	g = store.graph.Load()
	if got := len(g.Edges()); got != 2 {
		t.Fatalf("expected 2 edges after second refresh, got %d", got)
	}
}

// A graph that cannot be reloaded stays as it was.
func TestNeighborGraphReloadKeepsTheGraphWhenTheStoreCannotBeRead(t *testing.T) {
	store := &PacketStore{}
	kept := graphBuiltAt(time.Now())
	store.graph.Store(kept)
	store.refreshNeighborGraphFromSnapshot(t.Context())
	if store.graph.Load() != kept {
		t.Fatal("the graph was replaced although there is no database to read")
	}
}

// The graph covers the configured number of UTC days, today included.
func TestNeighborGraphWindowEndsTomorrowAndStartsDaysBack(t *testing.T) {
	store := &PacketStore{config: &Config{NeighborGraph: &neighbors.Settings{MaxAgeDays: 3}}}
	at := time.Date(2026, 3, 10, 15, 30, 0, 0, time.UTC)
	from, to := store.neighborGraphWindow(at)
	if want := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Errorf("from = %s, want %s", from, want)
	}
	if want := time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC); !to.Equal(want) {
		t.Errorf("to = %s, want %s", to, want)
	}
	from, _ = (&PacketStore{}).neighborGraphWindow(at)
	if want := time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Errorf("default from = %s, want %s", from, want)
	}
}

// TestServerStartupRequiresMigratedSchema enforces #1287: the server
// MUST refuse to start if the ingestor hasn't run schema migrations.
// AssertReady on a DB missing the required columns returns an error
// listing every missing surface; main.go then calls log.Fatalf.
func TestServerStartupRequiresMigratedSchema(t *testing.T) {
	ctx := t.Context()
	dsn := pgtest.NewEmptyDatabase(t)

	_, err := OpenDB(ctx, dsn)
	if err == nil {
		t.Fatal("expected OpenDB to fail against an unmigrated DB; server would have started against an incomplete schema")
	}
	if !strings.Contains(err.Error(), "baseline") && !strings.Contains(err.Error(), "ready") {
		t.Errorf("expected error to indicate schema/readiness problem, got: %v", err)
	}
}

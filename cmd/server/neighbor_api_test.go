package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/gorilla/mux"
)

// ─── Helpers ───────────────────────────────────────────────────────────────────

// makeTestServer creates a Server whose store holds the given neighbor graph.
func makeTestServer(graph *neighbors.Graph) *Server {
	store := &PacketStore{}
	store.graph.Store(graph)
	return &Server{perfStats: NewPerfStats(), store: store}
}

// makeTestGraph is the graph of the given links, built just now.
func makeTestGraph(links ...neighbors.Link) *neighbors.Graph {
	return graphFrom(nil, links...)
}

// newEdge is a link from a to b, which a heard as the hop prefix, seen count
// times and last at lastSeen.
func newEdge(a, b, prefix string, count int64, lastSeen time.Time) neighbors.Link {
	l := hopLink(a, prefix, count, lastSeen, b)
	l.FirstSeen = lastSeen.Add(-24 * time.Hour)
	l.SNR = neighbors.Signal{Count: 1, Sum: -8, Min: -8, Max: -8}
	return l
}

// newAmbiguousEdge is a link from knownPK to a hop prefix that several nodes
// start with, or none.
func newAmbiguousEdge(knownPK, prefix string, candidates []string, count int64, lastSeen time.Time) neighbors.Link {
	l := hopLink(knownPK, prefix, count, lastSeen, candidates...)
	l.FirstSeen = lastSeen.Add(-24 * time.Hour)
	return l
}

func serveRequest(srv *Server, method, path string) *httptest.ResponseRecorder {
	router := mux.NewRouter()
	router.HandleFunc("/api/nodes/{pubkey}/neighbors", srv.handleNodeNeighbors).Methods("GET")
	router.HandleFunc("/api/analytics/neighbor-graph", srv.handleNeighborGraph).Methods("GET")

	req := httptest.NewRequest(method, path, nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	return rr
}

// ─── Tests: /api/nodes/{pubkey}/neighbors ──────────────────────────────────────

func TestNeighborAPI_EmptyGraph(t *testing.T) {
	srv := makeTestServer(makeTestGraph())
	rr := serveRequest(srv, "GET", "/api/nodes/deadbeef/neighbors")

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var resp api.NodeNeighborsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}
	if resp.Node != "deadbeef" {
		t.Errorf("node = %q, want deadbeef", resp.Node)
	}
	if len(resp.Neighbors) != 0 {
		t.Errorf("expected 0 neighbors, got %d", len(resp.Neighbors))
	}
	if resp.TotalObservations != 0 {
		t.Errorf("expected 0 observations, got %d", resp.TotalObservations)
	}
}

func TestNeighborAPI_SingleNeighbor(t *testing.T) {
	now := time.Now()
	e := newEdge("aaaa", "bbbb", "bb", 50, now)
	srv := makeTestServer(makeTestGraph(e))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor, got %d", len(resp.Neighbors))
	}
	n := resp.Neighbors[0]
	if n.Pubkey == nil || *n.Pubkey != "bbbb" {
		t.Errorf("expected pubkey bbbb, got %v", n.Pubkey)
	}
	if n.Count != 50 {
		t.Errorf("expected count 50, got %d", n.Count)
	}
	if n.Score <= 0 {
		t.Errorf("expected positive score, got %f", n.Score)
	}
	if n.Ambiguous {
		t.Error("expected not ambiguous")
	}
}

func TestNeighborAPI_MultipleNeighbors(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now)
	e2 := newEdge("aaaa", "cccc", "cc", 10, now)
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 2 {
		t.Fatalf("expected 2 neighbors, got %d", len(resp.Neighbors))
	}
	// Should be sorted by score descending.
	if resp.Neighbors[0].Score < resp.Neighbors[1].Score {
		t.Error("expected sorted by score descending")
	}
	if resp.TotalObservations != 110 {
		t.Errorf("expected 110 total observations, got %d", resp.TotalObservations)
	}
}

func TestNeighborAPI_AmbiguousCandidates(t *testing.T) {
	now := time.Now()
	e := newAmbiguousEdge("aaaa", "c0", []string{"c0de01", "c0de02"}, 12, now)
	srv := makeTestServer(makeTestGraph(e))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor, got %d", len(resp.Neighbors))
	}
	n := resp.Neighbors[0]
	if !n.Ambiguous {
		t.Error("expected ambiguous")
	}
	if n.Pubkey != nil {
		t.Errorf("expected nil pubkey for ambiguous, got %v", n.Pubkey)
	}
	if len(n.Candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d", len(n.Candidates))
	}
}

func TestNeighborAPI_UnresolvedPrefix(t *testing.T) {
	now := time.Now()
	e := newAmbiguousEdge("aaaa", "ff", []string{}, 3, now)
	srv := makeTestServer(makeTestGraph(e))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor, got %d", len(resp.Neighbors))
	}
	n := resp.Neighbors[0]
	if !n.Unresolved {
		t.Error("expected unresolved=true")
	}
	if len(n.Candidates) != 0 {
		t.Error("expected empty candidates for unresolved")
	}
}

func TestNeighborAPI_MinCountFilter(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now)
	e2 := newEdge("aaaa", "cccc", "cc", 2, now)
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors?min_count=10")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor after min_count filter, got %d", len(resp.Neighbors))
	}
	if *resp.Neighbors[0].Pubkey != "bbbb" {
		t.Error("expected bbbb to survive filter")
	}
}

func TestNeighborAPI_MinScoreFilter(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now)                     // score ~1.0
	e2 := newEdge("aaaa", "cccc", "cc", 1, now.Add(-30*24*time.Hour)) // very low score
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors?min_score=0.5")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor after min_score filter, got %d", len(resp.Neighbors))
	}
}

func TestNeighborAPI_ExcludeAmbiguous(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 50, now)
	e2 := newAmbiguousEdge("aaaa", "c0", []string{"c0de01", "c0de02"}, 10, now)
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors?include_ambiguous=false")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 non-ambiguous neighbor, got %d", len(resp.Neighbors))
	}
}

func TestNeighborAPI_UnknownNode(t *testing.T) {
	now := time.Now()
	e := newEdge("aaaa", "bbbb", "bb", 50, now)
	srv := makeTestServer(makeTestGraph(e))

	rr := serveRequest(srv, "GET", "/api/nodes/unknown1234/neighbors")
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 for unknown node, got %d", rr.Code)
	}

	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Neighbors) != 0 {
		t.Errorf("expected 0 neighbors for unknown node, got %d", len(resp.Neighbors))
	}
}

// ─── Tests: /api/analytics/neighbor-graph ──────────────────────────────────────

func TestNeighborGraphAPI_EmptyGraph(t *testing.T) {
	srv := makeTestServer(makeTestGraph())
	rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph")

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var resp api.NeighborGraphResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Edges) != 0 {
		t.Errorf("expected 0 edges, got %d", len(resp.Edges))
	}
	if resp.Stats.TotalEdges != 0 {
		t.Errorf("expected 0 total edges, got %d", resp.Stats.TotalEdges)
	}
	if resp.Stats.TotalNodes != 0 {
		t.Errorf("expected 0 total nodes, got %d", resp.Stats.TotalNodes)
	}
}

func TestNeighborGraphAPI_WithEdges(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now)
	e2 := newEdge("bbbb", "cccc", "cc", 50, now)
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph?min_count=1&min_score=0")
	var resp api.NeighborGraphResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Edges) != 2 {
		t.Fatalf("expected 2 edges, got %d", len(resp.Edges))
	}
	if resp.Stats.TotalNodes != 3 {
		t.Errorf("expected 3 nodes, got %d", resp.Stats.TotalNodes)
	}
	if resp.Stats.TotalEdges != 2 {
		t.Errorf("expected 2 total edges, got %d", resp.Stats.TotalEdges)
	}
}

func TestNeighborGraphAPI_MinCountDefault(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now) // passes default min_count=5
	e2 := newEdge("aaaa", "cccc", "cc", 2, now)   // fails default min_count=5
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph")
	var resp api.NeighborGraphResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Edges) != 1 {
		t.Fatalf("expected 1 edge with default min_count=5, got %d", len(resp.Edges))
	}
}

func TestNeighborGraphAPI_AmbiguousEdgesCount(t *testing.T) {
	now := time.Now()
	e1 := newEdge("aaaa", "bbbb", "bb", 100, now)
	e2 := newAmbiguousEdge("aaaa", "c0", []string{"c0de01", "c0de02"}, 50, now)
	srv := makeTestServer(makeTestGraph(e1, e2))

	rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph?min_count=1&min_score=0")
	var resp api.NeighborGraphResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if resp.Stats.AmbiguousEdges != 1 {
		t.Errorf("expected 1 ambiguous edge, got %d", resp.Stats.AmbiguousEdges)
	}
}

func TestNeighborAPI_DistanceKm_WithGPS(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)

	seen := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	latA, lonA := 51.5074, -0.1278
	latB, lonB := 51.5200, -0.1200
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "aaaa", Name: "NodeA", Role: "repeater", Lat: &latA, Lon: &lonA, RxTime: seen, IngestNow: seen,
	})
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "bbbb", Name: "NodeB", Role: "repeater", Lat: &latB, Lon: &lonB, RxTime: seen, IngestNow: seen,
	})

	cfg := &Config{Port: 3000}
	hub := NewHub()
	srv := NewServer(db, cfg, hub)
	store := newPacketStoreForTest(t, db)
	if err := store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache: %v", err)
	}
	srv.store = store

	now := time.Now()
	srv.store.graph.Store(makeTestGraph(newEdge("aaaa", "bbbb", "bb", 50, now)))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp api.NodeNeighborsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor, got %d", len(resp.Neighbors))
	}
	n := resp.Neighbors[0]
	if n.DistanceKm == nil {
		t.Fatal("expected distance_km to be set for GPS-enabled nodes")
	}
	if *n.DistanceKm <= 0 {
		t.Errorf("expected positive distance, got %f", *n.DistanceKm)
	}
}

func TestNeighborAPI_DistanceKm_NoGPS(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)

	// Nodes with 0,0 coords → HasGPS=false
	seen := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	lat, lon := 0.0, 0.0
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "aaaa", Name: "NodeA", Role: "repeater", Lat: &lat, Lon: &lon, RxTime: seen, IngestNow: seen,
	})
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "bbbb", Name: "NodeB", Role: "repeater", Lat: &lat, Lon: &lon, RxTime: seen, IngestNow: seen,
	})

	cfg := &Config{Port: 3000}
	hub := NewHub()
	srv := NewServer(db, cfg, hub)
	srv.store = newPacketStoreForTest(t, db)

	now := time.Now()
	srv.store.graph.Store(makeTestGraph(newEdge("aaaa", "bbbb", "bb", 50, now)))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	var resp api.NodeNeighborsResponse
	json.Unmarshal(rr.Body.Bytes(), &resp)

	if len(resp.Neighbors) != 1 {
		t.Fatalf("expected 1 neighbor, got %d", len(resp.Neighbors))
	}
	if resp.Neighbors[0].DistanceKm != nil {
		t.Errorf("expected nil distance_km for nodes without GPS, got %f", *resp.Neighbors[0].DistanceKm)
	}
}

// The region filter keeps the edges with at least one end among the nodes whose
// adverts were heard in the region.
func TestNeighborGraphAPI_RegionFilter(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	at := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Second) // inside the 15-minute lookback of RefreshNodeRegions

	nodeA, nodeB := paddedKey("aaaa0001"), paddedKey("bbbb0002")
	nodeC, nodeD := paddedKey("cccc0003"), paddedKey("dddd0004")
	for _, key := range []string{nodeA, nodeC} {
		if err := db.CreateOrUpdateNode(ctx, database.NodeInput{PublicKey: key, Name: key[:4], Role: "repeater", RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("seed node: %v", err)
		}
	}
	observerBru := mustCreateTestObserver(t, ctx, db, paddedKey("e1000001"), "bru", "BRU", at)
	observerLax := mustCreateTestObserver(t, ctx, db, paddedKey("e2000002"), "lax", "LAX", at)
	seedZeroHopAdverts(t, db, nodeA, observerBru, 1, at)
	seedZeroHopAdverts(t, db, nodeC, observerLax, 1, at)
	if err := db.RefreshNodeRegions(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("RefreshNodeRegions: %v", err)
	}

	srv := NewServer(db, &Config{Port: 3000}, NewHub())
	srv.store = &PacketStore{}
	srv.store.graph.Store(makeTestGraph(
		newEdge(nodeA, nodeB, "bb", 50, time.Now()),
		newEdge(nodeC, nodeD, "dd", 50, time.Now()),
	))

	edgesFor := func(query string) []api.GraphEdge {
		t.Helper()
		rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph?min_count=1&min_score=0"+query)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status %d", query, rr.Code)
		}
		var resp api.NeighborGraphResponse
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return resp.Edges
	}

	if got := edgesFor(""); len(got) != 2 {
		t.Errorf("no region: %d edges, want 2", len(got))
	}
	if got := edgesFor("&region=BRU"); len(got) != 1 || got[0].Source != nodeA {
		t.Errorf("region BRU: %+v, want only the edge from A", got)
	}
	if got := edgesFor("&region=LAX"); len(got) != 1 || got[0].Source != nodeC {
		t.Errorf("region LAX: %+v, want only the edge from C", got)
	}
	if got := edgesFor("&region=BRU,LAX"); len(got) != 2 {
		t.Errorf("regions BRU,LAX: %d edges, want 2", len(got))
	}
	if got := edgesFor("&region=SJC"); len(got) != 0 {
		t.Errorf("a region with no nodes kept %d edges", len(got))
	}
	if got := edgesFor("&region=All"); len(got) != 2 {
		t.Errorf("region All: %d edges, want 2", len(got))
	}
}

func TestNeighborGraphAPI_ResponseShape(t *testing.T) {
	now := time.Now()
	e := newEdge("aaaa", "bbbb", "bb", 100, now)
	srv := makeTestServer(makeTestGraph(e))

	rr := serveRequest(srv, "GET", "/api/analytics/neighbor-graph?min_count=1&min_score=0")
	var raw map[string]interface{}
	if err := json.Unmarshal(rr.Body.Bytes(), &raw); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}

	// Verify top-level keys.
	for _, key := range []string{"nodes", "edges", "stats"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("missing key %q in response", key)
		}
	}

	// Verify stats keys.
	stats := raw["stats"].(map[string]interface{})
	for _, key := range []string{"total_nodes", "total_edges", "ambiguous_edges", "avg_cluster_size"} {
		if _, ok := stats[key]; !ok {
			t.Errorf("missing stats key %q", key)
		}
	}
}

// ─── Tests: buildNodeInfoMap observer enrichment (#753) ────────────────────────

func TestBuildNodeInfoMap_ObserverEnrichment(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	now := time.Now().UTC()
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "aaaa1111", Name: "Repeater-1", Role: "repeater", RxTime: now, IngestNow: now,
	})
	mustCreateTestObserver(t, ctx, db, "bbbb2222", "Observer-Alpha", "", now)
	mustCreateTestObserver(t, ctx, db, "aaaa1111", "Obs-also-repeater", "", now)

	// Build a PacketStore with this DB (minimal — just need getCachedNodesAndPM)
	store := newPacketStoreForTest(t, db)
	if err := store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache: %v", err)
	}
	if err := store.LoadChunked(ctx, 1000); err != nil {
		t.Fatalf("LoadChunked(): %v", err)
	}

	srv := &Server{
		db:        db,
		store:     store,
		perfStats: NewPerfStats(),
	}

	m := srv.buildNodeInfoMap(ctx)

	// AAAA1111 should be from nodes table (repeater), NOT overwritten by observer
	if info, ok := m["aaaa1111"]; !ok {
		t.Error("expected aaaa1111 in map")
	} else if info.Role != "repeater" {
		t.Errorf("expected role=repeater for aaaa1111, got %q", info.Role)
	}

	// BBBB2222 should be enriched from observers table
	if info, ok := m["bbbb2222"]; !ok {
		t.Error("expected bbbb2222 in map (observer-only node)")
	} else {
		if info.Role != types.RoleObserver {
			t.Errorf("expected role=observer for bbbb2222, got %q", info.Role)
		}
		if info.Name != "Observer-Alpha" {
			t.Errorf("expected name=Observer-Alpha for bbbb2222, got %q", info.Name)
		}
	}
}

// TestBuildNodeInfoMap_FirstSeenIsCached asserts the regression introduced by
// #1627 r3 stays fixed: the per-pubkey first_seen field MUST come from the
// already-30s-cached getCachedNodesAndPM path, not from a fresh uncached
// `SELECT … FROM nodes` scan on every call.
//
// Method (no DB-driver wrapper needed): mutate nodes.first_seen directly
// through the pool between two consecutive calls to
// buildNodeInfoMap(). If first_seen is read fresh on every call (the
// regression), the second call sees the new value. If folded into the
// existing 30s node cache, both calls return the original value — same as
// every other nodeInfo field that comes from getAllNodes().
func TestBuildNodeInfoMap_FirstSeenIsCached(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	firstSeen := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	mustCreateTestNode(t, ctx, db, database.NodeInput{
		PublicKey: "aaaa1111", Name: "Repeater-1", Role: "repeater",
		RxTime: firstSeen, IngestNow: firstSeen,
	})

	store := newPacketStoreForTest(t, db)
	if err := store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache: %v", err)
	}

	srv := &Server{
		db:        db,
		store:     store,
		perfStats: NewPerfStats(),
	}

	m1 := srv.buildNodeInfoMap(ctx)
	first1 := m1["aaaa1111"].FirstSeen
	if !first1.Equal(firstSeen) {
		t.Fatalf("setup: expected first_seen=%v, got %v", firstSeen, first1)
	}

	mutated := time.Date(2099, 12, 31, 23, 59, 59, 0, time.UTC)
	if _, err := db.SQL().ExecContext(ctx, "UPDATE nodes SET first_seen=$1 WHERE public_key='aaaa1111'", mutated); err != nil {
		t.Fatalf("mutate: %v", err)
	}

	m2 := srv.buildNodeInfoMap(ctx)
	first2 := m2["aaaa1111"].FirstSeen
	if !first2.Equal(first1) {
		t.Errorf("buildNodeInfoMap re-scanned nodes.first_seen uncached (#1627 r3 regression): "+
			"call 1 saw %v, call 2 saw %v after out-of-band UPDATE; expected both calls to return "+
			"the snapshot value", first1, first2)
	}

	if err := store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache after mutate: %v", err)
	}
	m3 := srv.buildNodeInfoMap(ctx)
	if first3 := m3["aaaa1111"].FirstSeen; !first3.Equal(mutated) {
		t.Errorf("after RefreshNodeCache expected first_seen=%v, got %v — the UPDATE did not take effect, so the cached-value assertion above proved nothing", mutated, first3)
	}
}

func TestNeighborAPI_ObserversAreTheKeysThatReportedTheEdgeSorted(t *testing.T) {
	now := time.Now()
	link := newEdge("aaaa", "bbbb", "bb", 50, now)
	link.Observers = []string{"e100", "e200"}
	srv := makeTestServer(makeTestGraph(link))

	rr := serveRequest(srv, "GET", "/api/nodes/aaaa/neighbors")
	var resp api.NodeNeighborsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil || len(resp.Neighbors) != 1 {
		t.Fatalf("response %d: %v, %d neighbors", rr.Code, err, len(resp.Neighbors))
	}
	if got := resp.Neighbors[0].Observers; len(got) != 2 || got[0] != "e100" || got[1] != "e200" {
		t.Errorf("observers = %v, want [e100 e200]", got)
	}

	silent := makeTestServer(makeTestGraph(newEdge("aaaa", "bbbb", "bb", 50, now)))
	rr = serveRequest(silent, "GET", "/api/nodes/aaaa/neighbors")
	if !strings.Contains(rr.Body.String(), `"observers":[]`) {
		t.Errorf("an edge no observer reported must serialize observers as [], got %s", rr.Body.String())
	}
}

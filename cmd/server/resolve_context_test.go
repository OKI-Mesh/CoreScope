package main

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/database"
)

// ─── resolveWithContext adapter ────────────────────────────────────────────────

// The tiers themselves are tested in internal/neighbors. This checks that the
// prefix map hands the resolver the right nodes and returns the chosen node with
// the method label the API reports.
func TestResolveWithContextReturnsTheChosenNodeAndTheMethod(t *testing.T) {
	pm := buildPrefixMap([]nodeInfo{
		{Role: "repeater", PublicKey: "a1aaaaaa", Name: "Node-A1", HasGPS: true, Lat: 1, Lon: 2},
		{Role: "repeater", PublicKey: "a1bbbbbb", Name: "Node-A2"},
		{Role: "repeater", PublicKey: "c0c0c0c0", Name: "Context"},
	})

	node, method, score := pm.resolveWithContext("c0c0c0c0", nil, nil)
	if node == nil || node.Name != "Context" || method != "unique_prefix" || score != 1 {
		t.Errorf("unique = %v %s %v", node, method, score)
	}
	if node, method, _ := pm.resolveWithContext("ff", nil, nil); node != nil || method != "no_match" {
		t.Errorf("no match = %v %s", node, method)
	}

	var links fixtureLinks
	for i := 0; i < 100; i++ {
		links.upsertEdge("c0c0c0c0", "a1bbbbbb", time.Now(), nil)
	}
	graph := links.build(pm.list...)
	node, method, score = pm.resolveWithContext("a1", []string{"c0c0c0c0"}, graph)
	if node == nil || node.Name != "Node-A2" || method != "neighbor_affinity" || score <= 0 {
		t.Errorf("affinity = %v %s %v", node, method, score)
	}
	node, method, _ = pm.resolveWithContext("a1", nil, nil)
	if node == nil || node.Name != "Node-A1" || method != "gps_preference" {
		t.Errorf("gps = %v %s", node, method)
	}
}

// resolve, the lookup without context, still names the one node a prefix starts.
func TestPrefixMapResolveBackwardCompat(t *testing.T) {
	pm := buildPrefixMap([]nodeInfo{
		{Role: "repeater", PublicKey: "a1aaaaaa", Name: "Node-A1"},
		{Role: "repeater", PublicKey: "a1bbbbbb", Name: "Node-A2", HasGPS: true, Lat: 1, Lon: 2},
	})
	if ni := pm.resolve("a1"); ni == nil || ni.Name != "Node-A2" {
		t.Fatalf("expected the GPS node, got %v", ni)
	}
}

// ─── handleResolveHops enhanced response (API tests) ───────────────────────────

func TestResolveHopsAPI_UniquePrefix(t *testing.T) {
	ctx := t.Context()
	srv, router := setupTestServer(t)

	now := time.Now().UTC()
	uniquePK := "ff1122" + strings.Repeat("0", 58)

	if err := srv.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: uniquePK,
		Name:      "UniqueNode",
		Role:      "repeater",
		Lat:       fptr(37.0),
		Lon:       fptr(-122.0),
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed node: %v", err)
	}
	if err := srv.store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache(): %v", err)
	}

	req := httptest.NewRequest("GET", "/api/resolve-hops?hops=ff1122", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	var result api.ResolveHopsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}

	hr, ok := result.Resolved["ff1122"]
	if !ok {
		t.Fatal("expected hop in resolved map")
	}
	if hr.Confidence != "unique_prefix" {
		t.Fatalf("expected unique_prefix, got %s", hr.Confidence)
	}
}

func TestResolveHopsAPI_AmbiguousNoContext(t *testing.T) {
	ctx := t.Context()
	srv, router := setupTestServer(t)

	now := time.Now().UTC()
	for _, n := range []struct {
		pk       string
		name     string
		lat, lon float64
	}{
		{"ee1aaaaaaa" + strings.Repeat("0", 54), "Node-E1", 37.0, -122.0},
		{"ee1bbbbbbb" + strings.Repeat("0", 54), "Node-E2", 38.0, -121.0},
	} {
		if err := srv.db.CreateOrUpdateNode(ctx, database.NodeInput{
			PublicKey: n.pk,
			Name:      n.name,
			Role:      "repeater",
			Lat:       fptr(n.lat),
			Lon:       fptr(n.lon),
			RxTime:    now,
			IngestNow: now,
		}); err != nil {
			t.Fatalf("seed %s: %v", n.name, err)
		}
	}
	if err := srv.store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache(): %v", err)
	}

	req := httptest.NewRequest("GET", "/api/resolve-hops?hops=ee", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	var result api.ResolveHopsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}

	hr, ok := result.Resolved["ee"]
	if !ok {
		t.Fatal("expected hop in resolved map")
	}
	if hr.Confidence != "gps_preference" {
		t.Fatalf("expected gps_preference, got %s", hr.Confidence)
	}
	if len(hr.Candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d", len(hr.Candidates))
	}
	for _, c := range hr.Candidates {
		if c.AffinityScore != nil {
			t.Fatal("expected nil affinity score without context")
		}
	}
}

func TestResolveHopsAPI_WithAffinityContext(t *testing.T) {
	ctx := t.Context()
	srv, router := setupTestServer(t)

	now := time.Now().UTC()
	d1PK := "dd1aaaaaaa" + strings.Repeat("0", 54)
	d2PK := "dd1bbbbbbb" + strings.Repeat("0", 54)
	contextPK := "c0c0c0c0c0" + strings.Repeat("0", 54)

	for _, n := range []struct {
		pk       string
		name     string
		lat, lon float64
	}{
		{d1PK, "Node-D1", 37.0, -122.0},
		{d2PK, "Node-D2", 38.0, -121.0},
		{contextPK, "Context", 37.1, -122.1},
	} {
		if err := srv.db.CreateOrUpdateNode(ctx, database.NodeInput{
			PublicKey: n.pk,
			Name:      n.name,
			Role:      "repeater",
			Lat:       fptr(n.lat),
			Lon:       fptr(n.lon),
			RxTime:    now,
			IngestNow: now,
		}); err != nil {
			t.Fatalf("seed %s: %v", n.name, err)
		}
	}
	if err := srv.store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache(): %v", err)
	}

	var links fixtureLinks
	for i := 0; i < 100; i++ {
		links.upsertEdge(contextPK, d1PK, time.Now(), nil)
	}
	_, pm := srv.store.getCachedNodesAndPM()
	srv.store.graph.Store(links.build(pm.list...))

	req := httptest.NewRequest("GET", "/api/resolve-hops?hops=dd&from_node="+contextPK, nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	var result api.ResolveHopsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}

	hr, ok := result.Resolved["dd"]
	if !ok {
		t.Fatal("expected hop in resolved map")
	}
	if hr.Confidence != "neighbor_affinity" {
		t.Fatalf("expected neighbor_affinity, got %s", hr.Confidence)
	}
	if hr.BestCandidate == nil || *hr.BestCandidate != d1PK {
		t.Fatalf("expected bestCandidate %s, got %v", d1PK, hr.BestCandidate)
	}

	hasScore := false
	for _, c := range hr.Candidates {
		if c.AffinityScore != nil && *c.AffinityScore > 0 {
			hasScore = true
		}
	}
	if !hasScore {
		t.Fatal("expected at least one candidate with affinity score")
	}
}

func TestResolveHopsAPI_ResponseShape(t *testing.T) {
	ctx := t.Context()
	srv, router := setupTestServer(t)

	now := time.Now().UTC()
	if err := srv.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: "bb1aaaaaaa" + strings.Repeat("0", 54),
		Name:      "Node-B1",
		Role:      "repeater",
		Lat:       fptr(37.0),
		Lon:       fptr(-122.0),
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed node: %v", err)
	}
	if err := srv.store.RefreshNodeCache(ctx); err != nil {
		t.Fatalf("RefreshNodeCache(): %v", err)
	}

	req := httptest.NewRequest("GET", "/api/resolve-hops?hops=bb1a", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rr.Body.Bytes(), &raw); err != nil {
		t.Fatalf("bad JSON: %v", err)
	}
	if _, ok := raw["resolved"]; !ok {
		t.Fatal("missing 'resolved' key")
	}

	var resolved map[string]map[string]json.RawMessage
	if err := json.Unmarshal(raw["resolved"], &resolved); err != nil {
		t.Fatalf("bad resolved JSON: %v", err)
	}
	if len(resolved) == 0 {
		t.Fatal("expected at least one resolved hop")
	}

	for _, hr := range resolved {
		if _, ok := hr["confidence"]; !ok {
			t.Error("missing 'confidence' field in HopResolution")
		}
		if _, ok := hr["candidates"]; !ok {
			t.Error("missing 'candidates' field")
		}
	}
}

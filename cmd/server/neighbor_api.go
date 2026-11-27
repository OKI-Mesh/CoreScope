package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/gorilla/mux"
)

// ─── Graph accessor on Server ──────────────────────────────────────────────────

// getNeighborGraph returns the neighbor graph the store keeps fresh, loading it
// first when the store has none yet. With no store, or when the stored links
// cannot be read, it returns an empty graph.
func (s *Server) getNeighborGraph() *neighbors.Graph {
	if s.store != nil {
		s.store.ensureNeighborGraph()
		if g := s.store.graph.Load(); g != nil {
			return g
		}
	}
	return neighbors.NewGraph(nil, directoryOf(nil, nil), time.Now(), neighbors.Options{})
}

// Routes

func (s *Server) registerNeighborRoutes(r *mux.Router) {
	r.HandleFunc("/api/nodes/{pubkey}/neighbors", s.handleNodeNeighbors).Methods("GET")
	r.HandleFunc("/api/analytics/neighbor-graph", s.handleNeighborGraph).Methods("GET")
}

// ─── Handlers ──────────────────────────────────────────────────────────────────

func (s *Server) handleNodeNeighbors(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	pubkey := strings.ToLower(mux.Vars(r)["pubkey"])
	if s.cfg.IsBlacklisted(pubkey) {
		writeError(w, 404, "Not found")
		return
	}
	if s.isPubkeyHidden(ctx, pubkey) {
		writeError(w, 404, "Not found")
		return
	}

	minCount := 1
	if v := r.URL.Query().Get("min_count"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			minCount = n
		}
	}
	minScore := 0.0
	if v := r.URL.Query().Get("min_score"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			minScore = f
		}
	}
	includeAmbiguous := true
	if v := r.URL.Query().Get("include_ambiguous"); v == "false" {
		includeAmbiguous = false
	}

	graph := s.getNeighborGraph()
	edges := graph.Neighbors(pubkey)
	now := time.Now()

	// Build node info lookup for names/roles/coordinates.
	nodeMap := s.buildNodeInfoMap(ctx)

	// Look up the queried node's GPS coordinates for distance computation.
	var srcInfo nodeInfo
	if nodeMap != nil {
		srcInfo = nodeMap[pubkey]
	}

	var entries []api.NeighborEntry
	totalObs := 0

	for _, e := range edges {
		score := e.Score(now)
		count := int(e.Transmissions)
		if count < minCount || score < minScore {
			continue
		}
		if e.Ambiguous && !includeAmbiguous {
			continue
		}

		totalObs += count

		// Determine the "other" node (neighbor of the queried pubkey).
		neighborPK := e.Other(pubkey)

		entry := api.NeighborEntry{
			Prefix:       e.Prefix,
			Count:        count,
			CountsByMode: copyCountsByMode(e.CountsByMode),
			Score:        score,
			FirstSeen:    types.WireTimeSeconds{Time: e.FirstSeen},
			LastSeen:     types.WireTimeSeconds{Time: e.LastSeen},
			Ambiguous:    e.Ambiguous,
			Observers:    observerKeys(e.Observers),
		}

		if e.SNR.Count > 0 {
			avg := e.AvgSNR()
			entry.AvgSnr = &avg
		}

		if e.Ambiguous {
			if len(e.Candidates) == 0 {
				entry.Unresolved = true
			}
			for _, cpk := range e.Candidates {
				ce := api.CandidateEntry{Pubkey: cpk}
				if info, ok := nodeMap[strings.ToLower(cpk)]; ok {
					ce.Name = info.Name
					ce.Role = &info.Role
				}
				entry.Candidates = append(entry.Candidates, ce)
			}
		} else if neighborPK != "" {
			entry.Pubkey = &neighborPK
			if info, ok := nodeMap[strings.ToLower(neighborPK)]; ok {
				entry.Name = &info.Name
				entry.Role = &info.Role
				if srcInfo.HasGPS && info.HasGPS {
					d := haversineKm(srcInfo.Lat, srcInfo.Lon, info.Lat, info.Lon)
					entry.DistanceKm = &d
				}
			}
		}

		entries = append(entries, entry)
	}

	// Defense-in-depth: deduplicate unresolved prefix entries that match
	// resolved pubkey entries in the same neighbor set (fixes #698).
	entries = dedupPrefixEntries(entries)

	// Sort by score descending.
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Score > entries[j].Score
	})

	if entries == nil {
		entries = []api.NeighborEntry{}
	}

	resp := api.NodeNeighborsResponse{
		Node:              pubkey,
		Neighbors:         entries,
		TotalObservations: totalObs,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleNeighborGraph(w http.ResponseWriter, r *http.Request) {
	minCount := 5
	ctx := r.Context()
	if v := r.URL.Query().Get("min_count"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			minCount = n
		}
	}
	minScore := 0.1
	if v := r.URL.Query().Get("min_score"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			minScore = f
		}
	}
	region := r.URL.Query().Get("region")
	roleFilter := types.NodeRole(strings.ToLower(r.URL.Query().Get("role")))
	if roleFilter != "" && !roleFilter.Filterable() {
		writeError(w, http.StatusBadRequest, "invalid role")
		return
	}

	// #1481 P0-1: serve the default-shape request from the atomic-pointer
	// snapshot maintained by the background recomputer (5 min cadence).
	// Default shape: minCount=5, minScore=0.1, no region, no role.
	if minCount == 5 && minScore == 0.1 && region == "" && roleFilter == "" {
		if raw, age, ok := s.loadNeighborGraphCacheBytes(); ok {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache-Age-Seconds", cacheAgeSecondsHeader(age))
			w.Write(raw)
			return
		}
	}
	// #1483: also serve the (minCount=1, minScore=0) shape from cache —
	// that's what the analytics UI tab fetches so it can client-side
	// slider over the full edge set. Without this branch the user-
	// visible analytics tab still hit the cold compute path.
	if minCount == 1 && minScore == 0 && region == "" && roleFilter == "" {
		if raw, age, ok := s.loadNeighborGraphCacheBytesUnfiltered(); ok {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache-Age-Seconds", cacheAgeSecondsHeader(age))
			w.Write(raw)
			return
		}
	}

	resp := s.computeNeighborGraphResponseDispatch(ctx, minCount, minScore, region, roleFilter)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// computeNeighborGraphResponseDispatch routes to the test-injected
// function when set, otherwise to the real pipeline. #1483 follow-up.
func (s *Server) computeNeighborGraphResponseDispatch(ctx context.Context, minCount int, minScore float64, region string, roleFilter types.NodeRole) api.NeighborGraphResponse {
	if s.computeNeighborGraphResponseFn != nil {
		return s.computeNeighborGraphResponseFn(minCount, minScore, region, roleFilter)
	}
	return s.computeNeighborGraphResponse(ctx, minCount, minScore, region, roleFilter)
}

// buildDefaultNeighborGraphResponse builds the default-shape response
// used by the #1481 P0-1 recomputer. Goes through the dispatch so test
// hooks can inject failures (#1483 follow-up).
func (s *Server) buildDefaultNeighborGraphResponse(ctx context.Context) api.NeighborGraphResponse {
	return s.computeNeighborGraphResponseDispatch(ctx, 5, 0.1, "", "")
}

// computeNeighborGraphResponse does the full graph build + filter + score
// pipeline previously inlined in handleNeighborGraph.
func (s *Server) computeNeighborGraphResponse(ctx context.Context, minCount int, minScore float64, region string, roleFilter types.NodeRole) api.NeighborGraphResponse {
	graph := s.getNeighborGraph()
	allEdges := graph.Edges()
	now := time.Now()

	// Resolve the nodes of the region if filtering.
	var regionNodes map[string]bool
	if len(database.NormalizeRegionCodes(region)) > 0 && s.db != nil {
		keys, err := s.db.ListNodePubkeysByRegion(ctx, region)
		if err != nil {
			log.Printf("[neighbors] region %q: %v", region, err)
		} else {
			regionNodes = make(map[string]bool, len(keys))
			for _, k := range keys {
				regionNodes[strings.ToLower(k)] = true
			}
		}
	}

	nodeMap := s.buildNodeInfoMap(ctx)
	nodeSet := make(map[string]bool)
	var filteredEdges []api.GraphEdge
	ambiguousCount := 0

	for _, e := range allEdges {
		score := e.Score(now)
		count := int(e.Transmissions)
		if count < minCount || score < minScore {
			continue
		}

		// Role filter: at least one endpoint must match the role.
		if roleFilter != "" && nodeMap != nil {
			aInfo, aOK := nodeMap[strings.ToLower(e.A)]
			bInfo, bOK := nodeMap[strings.ToLower(e.B)]
			aMatch := aOK && aInfo.Role == roleFilter
			bMatch := bOK && bInfo.Role == roleFilter
			if !aMatch && !bMatch {
				continue
			}
		}

		// Region filter: at least one end must be a node of the region.
		if regionNodes != nil && !regionNodes[e.A] && !regionNodes[e.B] {
			continue
		}

		// Filter blacklisted nodes from graph.
		if s.cfg != nil && (s.cfg.IsBlacklisted(e.A) || s.cfg.IsBlacklisted(e.B)) {
			continue
		}
		// #1181: also drop edges touching a hidden-prefix node.
		if s.isPubkeyHidden(ctx, e.A) || s.isPubkeyHidden(ctx, e.B) {
			continue
		}

		ge := api.GraphEdge{
			Source:        e.A,
			Target:        e.B,
			Weight:        count,
			Score:         score,
			Bidirectional: true,
			Ambiguous:     e.Ambiguous,
		}
		if e.SNR.Count > 0 {
			avg := e.AvgSNR()
			ge.AvgSnr = &avg
		}

		if e.Ambiguous {
			ambiguousCount++
			// For ambiguous edges, use prefix as target.
			if e.B == "" {
				ge.Target = "prefix:" + e.Prefix
			}
		}

		filteredEdges = append(filteredEdges, ge)

		// Track nodes.
		if e.A != "" {
			nodeSet[e.A] = true
		}
		if e.B != "" {
			nodeSet[e.B] = true
		}
	}

	// Build node list.
	// Count neighbors per node from filtered edges.
	neighborCounts := make(map[string]int)
	for _, ge := range filteredEdges {
		neighborCounts[ge.Source]++
		neighborCounts[ge.Target]++
	}

	var nodes []api.GraphNode
	for pk := range nodeSet {
		gn := api.GraphNode{Pubkey: pk, NeighborCount: neighborCounts[pk]}
		if info, ok := nodeMap[strings.ToLower(pk)]; ok {
			gn.Name = &info.Name
			gn.Role = &info.Role
		}
		nodes = append(nodes, gn)
	}

	if filteredEdges == nil {
		filteredEdges = []api.GraphEdge{}
	}
	if nodes == nil {
		nodes = []api.GraphNode{}
	}

	avgCluster := 0.0
	if len(nodes) > 0 {
		avgCluster = float64(len(filteredEdges)*2) / float64(len(nodes))
	}

	return api.NeighborGraphResponse{
		Nodes: nodes,
		Edges: filteredEdges,
		Stats: api.GraphStats{
			TotalNodes:          len(nodes),
			TotalEdges:          len(filteredEdges),
			AmbiguousEdges:      ambiguousCount,
			AvgClusterSize:      avgCluster,
			RejectedEdgesGeoFar: int64(graph.RejectedGeoFar()),
		},
	}
}

// ─── Helpers ───────────────────────────────────────────────────────────────────

// copyCountsByMode returns a shallow copy of the per-mode count map so the
// API response doesn't share state with the live in-memory edge. Returns
// nil for empty/nil input so omitempty drops the field from legacy payloads.
func copyCountsByMode(m map[int]int64) map[string]int {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]int, len(m))
	for mode, count := range m {
		out[strconv.Itoa(mode)] = int(count)
	}
	return out
}

// observerKeys is the observers of an edge for the wire: a list, never null.
func observerKeys(keys []string) []string {
	if len(keys) == 0 {
		return []string{}
	}
	return slices.Clone(keys)
}

func observerList(m map[string]bool) []string {
	if len(m) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// buildNodeInfoMap returns a map of lowercase pubkey → nodeInfo for name/role lookups.
func (s *Server) buildNodeInfoMap(ctx context.Context) map[string]nodeInfo {
	if s.store == nil {
		return nil
	}
	// FirstSeen is folded into getAllNodes (and therefore into the 30s
	// node cache) so callers like /api/nodes/{pk}/reach get the field
	// without a per-request SELECT — fixes #1627 r3 regression.
	nodes, _ := s.store.getCachedNodesAndPM()
	m := make(map[string]nodeInfo, len(nodes))
	for _, n := range nodes {
		m[strings.ToLower(n.PublicKey)] = n
	}

	// Enrich observer-only nodes: if an observer pubkey isn't already in the
	// map (i.e. it's not also a repeater/companion), add it with role "observer".
	if s.db != nil {
		observers, err := s.db.ListObserverNames(ctx)
		if err != nil {
			// Names are enrichment: serve the node map without observers.
			log.Printf("[nodes] observer names: %v", err)
			return m
		}
		for _, o := range observers {
			key := strings.ToLower(o.Pubkey)
			if _, exists := m[key]; !exists {
				m[key] = nodeInfo{PublicKey: o.Pubkey, Name: o.Name, Role: types.RoleObserver}
			}
		}
	}

	return m
}

// dedupPrefixEntries merges unresolved prefix entries with resolved pubkey entries
// where the prefix is a prefix of the resolved pubkey. Defense-in-depth for #698.
func dedupPrefixEntries(entries []api.NeighborEntry) []api.NeighborEntry {
	if len(entries) < 2 {
		return entries
	}

	// Mark indices of unresolved entries to remove after merging.
	remove := make(map[int]bool)

	for i := range entries {
		if entries[i].Pubkey != nil {
			continue // only check unresolved (no pubkey)
		}
		prefix := strings.ToLower(entries[i].Prefix)
		if prefix == "" {
			continue
		}
		// Find all resolved entries matching this prefix.
		matchIdx := -1
		matchCount := 0
		for j := range entries {
			if i == j || entries[j].Pubkey == nil {
				continue
			}
			if strings.HasPrefix(strings.ToLower(*entries[j].Pubkey), prefix) {
				matchIdx = j
				matchCount++
			}
		}
		// Only merge when exactly one resolved entry matches — ambiguous
		// prefixes that match multiple resolved neighbors must not be
		// arbitrarily assigned to one of them.
		if matchCount != 1 {
			continue
		}
		j := matchIdx

		// Merge counts from unresolved into resolved.
		entries[j].Count += entries[i].Count
		if entries[i].CountsByMode != nil {
			if entries[j].CountsByMode == nil {
				entries[j].CountsByMode = make(map[string]int)
			}
			for mode, count := range entries[i].CountsByMode {
				entries[j].CountsByMode[mode] += count
			}
		}

		// Preserve higher LastSeen.
		if entries[i].LastSeen.After(entries[j].LastSeen.Time) {
			entries[j].LastSeen = entries[i].LastSeen
		}

		// Merge observers.
		obsSet := make(map[string]bool)
		for _, o := range entries[j].Observers {
			obsSet[o] = true
		}
		for _, o := range entries[i].Observers {
			obsSet[o] = true
		}
		entries[j].Observers = observerList(obsSet)

		remove[i] = true
	}

	if len(remove) == 0 {
		return entries
	}

	result := make([]api.NeighborEntry, 0, len(entries)-len(remove))
	for i, e := range entries {
		if !remove[i] {
			result = append(result, e)
		}
	}
	return result
}

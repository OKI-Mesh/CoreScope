package main

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// ─── Debug API Handler ─────────────────────────────────────────────────────────

func (s *Server) handleDebugAffinity(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	prefixFilter := strings.ToLower(r.URL.Query().Get("prefix"))
	nodeFilter := strings.ToLower(r.URL.Query().Get("node"))

	graph := s.getNeighborGraph()
	now := time.Now()
	nodeMap := s.buildNodeInfoMap(ctx)

	allEdges := graph.Edges()

	// Build edges response
	var debugEdges []api.DebugEdge
	nodeSet := make(map[string]bool)
	resolvedCount := 0
	ambiguousCount := 0
	unresolvedCount := 0
	var scoreSum float64
	var scoreCount int

	for _, e := range allEdges {
		// Apply filters
		if prefixFilter != "" && !strings.EqualFold(e.Prefix, prefixFilter) {
			continue
		}
		if nodeFilter != "" {
			if !strings.EqualFold(e.A, nodeFilter) && !strings.EqualFold(e.B, nodeFilter) {
				// Also check if any candidate matches
				found := false
				for _, c := range e.Candidates {
					if strings.EqualFold(c, nodeFilter) {
						found = true
						break
					}
				}
				if !found {
					continue
				}
			}
		}

		score := e.Score(now)
		de := api.DebugEdge{
			NodeA:            e.A,
			NodeB:            e.B,
			Prefix:           e.Prefix,
			Weight:           int(e.Transmissions),
			ObservationCount: int(e.Observations),
			LastSeen:         types.WireTimeSeconds{Time: e.LastSeen},
			FirstSeen:        types.WireTimeSeconds{Time: e.FirstSeen},
			Score:            math.Round(score*1000) / 1000,
			Observers:        observerKeys(e.Observers),
			Ambiguous:        e.Ambiguous,
			Resolved:         e.Resolved,
		}

		if e.SNR.Count > 0 {
			avg := e.AvgSNR()
			de.AvgSnr = &avg
		}

		// Add names
		if nodeMap != nil {
			if info, ok := nodeMap[strings.ToLower(e.A)]; ok {
				de.NodeAName = info.Name
			}
			if info, ok := nodeMap[strings.ToLower(e.B)]; ok {
				de.NodeBName = info.Name
			}
		}

		if e.Ambiguous {
			if len(e.Candidates) == 0 {
				de.Unresolved = true
				unresolvedCount++
			} else {
				ambiguousCount++
			}
		} else {
			resolvedCount++
			scoreSum += score
			scoreCount++
		}

		debugEdges = append(debugEdges, de)

		if e.A != "" {
			nodeSet[e.A] = true
		}
		if e.B != "" {
			nodeSet[e.B] = true
		}
	}

	// Build resolutions from the graph's disambiguation history
	resolutions := s.buildResolutions(graph, nodeMap, prefixFilter, nodeFilter)

	// Cold-start coverage: % of 1-byte prefixes with ≥3 observations
	coldStart := s.computeColdStartCoverage(allEdges)

	avgConf := 0.0
	if scoreCount > 0 {
		avgConf = math.Round(scoreSum/float64(scoreCount)*1000) / 1000
	}

	if debugEdges == nil {
		debugEdges = []api.DebugEdge{}
	}
	if resolutions == nil {
		resolutions = []api.DebugResolution{}
	}

	// Sort edges by weight descending
	sort.Slice(debugEdges, func(i, j int) bool {
		return debugEdges[i].Weight > debugEdges[j].Weight
	})

	builtAt := graph.BuiltAt()

	cacheAge := ""
	var lastRebuild *types.WireTimeSeconds // nil (null on the wire) before the first build
	if !builtAt.IsZero() {
		cacheAge = fmt.Sprintf("%.1fs", time.Since(builtAt).Seconds())
		lastRebuild = &types.WireTimeSeconds{Time: builtAt}
	}

	resp := api.DebugAffinityResponse{
		Edges:       debugEdges,
		Resolutions: resolutions,
		Stats: api.DebugStats{
			TotalEdges:        len(debugEdges),
			TotalNodes:        len(nodeSet),
			ResolvedCount:     resolvedCount,
			AmbiguousCount:    ambiguousCount,
			UnresolvedCount:   unresolvedCount,
			AvgConfidence:     avgConf,
			ColdStartCoverage: coldStart,
			CacheAge:          cacheAge,
			LastRebuild:       lastRebuild,
		},
	}

	writeJSON(w, resp)
}

// buildResolutions generates per-prefix resolution decision logs. Each decision
// shows the candidates ranked by how much their neighbors overlap the known
// node's, and, through the resolver, the tier that picks among them when there
// is no clear overlap (affinity → geo → GPS → observation_count_fallback).
func (s *Server) buildResolutions(graph *neighbors.Graph, nodeMap map[string]nodeInfo, prefixFilter, nodeFilter string) []api.DebugResolution {
	var pm *prefixMap
	if s.store != nil {
		_, pm = s.store.getCachedNodesAndPM()
	}

	var resolutions []api.DebugResolution
	for _, d := range graph.Decisions() {
		if prefixFilter != "" && !strings.EqualFold(d.Prefix, prefixFilter) {
			continue
		}
		if nodeFilter != "" && !strings.EqualFold(d.Known, nodeFilter) && !strings.EqualFold(d.Chosen, nodeFilter) {
			continue
		}

		candidates := make([]api.DebugCandidate, 0, len(d.Candidates))
		for _, c := range d.Candidates {
			dc := api.DebugCandidate{
				Pubkey:  c.Node,
				Score:   int(c.Transmissions),
				Jaccard: math.Round(c.Jaccard*1000) / 1000,
			}
			if info, ok := nodeMap[strings.ToLower(c.Node)]; ok {
				dc.Name = info.Name
			}
			candidates = append(candidates, dc)
		}

		dr := api.DebugResolution{
			Prefix:           d.Prefix,
			ThresholdApplied: neighbors.ConfidenceRatio,
			KnownNode:        d.Known,
			Candidates:       candidates,
		}
		if info, ok := nodeMap[strings.ToLower(d.Known)]; ok {
			dr.KnownNodeName = info.Name
		}
		if pm != nil {
			_, dr.Tier, _ = pm.resolveWithContext(d.Prefix, []string{d.Known}, graph)
		}

		if d.Settled() {
			dr.Chosen = candidates[0].Pubkey
			dr.ChosenName = candidates[0].Name
			dr.ChosenScore = candidates[0].Score
			dr.ChosenJaccard = candidates[0].Jaccard
			dr.Confidence = "HIGH"
			dr.Method = "auto-resolved"
			dr.Ratio = math.Round(d.Ratio*10) / 10
		} else {
			dr.Confidence = "AMBIGUOUS"
			dr.Method = "ambiguous"
			if len(candidates) >= 2 {
				dr.ChosenScore = candidates[0].Score
				dr.ChosenJaccard = candidates[0].Jaccard
				if candidates[1].Jaccard > 0 {
					dr.Ratio = math.Round(d.Ratio*10) / 10
				}
			}
		}
		resolutions = append(resolutions, dr)
	}
	return resolutions
}

// computeColdStartCoverage returns the % of active 1-byte hex prefixes with ≥3 observations.
func (s *Server) computeColdStartCoverage(edges []*neighbors.Edge) float64 {
	// Track which 1-byte prefixes have sufficient observations
	prefixObs := make(map[string]int) // 1-byte prefix → total observations
	for _, e := range edges {
		if len(e.Prefix) == 2 { // 1-byte = 2 hex chars
			prefixObs[strings.ToLower(e.Prefix)] += int(e.Transmissions)
		}
	}

	if len(prefixObs) == 0 {
		return 0
	}

	covered := 0
	for _, count := range prefixObs {
		if count >= neighbors.MinTransmissions {
			covered++
		}
	}

	return math.Round(float64(covered)/float64(len(prefixObs))*1000) / 10
}

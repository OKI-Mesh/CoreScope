// Package main: in-memory path resolution helpers.
//
// cmd/server only reads the neighbor graph. The stored links it is built from
// are computed by the rollup (internal/database), and the loader and recomputer
// that keep it fresh are in neighbor_graph.go and neighbor_recomputer.go.
package main

import (
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
)

// ─── resolved_path helpers (read-only / in-memory only) ────────────────────────

// resolvePathForObs resolves hop prefixes to full pubkeys for an
// observation. Pure compute — does NOT persist (the ingestor owns
// writes to observations.resolved_path).
func resolvePathForObs(pathJSON, observerID string, tx *StoreTx, pm *prefixMap, graph *neighbors.Graph) []*string {
	hops := parsePathJSON(pathJSON)
	if len(hops) == 0 {
		return nil
	}
	contextPKs := make([]string, 0, 3)
	if observerID != "" {
		contextPKs = append(contextPKs, strings.ToLower(observerID))
	}
	fromNode := extractFromNode(tx)
	if fromNode != "" {
		contextPKs = append(contextPKs, strings.ToLower(fromNode))
	}
	resolved := make([]*string, len(hops))
	// Reuse a single ctx buffer across hops instead of allocating per hop.
	// Capacity +2 for the previous-hop resolved PK that may be appended.
	ctx := make([]string, len(contextPKs), len(contextPKs)+2)
	copy(ctx, contextPKs)
	ctxLen := len(ctx)
	for i, hop := range hops {
		// Reset to base context (trim any previously appended resolved PK)
		ctx = ctx[:ctxLen]
		if i > 0 && resolved[i-1] != nil {
			ctx = append(ctx, *resolved[i-1])
		}
		node, _, _ := pm.resolveWithContext(hop, ctx, graph)
		if node != nil {
			pk := strings.ToLower(node.PublicKey)
			resolved[i] = &pk
		}
	}
	return resolved
}

// resolvePathForObsColdLoad is the cold-load (Load / loadChunk / scanAndMergeChunk)
// variant of resolvePathForObs that gates hop resolution on `unique_prefix`
// only. Live ingest uses the affinity/observation-count tiebreak via
// resolvePathForObs because it has roughly-current state. Cold load runs
// against observations up to retentionHours (168h) old, where today's
// affinity winner ≠ historical affinity winner for that prefix — silently
// mis-attributing the relay (PR #1643 R1 munger #1, "time-travel attribution
// gate").
//
// Behavior: hops whose prefix maps to exactly one repeater resolve as
// usual; hops whose prefix maps to multiple candidates return nil and
// increment skipped (caller-owned counter for observability — a single
// summary log line at the end of Load surfaces the total).
//
// Under-attribute > mis-attribute (reviewer consensus on PR #1643).
func resolvePathForObsColdLoad(pathJSON, observerID string, tx *StoreTx, pm *prefixMap, skipped *int) []*string {
	hops := parsePathJSON(pathJSON)
	if len(hops) == 0 {
		return nil
	}
	resolved := make([]*string, len(hops))
	for i, hop := range hops {
		// unique_prefix iff the prefix maps to exactly one candidate
		// after the observer-known nonRelay filter. Mirrors the
		// `len(candidates) == 1 → "unique_prefix"` arm of
		// resolveWithContext (store.go ~6380). Calling resolveWithContext
		// with a nil graph and empty context skips the affinity/
		// observation-count tiers entirely — but tier-4
		// observation_count_fallback would still pick a winner for
		// ambiguous prefixes, which is exactly what we must NOT do.
		// Hence the explicit candidate-count check here.
		candidates := pm.relayCandidates(hop)
		if len(candidates) == 1 {
			pk := strings.ToLower(candidates[0].PublicKey)
			resolved[i] = &pk
			continue
		}
		// Ambiguous (len > 1) or no_match (len == 0). Under-attribute.
		if len(candidates) > 1 && skipped != nil {
			*skipped++
		}
		// resolved[i] stays nil; extractResolvedPubkeys filters it out.
	}
	return resolved
}

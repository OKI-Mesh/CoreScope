package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// neighborGraphStaleAfter is how old the in-memory graph may get before the
// path inspector flags its answer as stale and asks for a reload.
const neighborGraphStaleAfter = 5 * time.Minute

// neighborSettings is the neighborGraph section of the configuration, nil when
// there is none, which the settings treat as all defaults.
func (s *PacketStore) neighborSettings() *neighbors.Settings {
	if s.config == nil {
		return nil
	}
	return s.config.NeighborGraph
}

// neighborGraphWindow is the span of stored links the graph covers: the
// configured number of UTC days, ending with today.
func (s *PacketStore) neighborGraphWindow(now time.Time) (from, to time.Time) {
	return s.neighborSettings().Window(now)
}

// neighborGraphOptions are the knobs the configuration sets on the graph.
func (s *PacketStore) neighborGraphOptions() neighbors.Options {
	options := s.neighborSettings().Options(nil, nil)
	if s.config == nil {
		return options
	}
	options.PathTrust = s.config.PathTrust
	if s.config.DebugAffinity {
		options.Log = func(prefix, message string) {
			log.Printf("[affinity] prefix %s: %s", prefix, message)
		}
	}
	return options
}

// loadNeighborGraph reads the stored links of the window and builds the graph
// from them, against the nodes the store knows now. On error it returns no graph,
// so a caller keeps serving the one it has.
func (s *PacketStore) loadNeighborGraph(ctx context.Context) (*neighbors.Graph, error) {
	if s.db == nil {
		return nil, fmt.Errorf("load neighbor links: no database")
	}
	now := time.Now().UTC()
	from, to := s.neighborGraphWindow(now)
	links, err := s.db.ListNeighborLinks(ctx, from, to)
	if err != nil {
		return nil, fmt.Errorf("load neighbor links: %w", err)
	}
	_, pm := s.getCachedNodesAndPM()
	return neighbors.NewGraph(links, pm.directory, now, s.neighborGraphOptions()), nil
}

// neighborGraphIsStale reports whether the graph is older than
// neighborGraphStaleAfter.
func neighborGraphIsStale(g *neighbors.Graph) bool {
	return g == nil || time.Since(g.BuiltAt()) > neighborGraphStaleAfter
}

// extractFromNode pulls the originator pubkey from a StoreTx's DecodedJSON.
// ADVERTs use "pubKey"; other packets may use "from_node" or "from".
// Uses the cached ParsedDecoded() accessor to avoid repeated json.Unmarshal.
func extractFromNode(tx *StoreTx) string {
	decoded := tx.ParsedDecoded()
	if decoded == nil {
		return ""
	}
	// ANON_REQ carries the originator's full Ed25519 pubkey as
	// "ephemeralPubKey" (#1777) — the same trust level as ADVERT's "pubKey",
	// unlike the 1-byte truncated src/dst hashes on REQ/RESP/PATH/TXT.
	// Gated on the actual payload type (rather than just checking whether
	// the JSON key happens to be present) so this stays correct even if a
	// future decoder change reuses the "ephemeralPubKey" name for a
	// different, non-originator field on some other payload type — the
	// field name alone would no longer be a safe signal, but the payload
	// type check still is.
	if tx.PayloadType != nil && *tx.PayloadType == types.PayloadANON_REQ {
		if v, ok := decoded["ephemeralPubKey"]; ok {
			if s, ok := v.(string); ok && s != "" {
				return s
			}
		}
	}
	for _, field := range []string{"pubKey", "from_node", "from"} {
		if v, ok := decoded[field]; ok {
			if s, ok := v.(string); ok && s != "" {
				return s
			}
		}
	}
	return ""
}

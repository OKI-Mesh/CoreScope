package main

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Per-node hop count statistics (issue #1812).
//
// A repeater decides whether to forward a flood with
// isFloodHopLimitExceeded (firmware src/helpers/RoutingPolicy.h:15-21),
// comparing getPathHashCount() (src/Packet.h:80, path_len & 63) against
// flood.max, flood.max.unscoped (ROUTE_TYPE_FLOOD only) and flood.max.advert
// (PAYLOAD_TYPE_ADVERT only). Mesh::routeRecvPacket (src/Mesh.cpp:344-350)
// runs that check with n hashes in the path and then writes its own hash at
// index n. So the node's zero-based index in an observed flood path is the hop
// count its flood.max check saw. Firmware refs: meshcore-dev/MeshCore 0679dbef.
//
// Hash rules the attribution relies on:
//   - A node forwards a given flood once (wasSeen/markSeen before
//     routeRecvPacket, e.g. src/Mesh.cpp:265-285 for adverts), so it sits at
//     one index in every observation that contains it. A prefix match at two
//     different indices means another node shares the prefix.
//   - All hops of one packet share one hash size (src/Packet.h:79), so every
//     match in a packet is the same prefix string.
//   - An originator marks its own flood seen before sending
//     (Mesh::sendFlood, src/Mesh.cpp:651 and :680), so it never appears in
//     that path.
//   - DIRECT paths are the remaining route and shrink at every hop
//     (removeSelfFromPath, src/Mesh.cpp:334-341); the flood.max limits only
//     apply to floods (examples/simple_repeater/MyMesh.cpp:436-437). DIRECT
//     packets carry no hop count for this purpose and are skipped.

var (
	hopTagsUnscoped       = []string{"flood", "unscoped"}
	hopTagsScoped         = []string{"flood", "scoped"}
	hopTagsUnscopedAdvert = []string{"flood", "unscoped", "advert"}
	hopTagsScopedAdvert   = []string{"flood", "scoped", "advert"}
)

// computeNodeHopPackets returns one entry per flood packet in txs, first seen
// after from, that the node forwarded, and how many packets carry the node's
// prefix at one index without being attributable to it.
//
// A packet counts when the node's prefix sits at exactly one index across all
// its observations, and that hop is the node independently of the server
// resolver's pick: either the node is the only relay candidate for the prefix,
// or, for a colliding prefix, at least one observation resolves that hop to the
// node under the ingestor's strict neighbor rule (hopAttributor.strictHopAt)
// and none resolves it to another node. Everything else with the node's prefix
// is counted as ambiguous and left out. The answer depends only on the
// observed paths, the prefix map and the neighbor graph, so it is the same
// after a restart as after live ingest.
//
// Every observation is read, not an index: byNode holds the resolver's pick at
// ingest and other picks after a cold load, and byPathHop only indexes each
// packet's longest path, which for a busy relay often runs through another
// branch of the flood (on a live 7-day sample it held 9,995 of the 23,081
// attributable packets of one repeater, skewed towards higher hop counts).
//
// txs must be deduplicated. Cost is linear in the observations of the flood
// packets in the window: a substring test per observation, the hop scan only
// for observations that contain the node's first prefix byte, and the strict
// walk only for colliding prefixes.
func computeNodeHopPackets(pubkey string, txs []*StoreTx, from time.Time, pm *prefixMap, graph *neighbors.Graph) ([]api.NodeHopPacket, int) {
	lowerPK := strings.ToLower(pubkey)
	// Every hop hash of the node, whatever its size, starts with its first
	// pubkey byte, and path hops are written in upper case
	// (internal/packetpath/path.go:50; none of 1,495,712 live observations of
	// 7 days had a lower-case hex digit), so an observation without that byte
	// after an opening quote holds no hop of the node.
	quotedFirstByte := `"` + strings.ToUpper(lowerPK[:2])
	packets := make([]api.NodeHopPacket, 0)
	ambiguous := 0
	attr := transmissions.NewHopAttributor(pm.directory, graph)
	onlyCandidate := map[string]bool{}

	for _, tx := range txs {
		if tx.RouteType == nil || !tx.RouteType.IsFlood() || (!from.IsZero() && !tx.FirstSeen.After(from)) {
			continue
		}

		idx, prefix, conflict := -1, "", false
		for _, obs := range tx.Observations {
			p := obs.PathJSON
			if !strings.Contains(p, quotedFirstByte) {
				continue
			}
			for i, pos := 0, 0; ; i++ {
				hop, next, ok := packetpath.NextHop(p, pos)
				if !ok {
					break
				}
				pos = next
				if len(hop) == 0 || len(hop) > len(lowerPK) || !strings.EqualFold(hop, lowerPK[:len(hop)]) {
					continue
				}
				if idx < 0 {
					idx, prefix = i, lowerPK[:len(hop)]
				} else if i != idx {
					conflict = true
				}
			}
		}
		if idx < 0 {
			continue
		}
		origin := ""
		if tx.DecodedJSON != "" && strings.Contains(tx.DecodedJSON, "ubKey") {
			origin = strings.ToLower(extractFromNode(tx))
			if origin == lowerPK {
				continue
			}
		}
		if conflict {
			ambiguous++
			continue
		}

		advert := tx.PayloadType != nil && *tx.PayloadType == types.PayloadADVERT
		only, known := onlyCandidate[prefix]
		if !known {
			cands := attr.Candidates(prefix)
			only = len(cands) == 1 && cands[0] == lowerPK
			onlyCandidate[prefix] = only
		}
		if !only && !attributeByNeighbor(attr, tx, idx, prefix, advert, origin, lowerPK) {
			ambiguous++
			continue
		}

		tags := hopTagsUnscoped
		switch {
		case *tx.RouteType == types.RouteTransportFlood && advert:
			tags = hopTagsScopedAdvert
		case *tx.RouteType == types.RouteTransportFlood:
			tags = hopTagsScoped
		case advert:
			tags = hopTagsUnscopedAdvert
		}
		packets = append(packets, api.NodeHopPacket{Hash: tx.Hash, Timestamp: types.WireTimeSeconds{Time: tx.FirstSeen}, Hops: idx, Tags: tags})
	}
	return packets, ambiguous
}

// attributeByNeighbor reports whether the hop at idx, which carries prefix, is
// the node under the strict neighbor rule in at least one observation and
// another node in none. The ingestor anchors hop 0 on the originator only for
// adverts (cmd/ingestor/db.go FromPubkey), and so does this. An observation
// whose path text equals the previous walked one up to hop idx reuses its
// result.
func attributeByNeighbor(attr *transmissions.HopAttributor, tx *StoreTx, idx int, prefix string, advert bool, origin, lowerPK string) bool {
	if !advert {
		origin = ""
	}
	self := false
	walked, pk := "", ""
	for _, obs := range tx.Observations {
		if walked == "" || !strings.HasPrefix(obs.PathJSON, walked) {
			r, end, ok := attr.StrictHopAt(obs.PathJSON, idx, prefix, origin)
			if !ok {
				continue
			}
			walked, pk = obs.PathJSON[:end], r
		}
		switch pk {
		case "":
		case lowerPK:
			self = true
		default:
			return false
		}
	}
	return self
}

// GetNodeHopAnalytics returns the hop count at this node for every flood packet
// it forwarded in the last days. Returns nil for an unknown node.
func (s *PacketStore) GetNodeHopAnalytics(ctx context.Context, pubkey string, days int) (*api.NodeHopAnalyticsResponse, error) {
	node, err := s.db.GetNodeByPubkey(ctx, pubkey)
	if errors.Is(err, database.ErrNotFound) {
		return nil, nil
	}
	if err != nil || node == nil {
		return nil, err
	}

	now := time.Now()
	from := now.Add(-time.Duration(days) * 24 * time.Hour).UTC()

	s.mu.RLock()
	_, pm := s.getCachedNodesAndPM()
	packets, ambiguous := computeNodeHopPackets(pubkey, s.packets, from, pm, s.graph.Load())
	s.mu.RUnlock()

	return &api.NodeHopAnalyticsResponse{
		TimeRange: api.NodeTimeRange{
			From: types.WireTimeSeconds{Time: from},
			To:   types.WireTimeSeconds{Time: now.UTC()},
			Days: days,
		},
		Packets:   packets,
		Ambiguous: ambiguous,
	}, nil
}

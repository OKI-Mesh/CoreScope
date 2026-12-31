package main

import (
	"maps"
	"slices"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

// directoryOf is the neighbors directory of the server's node list: the nodes a
// hop can name, with positions, minus those known to be listeners only.
func directoryOf(list []nodeInfo, nonRelay map[string]struct{}) *neighbors.Directory {
	known := make([]nodes.Node, len(list))
	for i, n := range list {
		role := n.Role
		known[i] = nodes.Node{PublicKey: n.PublicKey, Role: &role, AdvertCount: n.ObservationCount}
		if n.HasGPS {
			lat, lon := n.Lat, n.Lon
			known[i].Lat, known[i].Lon = &lat, &lon
		}
	}
	return neighbors.NewDirectory(known, slices.Sorted(maps.Keys(nonRelay)))
}

// resolveWithContext names the node a hop stands for, using the neighbor graph
// and the nodes around the hop (the originator, the observer, the previous hop).
// It returns the node, how it was chosen and the score of that choice. graph may
// be nil, which leaves the affinity tier out.
func (pm *prefixMap) resolveWithContext(hop string, contextPubkeys []string, graph *neighbors.Graph) (*nodeInfo, string, float64) {
	choice := neighbors.NewResolver(pm.directory, graph).Among(pm.candidateKeys(hop), contextPubkeys, neighbors.AllTiers, time.Now())
	if !choice.Found() {
		return nil, string(choice.Method), 0
	}
	return pm.relays[choice.Node], string(choice.Method), choice.Score
}

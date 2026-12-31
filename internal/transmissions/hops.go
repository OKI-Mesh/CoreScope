package transmissions

import (
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

// HopAttributor decides whether a path hop is a given node without the
// resolver's tiebreaks (geography, GPS, advert count, pubkey order), which always
// name a winner among colliding prefixes. Candidates are the directory's relays
// for the prefix; adjacency is the neighbor graph, which is built from the stored
// neighbor links. Its caches live as long as the value, so make one per request.
type HopAttributor struct {
	directory *neighbors.Directory
	graph     *neighbors.Graph
	cands     map[string][]string
	adj       map[string]map[string]struct{}
	seen      []string
}

// NewHopAttributor returns an attributor over directory and graph. graph may be
// nil, which leaves a prefix with several candidates unresolved.
func NewHopAttributor(directory *neighbors.Directory, graph *neighbors.Graph) *HopAttributor {
	return &HopAttributor{directory: directory, graph: graph, cands: map[string][]string{}, adj: map[string]map[string]struct{}{}}
}

// Candidates returns the lowercase pubkeys of the relays a hop could be. The cache
// is keyed by the hop as given, so wire-case hops are looked up without lowercasing
// a copy.
func (a *HopAttributor) Candidates(hop string) []string {
	c, ok := a.cands[hop]
	if !ok {
		if a.directory != nil {
			for _, key := range a.directory.Candidates(hop) {
				c = append(c, strings.ToLower(key))
			}
		}
		a.cands[hop] = c
	}
	return c
}

func (a *HopAttributor) adjacent(anchor, pk string) bool {
	neighborsOf, ok := a.adj[anchor]
	if !ok {
		neighborsOf = map[string]struct{}{}
		if a.graph != nil {
			for _, e := range a.graph.Neighbors(anchor) {
				if other := e.Other(anchor); !e.Ambiguous && other != "" {
					neighborsOf[other] = struct{}{}
				}
			}
		}
		a.adj[anchor] = neighborsOf
	}
	_, ok = neighborsOf[pk]
	return ok
}

func (a *HopAttributor) onPath(pk string) bool {
	for _, s := range a.seen {
		if s == pk {
			return true
		}
	}
	return false
}

// StrictHopAt resolves the hop at index idx of the stored path the way the
// ingestor does: walking from hop 0, a hop with one candidate resolves to it, a
// hop with several resolves only when exactly one of them is a graph neighbor of
// the previous resolved hop (the originator for hop 0), and nodes already on the
// path are excluded. An unresolved hop breaks the chain for the next one.
//
// ok is false when the path has no hop idx or that hop is not prefix. Otherwise pk
// is the lowercase pubkey the hop resolves to, or "" when it does not resolve, and
// end is the offset in the path after hop idx.
func (a *HopAttributor) StrictHopAt(path string, idx int, prefix, origin string) (pk string, end int, ok bool) {
	anchor := origin
	a.seen = a.seen[:0]
	if anchor != "" {
		a.seen = append(a.seen, anchor)
	}
	pos := 0
	for i := 0; i <= idx; i++ {
		hop, next, found := packetpath.NextHop(path, pos)
		if !found || (i == idx && !strings.EqualFold(hop, prefix)) {
			return "", 0, false
		}
		pos = next
		cands := a.Candidates(hop)
		match, survivors := "", 0
		switch {
		case len(cands) == 1:
			if c := cands[0]; !a.onPath(c) {
				match, survivors = c, 1
			}
		case len(cands) > 1 && anchor != "" && a.graph != nil:
			for _, c := range cands {
				if !a.onPath(c) && a.adjacent(anchor, c) {
					match = c
					survivors++
				}
			}
		}
		if survivors != 1 {
			match = ""
		}
		if i == idx {
			return match, pos, true
		}
		anchor = match
		if match != "" {
			a.seen = append(a.seen, match)
		}
	}
	return "", 0, false
}

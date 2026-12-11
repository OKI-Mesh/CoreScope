package neighbors

import (
	"slices"
	"strings"
)

// Candidate is a node an ambiguous or settled edge could name, with how much of
// the known node's neighborhood it shares.
type Candidate struct {
	Node          string
	Transmissions int64
	Jaccard       float64
}

// Decision is how the graph treated an edge whose far end arrived as a prefix:
// the candidates, ranked by overlap with the known node's neighbors, and the node
// chosen when the edge was settled.
type Decision struct {
	Prefix string
	// Known is the node at the end of the edge that arrived as a key.
	Known string
	// Chosen is the node the edge was settled to, empty while it is ambiguous.
	Chosen     string
	Candidates []Candidate
	// Ratio is how many times better the best candidate overlaps than the runner
	// up, Unbounded when the runner up shares nothing.
	Ratio float64
	// Transmissions is how often the edge was seen.
	Transmissions int64
}

// Unbounded stands for an infinite ratio, which JSON cannot carry.
const Unbounded = 999.0

// Settled reports whether the edge was settled to one node.
func (d Decision) Settled() bool { return d.Chosen != "" }

// Decisions lists, in edge order, every edge that was ambiguous when the links
// came in: those the graph settled and those it left open. Candidates are ranked
// by Jaccard overlap with the known node's settled neighbors, best first.
func (g *Graph) Decisions() []Decision {
	neighbors := g.resolvedNeighbors()
	var out []Decision
	for _, e := range g.Edges() {
		var considered []string
		d := Decision{Prefix: e.Prefix, Transmissions: e.Transmissions}
		switch {
		case e.Resolved && len(e.Considered) > 0:
			d.Known, d.Chosen = e.Anchor, e.Other(e.Anchor)
			considered = e.Considered
		case e.Ambiguous && len(e.Candidates) > 1:
			d.Known = e.A
			considered = e.Candidates
		default:
			continue
		}
		if d.Chosen != "" && !slices.Contains(considered, d.Chosen) {
			considered = append([]string{d.Chosen}, considered...)
		}
		for _, node := range considered {
			d.Candidates = append(d.Candidates, Candidate{
				Node:          node,
				Transmissions: e.Transmissions,
				Jaccard:       jaccard(neighbors[d.Known], neighbors[node]),
			})
		}
		slices.SortStableFunc(d.Candidates, func(x, y Candidate) int {
			switch {
			case x.Jaccard > y.Jaccard:
				return -1
			case x.Jaccard < y.Jaccard:
				return 1
			}
			return strings.Compare(x.Node, y.Node)
		})
		switch {
		case len(d.Candidates) > 1 && d.Candidates[1].Jaccard > 0:
			d.Ratio = d.Candidates[0].Jaccard / d.Candidates[1].Jaccard
		case len(d.Candidates) > 0 && d.Candidates[0].Jaccard > 0 && d.Chosen != "":
			d.Ratio = Unbounded
		}
		out = append(out, d)
	}
	return out
}

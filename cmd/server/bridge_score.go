// Package main: bridge axis of repeater usefulness score (issue #672,
// axis 2 of 4). The "Bridge" signal is the betweenness centrality of a
// node in the (undirected, weighted) neighbor graph: a high value means
// the node lies on many shortest paths between other pairs and is hence
// structurally important — removing it would force traffic around or
// fragment the mesh.
//
// Algorithm: Brandes' algorithm (1) with Dijkstra for weighted
// shortest paths. Complexity O(V · (E + V log V)). We accumulate raw
// betweenness across all sources, halve (an undirected pair is counted
// from each endpoint once), then normalize by the max observed value so
// the per-node score is in [0, 1].
//
// Implementation: the graph is converted once into the integer-indexed
// CSR form in graph_weighted.go (indexedDistanceGraph), and the per-source
// state (distance, path count, dependency, predecessor lists, heap) lives
// in slices that are allocated once and reset only for the nodes a source
// actually reached. The earlier version keyed every one of those by pubkey
// string and rebuilt four maps per source vertex; on a production-size
// graph (thousands of nodes, tens of thousands of edges) that cost minutes
// of CPU and GC, enough to hold up server startup. The scores are the same.
// Neighbors are visited in index order, so the result is also deterministic
// from run to run, which the map-ranging version was not at the last bit.
//
// Edge weight follows the convention established by #1235: the
// affinity score (count + recency decay) is multiplied by the
// observer-diversity confidence — stronger, more corroborated
// neighborships are preferred when there is a choice of paths.
// Geo-rejected edges are already excluded from the input graph at
// build time (#1230) so we don't have to re-filter here.
//
// For Dijkstra we need a DISTANCE (lower = better) not an affinity
// (higher = better): cost = 1/weight. That conversion (plus the
// epsilon/non-finite-weight filtering and self-loop/dedup handling) lives
// in the shared weightedDistanceAdjacency helper (graph_weighted.go), used by
// both this axis and Coverage so they see byte-identical graph structure.
//
// (1) Brandes, "A Faster Algorithm for Betweenness Centrality" (2001).
package main

import (
	"math"
)

// BridgeEdge is the algorithm-facing edge tuple consumed by
// ComputeBridgeScores. Endpoints A and B are pubkeys (case preserved
// by caller; we lowercase internally for stable keying). Weight is
// the affinity (higher = stronger connection). Edges with zero or
// negative weight are skipped — they would break Dijkstra's
// relaxation invariant.
type BridgeEdge struct {
	A, B   string
	Weight float64
}

// bridgeMinWeightEpsilon is the floor applied to weights before we
// invert them into Dijkstra distances. 1e-9 is small enough that any
// real weight (Score in [0,1] times Confidence in [0,1]) dominates,
// but large enough to avoid Inf when weight is exactly zero.
const bridgeMinWeightEpsilon = 1e-9

// bridgeTieTolerance is the distance difference under which two shortest
// paths count as equal (their path counts add up).
const bridgeTieTolerance = 1e-12

// ComputeBridgeScores returns a map pubkey → bridge score in [0, 1]
// computed via Brandes' weighted betweenness centrality on the
// undirected graph defined by `edges`. Returned map is keyed by the
// lowercase pubkey form (matching the byPathHop / persisted-edge
// convention). Nodes appearing in the graph but with zero betweenness
// are still present in the map with value 0.0.
//
// Self-loops (A == B) and edges with weight < epsilon are silently
// skipped. Duplicate edges between the same pair keep the cheapest
// (= the highest-weight) version — consistent with shortest-path
// semantics.
//
// Pure (no global state, no locks); safe to call concurrently.
// Cost: O(V · (E + V log V)).
func ComputeBridgeScores(edges []BridgeEdge) map[string]float64 {
	g := newIndexedDistanceGraph(edges)
	n := len(g.names)
	if n == 0 {
		return map[string]float64{}
	}

	bc := g.betweenness()

	// Undirected graphs double-count each (s,t) pair, so halve.
	for i := range bc {
		bc[i] /= 2.0
	}

	// Normalize by max so scores live in [0, 1]. If max is 0
	// (clique or single edge) we leave everything at zero.
	maxBC := 0.0
	for _, v := range bc {
		if v > maxBC {
			maxBC = v
		}
	}
	if maxBC > 0 {
		for i := range bc {
			bc[i] /= maxBC
		}
	}

	scores := make(map[string]float64, n)
	for i, name := range g.names {
		scores[name] = bc[i]
	}
	return scores
}

// betweenness returns the raw (not halved, not normalized) Brandes
// dependency sum of every node, indexed like g.names.
func (g indexedDistanceGraph) betweenness() []float64 {
	n := len(g.names)
	bc := make([]float64, n)

	dist := make([]float64, n)
	sigma := make([]float64, n)
	delta := make([]float64, n)
	visited := make([]bool, n)
	preds := make([][]int32, n)
	stack := make([]int32, 0, n)
	heap := make(bridgeHeap, 0, 64)
	for i := range dist {
		dist[i] = math.Inf(1)
	}

	for s := int32(0); s < int32(n); s++ {
		dist[s] = 0
		sigma[s] = 1
		heap = heap[:0]
		heap.push(bridgeHeapItem{node: s, dist: 0})
		stack = stack[:0]

		// Single-source shortest paths (Dijkstra with lazy deletion).
		for len(heap) > 0 {
			v := heap.pop().node
			if visited[v] {
				continue
			}
			visited[v] = true
			stack = append(stack, v)

			for k := g.offsets[v]; k < g.offsets[v+1]; k++ {
				w := g.neighbors[k]
				alt := dist[v] + g.dist[k]
				if alt < dist[w]-bridgeTieTolerance {
					dist[w] = alt
					sigma[w] = sigma[v]
					preds[w] = append(preds[w][:0], v)
					heap.push(bridgeHeapItem{node: w, dist: alt})
				} else if math.Abs(alt-dist[w]) <= bridgeTieTolerance {
					sigma[w] += sigma[v]
					preds[w] = append(preds[w], v)
				}
			}
		}

		// Back-propagation: walk the stack in reverse order.
		for i := len(stack) - 1; i >= 0; i-- {
			w := stack[i]
			if sigma[w] != 0 {
				for _, v := range preds[w] {
					delta[v] += (sigma[v] / sigma[w]) * (1.0 + delta[w])
				}
			}
			if w != s {
				bc[w] += delta[w]
			}
		}

		// Reset only what this source touched. Every node that received a
		// distance was pushed and later popped, so the stack covers them all.
		for _, v := range stack {
			dist[v] = math.Inf(1)
			sigma[v] = 0
			delta[v] = 0
			visited[v] = false
			preds[v] = preds[v][:0]
		}
	}
	return bc
}

// ─── min-heap for Dijkstra ─────────────────────────────────────────────────────

// bridgeHeapItem is a queue entry: a node index and the tentative distance it
// was pushed with. A node can sit in the heap several times (lazy deletion);
// the first pop is the shortest and later ones are skipped.
type bridgeHeapItem struct {
	node int32
	dist float64
}

// bridgeHeap is a binary min-heap ordered by dist. It is typed and does not
// go through container/heap, which would box every item into an interface.
type bridgeHeap []bridgeHeapItem

func (h *bridgeHeap) push(it bridgeHeapItem) {
	*h = append(*h, it)
	s := *h
	i := len(s) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if s[parent].dist <= s[i].dist {
			break
		}
		s[parent], s[i] = s[i], s[parent]
		i = parent
	}
}

func (h *bridgeHeap) pop() bridgeHeapItem {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s = s[:last]
	i := 0
	for {
		left := 2*i + 1
		if left >= len(s) {
			break
		}
		smallest := left
		if right := left + 1; right < len(s) && s[right].dist < s[left].dist {
			smallest = right
		}
		if s[i].dist <= s[smallest].dist {
			break
		}
		s[i], s[smallest] = s[smallest], s[i]
		i = smallest
	}
	*h = s
	return top
}

// ─── string-keyed min-heap, used by dijkstraFrom (Coverage axis) ───────────────

type bridgePQItem struct {
	node string
	dist float64
}

type bridgePQ []bridgePQItem

func (h bridgePQ) Len() int            { return len(h) }
func (h bridgePQ) Less(i, j int) bool  { return h[i].dist < h[j].dist }
func (h bridgePQ) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *bridgePQ) Push(x interface{}) { *h = append(*h, x.(bridgePQItem)) }
func (h *bridgePQ) Pop() interface{} {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

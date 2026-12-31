// Package main: shared weighted-graph primitives for the structural
// usefulness axes (issue #672). The Bridge (betweenness) and Coverage
// (harmonic reach) axes operate on the same undirected, affinity-weighted
// neighbor graph and previously each built the distance adjacency by hand —
// a line-for-line duplicate (#1762 review). These helpers are the single
// source of truth for that construction. Within a single recomputeUsefulnessAxes
// call the Bridge and Coverage axes are fed from the SAME bridgeEdgesFromGraph
// snapshot, so they see byte-identical structure there. This does NOT extend
// across recomputers: the bridge recomputer and the usefulness-axes recomputer
// run on independent cadences and take their own graph snapshots, so the bridge
// map surfaced by handleNodes need not match the Coverage axis's snapshot.
package main

import (
	"container/heap"
	"math"
	"sort"
	"strings"
)

// weightedDistanceAdjacency builds the symmetric distance adjacency from a
// weighted edge list: cost = 1/weight (lower distance = stronger affinity),
// keeping the cheapest edge per pair. Self-loops and edges with a non-finite
// weight (NaN/±Inf) or weight < bridgeMinWeightEpsilon are skipped — they
// would break Dijkstra's relaxation invariant. Note `w < epsilon` is false
// for NaN, so NaN must be rejected explicitly; otherwise 1/NaN = NaN would
// poison every reach computation downstream (#1762 review). Keys are the
// lowercased pubkey form.
func weightedDistanceAdjacency(edges []BridgeEdge) map[string]map[string]float64 {
	adj := make(map[string]map[string]float64)
	addOrMerge := func(a, b string, dist float64) {
		m, ok := adj[a]
		if !ok {
			m = make(map[string]float64)
			adj[a] = m
		}
		if existing, has := m[b]; !has || dist < existing {
			m[b] = dist
		}
	}
	for _, e := range edges {
		a := strings.ToLower(strings.TrimSpace(e.A))
		b := strings.ToLower(strings.TrimSpace(e.B))
		if a == "" || b == "" || a == b {
			continue
		}
		w := e.Weight
		if math.IsNaN(w) || math.IsInf(w, 0) || w < bridgeMinWeightEpsilon {
			continue
		}
		dist := 1.0 / w
		addOrMerge(a, b, dist)
		addOrMerge(b, a, dist)
	}
	return adj
}

// dijkstraFrom returns the shortest-path distance from src to every reachable
// node over the distance adjacency (unreachable nodes are absent). Reuses the
// bridgePQ min-heap. Used by the Coverage axis; the Bridge axis runs its own
// Brandes-coupled SSSP that additionally tracks predecessors and path counts.
func dijkstraFrom(adj map[string]map[string]float64, src string) map[string]float64 {
	dist := map[string]float64{src: 0}
	pq := &bridgePQ{}
	heap.Init(pq)
	heap.Push(pq, bridgePQItem{node: src, dist: 0})

	visited := make(map[string]bool)
	for pq.Len() > 0 {
		top := heap.Pop(pq).(bridgePQItem)
		v := top.node
		if visited[v] {
			continue
		}
		visited[v] = true
		for w, edgeDist := range adj[v] {
			alt := top.dist + edgeDist
			if cur, ok := dist[w]; !ok || alt < cur {
				dist[w] = alt
				heap.Push(pq, bridgePQItem{node: w, dist: alt})
			}
		}
	}
	return dist
}

// indexedDistanceGraph is the weightedDistanceAdjacency graph in
// compressed-sparse-row form: nodes are numbered 0..n-1 in name order, and
// the neighbors of node i are neighbors[offsets[i]:offsets[i+1]] (sorted by
// index) with the matching edge distances in dist. Algorithms that run one
// shortest-path search per node (Brandes) use it so their inner loops index
// slices instead of hashing pubkey strings.
type indexedDistanceGraph struct {
	names     []string
	offsets   []int32
	neighbors []int32
	dist      []float64
}

// newIndexedDistanceGraph builds the indexed form from the same
// weightedDistanceAdjacency the other structural axes use, so the structure
// (lowercasing, self-loop and non-finite-weight filtering, cheapest edge per
// pair) is identical by construction. Node order and neighbor order are
// sorted, which makes every algorithm over it deterministic.
func newIndexedDistanceGraph(edges []BridgeEdge) indexedDistanceGraph {
	adj := weightedDistanceAdjacency(edges)

	names := make([]string, 0, len(adj))
	for name := range adj {
		names = append(names, name)
	}
	sort.Strings(names)

	index := make(map[string]int32, len(names))
	for i, name := range names {
		index[name] = int32(i)
	}

	total := 0
	for _, nbrs := range adj {
		total += len(nbrs)
	}

	g := indexedDistanceGraph{
		names:     names,
		offsets:   make([]int32, len(names)+1),
		neighbors: make([]int32, 0, total),
		dist:      make([]float64, 0, total),
	}
	for i, name := range names {
		g.offsets[i] = int32(len(g.neighbors))
		start := len(g.neighbors)
		for nbr := range adj[name] {
			g.neighbors = append(g.neighbors, index[nbr])
		}
		row := g.neighbors[start:]
		sort.Slice(row, func(a, b int) bool { return row[a] < row[b] })
		for _, j := range row {
			g.dist = append(g.dist, adj[name][names[j]])
		}
	}
	g.offsets[len(names)] = int32(len(g.neighbors))
	return g
}

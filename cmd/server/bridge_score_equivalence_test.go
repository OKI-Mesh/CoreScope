package main

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

// referenceBridgeScores is the map-keyed Brandes implementation that
// ComputeBridgeScores replaced, kept verbatim as the oracle for the
// integer-indexed version. It is the straightforward reading of the
// algorithm, which is why it is the thing to compare against.
func referenceBridgeScores(edges []BridgeEdge) map[string]float64 {
	adj := weightedDistanceAdjacency(edges)
	if len(adj) == 0 {
		return map[string]float64{}
	}

	nodes := make([]string, 0, len(adj))
	for n := range adj {
		nodes = append(nodes, n)
	}

	bc := make(map[string]float64, len(nodes))
	for _, n := range nodes {
		bc[n] = 0
	}

	for _, s := range nodes {
		stack := make([]string, 0, len(nodes))
		pred := make(map[string][]string, len(nodes))
		sigma := make(map[string]float64, len(nodes))
		dist := make(map[string]float64, len(nodes))
		for _, n := range nodes {
			sigma[n] = 0
			dist[n] = math.Inf(1)
		}
		sigma[s] = 1
		dist[s] = 0

		pq := &bridgePQ{}
		heap.Init(pq)
		heap.Push(pq, bridgePQItem{node: s, dist: 0})

		visited := make(map[string]bool, len(nodes))
		for pq.Len() > 0 {
			top := heap.Pop(pq).(bridgePQItem)
			v := top.node
			if visited[v] {
				continue
			}
			visited[v] = true
			stack = append(stack, v)

			for w, edgeDist := range adj[v] {
				alt := dist[v] + edgeDist
				if alt < dist[w]-1e-12 {
					dist[w] = alt
					sigma[w] = sigma[v]
					pred[w] = append(pred[w][:0], v)
					heap.Push(pq, bridgePQItem{node: w, dist: alt})
				} else if math.Abs(alt-dist[w]) <= 1e-12 {
					sigma[w] += sigma[v]
					pred[w] = append(pred[w], v)
				}
			}
		}

		delta := make(map[string]float64, len(nodes))
		for i := len(stack) - 1; i >= 0; i-- {
			w := stack[i]
			for _, v := range pred[w] {
				if sigma[w] == 0 {
					continue
				}
				delta[v] += (sigma[v] / sigma[w]) * (1.0 + delta[w])
			}
			if w != s {
				bc[w] += delta[w]
			}
		}
	}

	for k := range bc {
		bc[k] /= 2.0
	}
	maxBC := 0.0
	for _, v := range bc {
		if v > maxBC {
			maxBC = v
		}
	}
	if maxBC > 0 {
		for k, v := range bc {
			bc[k] = v / maxBC
		}
	}
	return bc
}

// randomBridgeEdges builds a random edge list that exercises the cases the
// adjacency helper has to normalise: duplicate and reversed edges, mixed-case
// and padded keys, self-loops, and weights that are zero, negative, NaN or
// infinite. tieWeights draws from a small set of powers of two so many
// shortest paths tie exactly; otherwise weights are uniform in (0, 1].
func randomBridgeEdges(rng *rand.Rand, nodeCount, edgeCount int, tieWeights bool) []BridgeEdge {
	name := func(i int) string {
		key := fmt.Sprintf("%08x", i*2654435761%4294967291)
		switch rng.Intn(4) {
		case 0:
			return strings.ToUpper(key)
		case 1:
			return " " + key + " "
		default:
			return key
		}
	}
	tie := []float64{0.25, 0.5, 1, 2, 4}
	edges := make([]BridgeEdge, 0, edgeCount)
	for i := 0; i < edgeCount; i++ {
		a := rng.Intn(nodeCount)
		b := rng.Intn(nodeCount)
		var w float64
		switch roll := rng.Intn(40); {
		case roll == 0:
			w = 0
		case roll == 1:
			w = -1
		case roll == 2:
			w = math.NaN()
		case roll == 3:
			w = math.Inf(1)
		case tieWeights:
			w = tie[rng.Intn(len(tie))]
		default:
			w = rng.Float64()
			if w == 0 {
				w = 1
			}
		}
		edges = append(edges, BridgeEdge{A: name(a), B: name(b), Weight: w})
	}
	return edges
}

func assertScoresEqual(t *testing.T, label string, want, got map[string]float64) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: %d nodes in reference, %d in result", label, len(want), len(got))
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok {
			t.Fatalf("%s: node %q missing from result", label, k)
		}
		if math.Abs(w-g) > 1e-9 {
			t.Fatalf("%s: node %q reference %.15f, result %.15f", label, k, w, g)
		}
	}
}

// TestComputeBridgeScores_MatchesReference compares every node's score with
// the map-keyed oracle over many random graphs, with exact ties and with
// continuous weights.
func TestComputeBridgeScores_MatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(672))
	for i := 0; i < 400; i++ {
		nodeCount := 1 + rng.Intn(40)
		edgeCount := rng.Intn(nodeCount*4 + 1)
		tieWeights := i%2 == 0
		edges := randomBridgeEdges(rng, nodeCount, edgeCount, tieWeights)
		label := fmt.Sprintf("graph %d (nodes=%d edges=%d ties=%v)", i, nodeCount, edgeCount, tieWeights)
		assertScoresEqual(t, label, referenceBridgeScores(edges), ComputeBridgeScores(edges))
	}
}

// TestComputeBridgeScores_MatchesReferenceLarger runs the same comparison on
// graphs big enough to have long chains, hubs and several components.
func TestComputeBridgeScores_MatchesReferenceLarger(t *testing.T) {
	rng := rand.New(rand.NewSource(1762))
	for i := 0; i < 4; i++ {
		edges := randomBridgeEdges(rng, 300, 900, i%2 == 0)
		label := fmt.Sprintf("larger graph %d", i)
		assertScoresEqual(t, label, referenceBridgeScores(edges), ComputeBridgeScores(edges))
	}
}

// TestComputeBridgeScores_Deterministic asserts the result is identical, bit
// for bit, between runs on the same input.
func TestComputeBridgeScores_Deterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	edges := randomBridgeEdges(rng, 200, 700, true)
	first := ComputeBridgeScores(edges)
	for i := 0; i < 5; i++ {
		if again := ComputeBridgeScores(edges); !reflect.DeepEqual(first, again) {
			t.Fatalf("run %d produced a different result from the first run", i+1)
		}
	}
}

// TestIndexedDistanceGraph_MatchesAdjacency asserts the indexed form holds the
// same nodes, neighbors and distances as weightedDistanceAdjacency, with
// sorted node and neighbor order.
func TestIndexedDistanceGraph_MatchesAdjacency(t *testing.T) {
	rng := rand.New(rand.NewSource(1235))
	edges := randomBridgeEdges(rng, 60, 200, false)
	adj := weightedDistanceAdjacency(edges)
	g := newIndexedDistanceGraph(edges)

	if len(g.names) != len(adj) {
		t.Fatalf("indexed graph has %d nodes, adjacency has %d", len(g.names), len(adj))
	}
	for i := 1; i < len(g.names); i++ {
		if g.names[i-1] >= g.names[i] {
			t.Fatalf("node names are not strictly sorted at %d: %q, %q", i, g.names[i-1], g.names[i])
		}
	}
	for i, name := range g.names {
		start, end := g.offsets[i], g.offsets[i+1]
		if int(end-start) != len(adj[name]) {
			t.Fatalf("node %q has %d neighbors, adjacency has %d", name, end-start, len(adj[name]))
		}
		for k := start; k < end; k++ {
			if k > start && g.neighbors[k-1] >= g.neighbors[k] {
				t.Fatalf("node %q neighbors are not strictly sorted", name)
			}
			nbr := g.names[g.neighbors[k]]
			if want, ok := adj[name][nbr]; !ok || want != g.dist[k] {
				t.Fatalf("node %q neighbor %q: distance %v, adjacency %v (present=%v)", name, nbr, g.dist[k], want, ok)
			}
		}
	}
}

// BenchmarkComputeBridgeScores measures the indexed implementation on a graph
// with the order of magnitude of a production mesh.
func BenchmarkComputeBridgeScores(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	edges := randomBridgeEdges(rng, 1500, 12000, false)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ComputeBridgeScores(edges)
	}
}

// BenchmarkReferenceBridgeScores measures the map-keyed oracle on the same
// graph, for comparison.
func BenchmarkReferenceBridgeScores(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	edges := randomBridgeEdges(rng, 1500, 12000, false)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		referenceBridgeScores(edges)
	}
}

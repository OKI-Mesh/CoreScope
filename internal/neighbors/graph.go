package neighbors

import (
	"fmt"
	"log"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

const (
	// SaturationCount is the number of transmissions after which an edge's count
	// contributes its full weight to the score.
	SaturationCount = 100
	// HalfLife is how long it takes an edge's score to halve.
	HalfLife = 168 * time.Hour
	// ConfidenceRatio is how many times better the best candidate must be than
	// the second best before it is picked.
	ConfidenceRatio = 3.0
	// MinTransmissions is the fewest transmissions an edge needs before it may
	// settle an ambiguous hop.
	MinTransmissions = 3
	// TransmissionSaturation is the number of distinct transmissions at which an
	// edge earns full confidence; fewer earn a proportional share.
	TransmissionSaturation = 3.0
	// DefaultMaxEdgeKm is the longest distance between two nodes with a known
	// position that an edge may span. 500 km is comfortably above any plausible
	// terrestrial LoRa hop, satellite relays included.
	DefaultMaxEdgeKm = 500.0

	prefixPlaceholder = "prefix:"
)

var affinityLambda = math.Ln2 / HalfLife.Hours()

// Edge is a weighted, undirected neighbor relationship. Both of its directions
// are kept, and an edge whose far end could be any of several nodes is Ambiguous
// and carries them as Candidates.
type Edge struct {
	// A and B are lowercase public keys with A before B. B is empty when the
	// edge is ambiguous or names no node.
	A, B string
	// Prefix is the hop prefix that established the edge, empty for zero-hop
	// links, which name both ends by key.
	Prefix        string
	Transmissions int64
	Observations  int64
	// AToB counts the transmissions A sent that B heard, BToA the reverse.
	AToB, BToA int64
	FirstSeen  time.Time
	LastSeen   time.Time
	SNR        Signal
	Ambiguous  bool
	Candidates []string
	// Resolved is set when the edge was ambiguous and the graph settled it.
	Resolved bool
	// Considered lists the candidates a settled edge was chosen from, and Anchor
	// the end that arrived as a key. Both are empty for an edge that was never
	// ambiguous.
	Considered []string
	Anchor     string
	// Observers are the keys of the observers that reported the edge, sorted.
	Observers []string
	// CountsByMode tallies transmissions by the hop size in bytes, 1 to 3, with
	// bucket 0 for links that name both ends by key. The values add up to
	// Transmissions. A 1-byte prefix collides about 8-way across a typical mesh
	// and a 3-byte one hardly at all, so a reader can weigh the evidence.
	CountsByMode map[int]int64
}

// Score is the affinity of the edge at now: how often it was seen, decayed by
// how long ago it was last seen.
func (e *Edge) Score(now time.Time) float64 {
	countFactor := math.Min(1.0, float64(e.Transmissions)/SaturationCount)
	hours := max(now.Sub(e.LastSeen).Hours(), 0)
	return countFactor * math.Exp(-affinityLambda*hours)
}

// Confidence is a multiplier in (0, 1] for how many independent transmissions
// back the edge: transmissions over TransmissionSaturation, at most 1.
func (e *Edge) Confidence() float64 {
	return min(1.0, max(1.0, float64(e.Transmissions))/TransmissionSaturation)
}

// AvgSNR is the mean SNR of the links that measured one, or 0.
func (e *Edge) AvgSNR() float64 { return e.SNR.Mean() }

// Other is the node at the far end from key, or "" when key is not on the edge.
func (e *Edge) Other(key string) string {
	switch key {
	case e.A:
		return e.B
	case e.B:
		return e.A
	}
	return ""
}

func (e *Edge) known() string {
	if strings.HasPrefix(e.A, prefixPlaceholder) {
		return e.B
	}
	return e.A
}

func (e *Edge) add(l Link) {
	e.Transmissions += l.Transmissions
	e.Observations += l.Observations
	if e.FirstSeen.IsZero() || l.FirstSeen.Before(e.FirstSeen) {
		e.FirstSeen = l.FirstSeen
	}
	if l.LastSeen.After(e.LastSeen) {
		e.LastSeen = l.LastSeen
	}
	e.SNR = e.SNR.Merge(l.SNR)
	e.Observers = unionKeys(e.Observers, l.Observers)
	e.CountsByMode[modeOf(l)] += l.Transmissions
}

func (e *Edge) merge(o *Edge) {
	e.Transmissions += o.Transmissions
	e.Observations += o.Observations
	e.AToB += o.AToB
	e.BToA += o.BToA
	if o.FirstSeen.Before(e.FirstSeen) {
		e.FirstSeen = o.FirstSeen
	}
	if o.LastSeen.After(e.LastSeen) {
		e.LastSeen = o.LastSeen
	}
	e.SNR = e.SNR.Merge(o.SNR)
	e.Observers = unionKeys(e.Observers, o.Observers)
	for mode, n := range o.CountsByMode {
		e.CountsByMode[mode] += n
	}
	e.Resolved = e.Resolved || o.Resolved
	if len(e.Considered) == 0 {
		e.Considered, e.Anchor = o.Considered, o.Anchor
	}
}

// modeOf is the hop size of the link in bytes when firmware allows it (1 to 3),
// otherwise 0.
func modeOf(l Link) int {
	prefix := l.SenderPrefix
	if prefix == "" {
		prefix = l.ReceiverPrefix
	}
	if n := len(prefix) / 2; n >= 1 && n <= 3 {
		return n
	}
	return 0
}

type edgeKey struct{ a, b string }

func makeEdgeKey(a, b string) edgeKey {
	if a > b {
		a, b = b, a
	}
	return edgeKey{a, b}
}

// Options tunes how a Graph is built.
type Options struct {
	// MaxEdgeKm drops edges between two nodes that both have a position and are
	// further apart than this. 0 or less keeps every edge.
	MaxEdgeKm float64
	// PathTrust sets how many bytes a hop needs before it counts as evidence. Nil
	// accepts every length.
	PathTrust *packetpath.TrustConfig
	// Log, when set, receives each disambiguation decision.
	Log func(prefix, message string)
}

// Graph is the neighbor graph of a window of links. It is built whole by NewGraph
// and never changed afterwards, so any number of readers may use it at once.
type Graph struct {
	edges          map[edgeKey]*Edge
	byNode         map[string][]*Edge
	directory      *Directory
	options        Options
	builtAt        time.Time
	rejectedGeoFar uint64
}

// NewGraph builds the graph of links as of now. Links that name both ends become
// edges; a link with one end open becomes an ambiguous edge that the graph tries to
// settle from the rest of the graph; a link with both ends open is narrowed to the
// candidates that the settled edges already connect. The directory supplies the
// positions for the distance filter and decides which nodes can be hops.
func NewGraph(links []Link, directory *Directory, now time.Time, options Options) *Graph {
	g := &Graph{
		edges:     make(map[edgeKey]*Edge),
		byNode:    make(map[string][]*Edge),
		directory: directory,
		options:   options,
		builtAt:   now,
	}
	var pairs []Link
	for _, l := range links {
		if !g.trusted(l) {
			continue
		}
		switch {
		case l.Sender != "" && l.Receiver != "":
			g.addResolved(l.Sender, l.Receiver, l)
		case l.Sender != "":
			g.addOpen(l.Sender, l.ReceiverPrefix, l.ReceiverCandidates, l, true)
		case l.Receiver != "":
			g.addOpen(l.Receiver, l.SenderPrefix, l.SenderCandidates, l, false)
		default:
			pairs = append(pairs, l)
		}
	}
	g.narrowPairs(pairs)
	g.settleWithContext(now)
	g.disambiguate()
	return g
}

// Neighbors lists the edges of a node. The edges belong to the graph and must not
// be changed.
func (g *Graph) Neighbors(key string) []*Edge {
	return g.byNode[strings.ToLower(key)]
}

// Edges lists every edge, ordered by node keys, then prefix. The edges belong to
// the graph and must not be changed.
func (g *Graph) Edges() []*Edge {
	out := make([]*Edge, 0, len(g.edges))
	for _, e := range g.edges {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b *Edge) int {
		if c := strings.Compare(a.A, b.A); c != 0 {
			return c
		}
		if c := strings.Compare(a.B, b.B); c != 0 {
			return c
		}
		return strings.Compare(a.Prefix, b.Prefix)
	})
	return out
}

// BuiltAt is the time the graph was built for.
func (g *Graph) BuiltAt() time.Time { return g.builtAt }

// RejectedGeoFar counts the links dropped for spanning more than MaxEdgeKm.
func (g *Graph) RejectedGeoFar() uint64 { return g.rejectedGeoFar }

// trusted reports whether every hop prefix of the link is long enough to count
// as evidence under the trust setting.
func (g *Graph) trusted(l Link) bool {
	for _, prefix := range []string{l.SenderPrefix, l.ReceiverPrefix} {
		if prefix != "" && !packetpath.MeetsPathTrust(len(prefix)/2, g.options.PathTrust) {
			return false
		}
	}
	return true
}

func (g *Graph) tooFar(a, b string) bool {
	if g.options.MaxEdgeKm <= 0 {
		return false
	}
	pa, pb := g.directory.Position(a), g.directory.Position(b)
	if pa == nil || pb == nil {
		return false
	}
	km := pa.DistanceMeters(*pb) / 1000
	if km <= g.options.MaxEdgeKm {
		return false
	}
	log.Printf("[neighbor-graph] reject geo-far edge %s↔%s distance=%.0fkm threshold=%.0fkm",
		shortKey(a), shortKey(b), km, g.options.MaxEdgeKm)
	g.rejectedGeoFar++
	return true
}

func shortKey(key string) string {
	if len(key) <= 8 {
		return key
	}
	return key[:8]
}

func (g *Graph) newEdge(a, b string) *Edge {
	return &Edge{A: a, B: b, CountsByMode: make(map[int]int64)}
}

func (g *Graph) attach(key edgeKey, e *Edge) {
	g.edges[key] = e
	g.byNode[e.A] = append(g.byNode[e.A], e)
	if e.B != "" {
		g.byNode[e.B] = append(g.byNode[e.B], e)
	}
}

func (g *Graph) detach(key edgeKey, e *Edge) {
	delete(g.edges, key)
	for _, node := range []string{e.A, e.B} {
		if node == "" {
			continue
		}
		edges := g.byNode[node]
		if i := slices.Index(edges, e); i >= 0 {
			g.byNode[node] = slices.Delete(edges, i, i+1)
		}
	}
}

// addResolved adds a link between two known nodes, sender to receiver.
func (g *Graph) addResolved(sender, receiver string, l Link) {
	if sender == receiver || g.tooFar(sender, receiver) {
		return
	}
	key := makeEdgeKey(sender, receiver)
	e, ok := g.edges[key]
	if !ok {
		e = g.newEdge(key.a, key.b)
		e.Prefix = firstNonEmpty(l.SenderPrefix, l.ReceiverPrefix)
		g.attach(key, e)
	}
	e.add(l)
	if sender == e.A {
		e.AToB += l.Transmissions
	} else {
		e.BToA += l.Transmissions
	}
}

// addOpen adds a link whose other end could be any of candidates, or none. The
// known node is always A: the placeholder for the open end sorts after any key.
func (g *Graph) addOpen(known, prefix string, candidates []string, l Link, knownSent bool) {
	if len(candidates) == 1 {
		if candidates[0] == known {
			return
		}
		if knownSent {
			g.addResolved(known, candidates[0], l)
		} else {
			g.addResolved(candidates[0], known, l)
		}
		return
	}
	key := makeEdgeKey(known, prefixPlaceholder+prefix)
	e, ok := g.edges[key]
	if !ok {
		e = g.newEdge(known, "")
		e.Prefix = prefix
		e.Ambiguous = true
		e.Candidates = slices.Clone(candidates)
		g.attach(key, e)
	}
	e.add(l)
	if knownSent {
		e.AToB += l.Transmissions
	} else {
		e.BToA += l.Transmissions
	}
}

// narrowPairs settles links whose two ends are both open. Each candidate pair is
// checked against the edges already settled: a candidate stays only if it is
// connected to some candidate at the other end. When one candidate is left at both
// ends the link is a resolved edge, when only one end is down to one candidate it
// becomes an ambiguous edge from that node, and when an end has no connected
// candidate the link says nothing the graph can use.
func (g *Graph) narrowPairs(pairs []Link) {
	if len(pairs) == 0 {
		return
	}
	connected := g.resolvedNeighbors()
	for _, l := range pairs {
		senders := connectedTo(l.SenderCandidates, l.ReceiverCandidates, connected)
		receivers := connectedTo(l.ReceiverCandidates, l.SenderCandidates, connected)
		switch {
		case len(senders) == 0 || len(receivers) == 0:
		case len(senders) == 1 && len(receivers) == 1:
			g.addResolved(senders[0], receivers[0], l)
		case len(senders) == 1:
			g.addOpen(senders[0], l.ReceiverPrefix, receivers, l, true)
		case len(receivers) == 1:
			g.addOpen(receivers[0], l.SenderPrefix, senders, l, false)
		}
	}
}

// connectedTo keeps the candidates that have a settled edge to any of others.
func connectedTo(candidates, others []string, connected map[string]map[string]bool) []string {
	var kept []string
	for _, c := range candidates {
		for _, o := range others {
			if connected[c][o] {
				kept = append(kept, c)
				break
			}
		}
	}
	return kept
}

// resolvedNeighbors maps each node to the nodes it has a fully settled edge with.
// Only settled edges count as evidence, so an edge guessed from other guesses
// never props up another.
func (g *Graph) resolvedNeighbors() map[string]map[string]bool {
	out := make(map[string]map[string]bool)
	for _, e := range g.edges {
		if e.Ambiguous || e.B == "" {
			continue
		}
		if out[e.A] == nil {
			out[e.A] = make(map[string]bool)
		}
		if out[e.B] == nil {
			out[e.B] = make(map[string]bool)
		}
		out[e.A][e.B] = true
		out[e.B][e.A] = true
	}
	return out
}

// sortedKeys lists the edge keys in order, so decisions do not depend on map order.
func (g *Graph) sortedKeys() []edgeKey {
	keys := make([]edgeKey, 0, len(g.edges))
	for k := range g.edges {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y edgeKey) int {
		if c := strings.Compare(x.a, y.a); c != 0 {
			return c
		}
		return strings.Compare(x.b, y.b)
	})
	return keys
}

// settleWithContext tries to settle each ambiguous edge from the rest of the
// graph and the nodes' positions. It runs once the settled edges are all in, so
// the affinity and distance evidence is complete. Falling back to GPS preference or
// observation counts is not enough to settle an edge, so those results are ignored.
func (g *Graph) settleWithContext(now time.Time) {
	resolver := NewResolver(g.directory, g)
	type settlement struct {
		key  edgeKey
		node string
	}
	var settlements []settlement
	for _, key := range g.sortedKeys() {
		e := g.edges[key]
		if !e.Ambiguous || len(e.Candidates) == 0 {
			continue
		}
		known := e.known()
		choice := resolver.Among(e.Candidates, []string{known}, AllTiers, now)
		switch choice.Method {
		case MethodUnique, MethodAffinity, MethodGeo:
			if choice.Node != known {
				settlements = append(settlements, settlement{key, choice.Node})
			}
		}
	}
	for _, s := range settlements {
		if e, ok := g.edges[s.key]; ok && e.Ambiguous {
			g.settle(s.key, e, e.known(), s.node)
		}
	}
}

// settle turns an ambiguous edge into the edge between known and node, merging it
// into the edge that is already there.
func (g *Graph) settle(old edgeKey, e *Edge, known, node string) {
	g.detach(old, e)
	key := makeEdgeKey(known, node)
	e.A, e.B = key.a, key.b
	if e.A != known {
		e.AToB, e.BToA = e.BToA, e.AToB
	}
	e.Ambiguous = false
	e.Considered = e.Candidates
	e.Anchor = known
	e.Candidates = nil
	e.Resolved = true
	if existing, ok := g.edges[key]; ok {
		existing.merge(e)
		return
	}
	g.attach(key, e)
}

// disambiguate settles ambiguous edges by how much the known node's neighbors
// overlap each candidate's: when the best candidate overlaps at least
// ConfidenceRatio times more than the runner-up, and the edge has been seen
// MinTransmissions times, it is the one.
func (g *Graph) disambiguate() {
	neighbors := g.resolvedNeighbors()
	for _, key := range g.sortedKeys() {
		e, ok := g.edges[key]
		if !ok || !e.Ambiguous || len(e.Candidates) < 2 || e.Transmissions < MinTransmissions {
			continue
		}
		known := e.known()
		if known == "" {
			continue
		}
		type scored struct {
			node    string
			jaccard float64
		}
		scores := make([]scored, len(e.Candidates))
		for i, candidate := range e.Candidates {
			scores[i] = scored{candidate, jaccard(neighbors[known], neighbors[candidate])}
		}
		slices.SortStableFunc(scores, func(x, y scored) int {
			switch {
			case x.jaccard > y.jaccard:
				return -1
			case x.jaccard < y.jaccard:
				return 1
			}
			return 0
		})
		best, second := scores[0], scores[1]
		switch {
		case second.jaccard == 0 && best.jaccard > 0:
			g.logf(e.Prefix, "%s Jaccard=%.2f vs %s Jaccard=%.2f → neighbor_affinity (ratio ∞)",
				shortKey(best.node), best.jaccard, shortKey(second.node), second.jaccard)
			g.settle(key, e, known, best.node)
		case second.jaccard > 0 && best.jaccard/second.jaccard >= ConfidenceRatio:
			g.logf(e.Prefix, "%s Jaccard=%.2f vs %s Jaccard=%.2f → neighbor_affinity (ratio %.1f×)",
				shortKey(best.node), best.jaccard, shortKey(second.node), second.jaccard, best.jaccard/second.jaccard)
			g.settle(key, e, known, best.node)
		default:
			g.logf(e.Prefix, "scores too close (Jaccard %.2f vs %.2f) → ambiguous, %d candidates",
				best.jaccard, second.jaccard, len(e.Candidates))
		}
	}
}

func (g *Graph) logf(prefix, format string, args ...any) {
	if g.options.Log != nil {
		g.options.Log(prefix, fmt.Sprintf(format, args...))
	}
}

// jaccard is |a ∩ b| / |a ∪ b|, or 0 when both are empty.
func jaccard(a, b map[string]bool) float64 {
	shared := 0
	for k := range a {
		if b[k] {
			shared++
		}
	}
	union := len(a) + len(b) - shared
	if union == 0 {
		return 0
	}
	return float64(shared) / float64(union)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// unionKeys is the sorted keys of a and b, each once.
func unionKeys(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	out := slices.Concat(a, b)
	slices.Sort(out)
	return slices.Compact(out)
}

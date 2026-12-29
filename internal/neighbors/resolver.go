package neighbors

import (
	"math"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

// Tiers sets how far a Resolver goes to name a hop that several nodes could be.
type Tiers int

const (
	// AffinityOnly names the node only when the neighbor graph backs it. A hop
	// that evidence cannot settle stays unresolved, which is right for a path
	// that is stored.
	AffinityOnly Tiers = iota + 1
	// AllTiers goes on to guess from geography, GPS and activity, so a path being
	// shown always gets a best candidate.
	AllTiers
)

// Method is how a hop was resolved.
type Method string

const (
	// MethodNone: no node could be chosen.
	MethodNone Method = "no_match"
	// MethodUnique: one node starts with the prefix.
	MethodUnique Method = "unique_prefix"
	// MethodAffinity: the neighbor graph scores one candidate at least
	// ConfidenceRatio times above the rest.
	MethodAffinity Method = "neighbor_affinity"
	// MethodGeo: the candidate nearest the centroid of the context nodes that
	// have a position.
	MethodGeo Method = "geo_proximity"
	// MethodGPS: of the candidates with a position, the one advertised most.
	MethodGPS Method = "gps_preference"
	// MethodObservationCount: no candidate has a position, so the one advertised
	// most.
	MethodObservationCount Method = "observation_count_fallback"
)

// Choice is the node picked for a hop and why. Node is empty when none was.
type Choice struct {
	Node   string
	Method Method
	// Score is the affinity of the pick for MethodAffinity, 1 for MethodUnique
	// and 0 otherwise.
	Score float64
}

// Found reports whether a node was picked.
func (c Choice) Found() bool { return c.Node != "" }

// Resolver names the node a hop prefix stands for, using the directory to find
// the candidates and the graph, when there is one, to choose between them.
type Resolver struct {
	directory *Directory
	graph     *Graph
}

// NewResolver returns a resolver over directory. graph may be nil, which skips the
// affinity tier.
func NewResolver(directory *Directory, graph *Graph) *Resolver {
	return &Resolver{directory: directory, graph: graph}
}

// Resolve names the node hop stands for. context holds the nodes around the hop
// that give it away: the originator, the observer, the neighbors on the path.
func (r *Resolver) Resolve(hop string, context []string, tiers Tiers, now time.Time) Choice {
	return r.among(r.directory.Candidates(hop), context, tiers, now, nil)
}

// Unique names the node hop stands for only when exactly one node that can be a
// hop starts with it. It never weighs evidence, so the answer is never a pick
// between nodes: use it where a wrong node does harm, such as deciding which
// node was heard transmitting.
func (r *Resolver) Unique(hop string) (string, bool) {
	candidates := r.directory.Candidates(hop)
	if len(candidates) != 1 {
		return "", false
	}
	return strings.ToLower(candidates[0]), true
}

// UniquePubkeys names the nodes the hops can only be, each once and in the order
// of their first hop. A hop that several nodes could be is skipped.
func (r *Resolver) UniquePubkeys(hops []string) []string {
	pubkeys := make([]string, 0, len(hops))
	seen := make(map[string]struct{}, len(hops))
	for _, hop := range hops {
		pubkey, ok := r.Unique(hop)
		if !ok {
			continue
		}
		if _, dup := seen[pubkey]; dup {
			continue
		}
		seen[pubkey] = struct{}{}
		pubkeys = append(pubkeys, pubkey)
	}
	return pubkeys
}

// Among picks from candidates rather than from whatever the prefix matches, for
// a hop whose candidates were fixed when it was stored. Candidates that cannot be
// a hop any more are dropped.
func (r *Resolver) Among(candidates, context []string, tiers Tiers, now time.Time) Choice {
	return r.among(candidates, context, tiers, now, nil)
}

// Path names the node of every hop, "" where it cannot. Each hop is judged next to
// the one before it, starting from the originator, and a packet never visits a
// node twice, so a node already on the path is not a candidate for a later hop.
// When a hop is unresolved the next has nothing to be judged against.
func (r *Resolver) Path(hops []string, originator string, tiers Tiers, now time.Time) []string {
	n := len(hops)
	if n >= math.MaxInt-1 {
		return nil
	}

	out := make([]string, n)
	anchor := strings.ToLower(originator)
	seen := make(map[string]struct{}, n+1)
	if anchor != "" {
		seen[anchor] = struct{}{}
	}
	for i, hop := range hops {
		var context []string
		if anchor != "" {
			context = []string{anchor}
		}
		choice := r.among(r.directory.Candidates(hop), context, tiers, now, seen)
		out[i] = choice.Node
		anchor = choice.Node
		if choice.Found() {
			seen[choice.Node] = struct{}{}
		}
	}
	return out
}

func (r *Resolver) among(candidates, context []string, tiers Tiers, now time.Time, exclude map[string]struct{}) Choice {
	usable := make([]nodes.Node, 0, len(candidates))
	for _, key := range candidates {
		if _, skip := exclude[key]; skip || !r.directory.Relays(key) {
			continue
		}
		n, _ := r.directory.Node(key)
		n.PublicKey = strings.ToLower(n.PublicKey)
		usable = append(usable, n)
	}
	switch len(usable) {
	case 0:
		return Choice{Method: MethodNone}
	case 1:
		return Choice{Node: usable[0].PublicKey, Method: MethodUnique, Score: 1}
	}
	context = lowered(context)

	if choice, ok := r.byAffinity(usable, context, now); ok {
		return choice
	}
	if tiers != AllTiers {
		return Choice{Method: MethodNone}
	}
	if node, ok := r.nearest(usable, context); ok {
		return Choice{Node: node, Method: MethodGeo}
	}
	if node, ok := mostAdvertised(usable, true); ok {
		return Choice{Node: node, Method: MethodGPS}
	}
	node, _ := mostAdvertised(usable, false)
	return Choice{Node: node, Method: MethodObservationCount}
}

// byAffinity picks the candidate the graph connects most strongly to the context
// nodes. The score is the edge's affinity weighted by its confidence, and the best
// has to beat the runner-up by ConfidenceRatio and have MinTransmissions behind it.
func (r *Resolver) byAffinity(usable []nodes.Node, context []string, now time.Time) (Choice, bool) {
	if r.graph == nil || len(context) == 0 {
		return Choice{}, false
	}
	index := make(map[string]int, len(usable))
	for i, n := range usable {
		index[n.PublicKey] = i
	}
	scores := make([]float64, len(usable))
	counts := make([]int64, len(usable))
	for _, ctx := range context {
		for _, e := range r.graph.Neighbors(ctx) {
			if e.Ambiguous {
				continue
			}
			i, ok := index[e.Other(ctx)]
			if !ok {
				continue
			}
			if s := e.Score(now) * e.Confidence(); s > scores[i] {
				scores[i] = s
				counts[i] = e.Transmissions
			}
		}
	}
	best, second := -1, -1
	for i, s := range scores {
		if s <= 0 {
			continue
		}
		switch {
		case best < 0 || s > scores[best]:
			best, second = i, best
		case second < 0 || s > scores[second]:
			second = i
		}
	}
	if best < 0 || counts[best] < MinTransmissions {
		return Choice{}, false
	}
	if second >= 0 && scores[best] < ConfidenceRatio*scores[second] {
		return Choice{}, false
	}
	return Choice{Node: usable[best].PublicKey, Method: MethodAffinity, Score: scores[best]}, true
}

// nearest picks the candidate with a position that is closest to the centroid of
// the context nodes that relay traffic and have a position.
func (r *Resolver) nearest(usable []nodes.Node, context []string) (string, bool) {
	var lat, lon float64
	var located int
	for _, ctx := range context {
		if !r.directory.Relays(ctx) {
			continue
		}
		if p := r.directory.Position(ctx); p != nil {
			lat += p.Lat
			lon += p.Lon
			located++
		}
	}
	if located == 0 {
		return "", false
	}
	centroid := nodes.Position{Lat: lat / float64(located), Lon: lon / float64(located)}
	best, bestDistance := "", math.MaxFloat64
	for _, n := range usable {
		p := n.Position()
		if p == nil {
			continue
		}
		if d := centroid.DistanceMeters(*p); d < bestDistance {
			best, bestDistance = n.PublicKey, d
		}
	}
	return best, best != ""
}

// mostAdvertised picks the candidate with the most adverts, the smaller key on a
// tie. With located set only candidates with a position compete.
func mostAdvertised(usable []nodes.Node, located bool) (string, bool) {
	var best *nodes.Node
	for i := range usable {
		n := &usable[i]
		if located && n.Position() == nil {
			continue
		}
		if best == nil || n.AdvertCount > best.AdvertCount ||
			(n.AdvertCount == best.AdvertCount && n.PublicKey < best.PublicKey) {
			best = n
		}
	}
	if best == nil {
		return "", false
	}
	return best.PublicKey, true
}

func lowered(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = strings.ToLower(k)
	}
	return out
}

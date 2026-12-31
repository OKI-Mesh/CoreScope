package scopes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// MinForwarderHopHexLen is the shortest path hop the audit treats as an
// attribution: four hex characters, two bytes. A one-byte hash collides too often
// across a real fleet, and crediting a scope to the wrong node is worse than
// crediting none.
const MinForwarderHopHexLen = 4

// ForwarderRouteTypes are the flood-family routes. On those a path hop is a node
// that transmitted the packet; on a direct route it is the far end of the plan,
// never the transmitter, so crediting it would attribute forwarding the node
// never did.
var ForwarderRouteTypes = []types.RouteType{types.RouteTransportFlood, types.RouteFlood}

// Hop is one distinct (transmission, forwarder hop) match.
type Hop struct {
	TxID int64
	Hop  string // lowercase
	// Match is how the transmission's transport code was decided, empty for a
	// packet that carried no scope. ScopeName is the region it named, empty when
	// the outcome names none.
	Match     Reason
	ScopeName string
	FirstSeen time.Time
}

// Observation is how often, and between when, a repeater was seen forwarding one
// region.
type Observation struct {
	Scope     string // RegionName.Key'd
	Packets   int64
	FirstSeen time.Time
	LastSeen  time.Time
}

// Forwarding is what one declared target was seen forwarding in a window.
type Forwarding struct {
	// Scopes are the named regions it forwarded, keyed by RegionName.Key.
	Scopes map[string]*Observation
	// UnscopedPackets counts plain floods it forwarded. This is the signal the
	// wildcard check needs, since '*' governs exactly those packets.
	UnscopedPackets int64
	// UnmatchedPackets counts packets it forwarded that carried a transport scope
	// no configured region key named. They are the opposite of unscoped: the
	// packet IS scoped and this instance holds no key for that region, so '*'
	// says nothing about it. A non-zero value is a caveat on the target's
	// not-observed regions: any may be one this instance cannot name rather than
	// one the repeater is not forwarding.
	UnmatchedPackets int64
	// UnmatchedTxIDs are the transmissions behind UnmatchedPackets, capped at
	// MaxPacketsPerTarget, for declared-region verification. The count stays the
	// honest total and this is the working set.
	UnmatchedTxIDs []int64
	// AmbiguousHops counts hops whose prefix matched this target and at least one
	// other declared target. Such hops are credited to neither.
	AmbiguousHops int64
}

// targetIndex names the targets a hop could be: every even hex prefix of a target
// up to a full pubkey, so a hop of any valid length resolves with one lookup.
func targetIndex(targets []string) neighbors.Prefixes {
	return neighbors.NewPrefixes(targets, 64)
}

// Prefixes lists every hop prefix that could name one of the targets, the filter
// for the query that reads the hops.
func Prefixes(targets []string) []string {
	return targetIndex(targets).All(MinForwarderHopHexLen)
}

type seenKey struct {
	target string
	txID   int64
}

// Attribute credits every hop to the declared target its prefix names.
//
// A hop is credited only when its prefix matches exactly one target. The audit
// exists to find a repeater that declares a region and is not forwarding it, so
// crediting every target that shares a prefix would let a colliding neighbour's
// traffic paper over a real gap, and crediting nobody would invent failures for
// targets that merely share a collision-prone prefix. An ambiguous hop is
// credited to neither candidate and counted against both as AmbiguousHops, so the
// row can say a not-observed region might be a prefix collision.
//
// Each (target, transmission) pair counts at most once, however many hops of one
// path or observations of one packet reach it, for the credited and the ambiguous
// count alike.
func Attribute(hops []Hop, targets []string) map[string]*Forwarding {
	index := targetIndex(targets)
	result := make(map[string]*Forwarding, len(targets))
	forwarding := func(target string) *Forwarding {
		f, ok := result[target]
		if !ok {
			f = &Forwarding{Scopes: map[string]*Observation{}}
			result[target] = f
		}
		return f
	}

	seen := make(map[seenKey]bool)
	for _, h := range hops {
		var candidates []string
		if len(h.Hop) >= MinForwarderHopHexLen {
			candidates = index.Matches(h.Hop)
		}
		switch {
		case len(candidates) == 0:
			continue
		case len(candidates) > 1:
			for _, target := range candidates {
				key := seenKey{target: target, txID: h.TxID}
				if seen[key] {
					continue
				}
				seen[key] = true
				forwarding(target).AmbiguousHops++
			}
			continue
		}

		target := candidates[0]
		key := seenKey{target: target, txID: h.TxID}
		if seen[key] {
			continue
		}
		seen[key] = true
		forwarding(target).credit(h)
	}
	return result
}

func (f *Forwarding) credit(h Hop) {
	switch {
	case h.Match == "":
		f.UnscopedPackets++
	case !h.Match.Named():
		f.UnmatchedPackets++
		if len(f.UnmatchedTxIDs) < MaxPacketsPerTarget {
			f.UnmatchedTxIDs = append(f.UnmatchedTxIDs, h.TxID)
		}
	default:
		name := types.RegionName(h.ScopeName).Key()
		o, ok := f.Scopes[name]
		if !ok {
			o = &Observation{Scope: name, FirstSeen: h.FirstSeen, LastSeen: h.FirstSeen}
			f.Scopes[name] = o
		}
		o.Packets++
		if h.FirstSeen.Before(o.FirstSeen) {
			o.FirstSeen = h.FirstSeen
		}
		if h.FirstSeen.After(o.LastSeen) {
			o.LastSeen = h.FirstSeen
		}
	}
}

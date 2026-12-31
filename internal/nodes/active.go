package nodes

import "time"

// HeardSince reports whether the node was last heard at or after cutoff.
func (n Node) HeardSince(cutoff time.Time) bool {
	return !n.LastSeen.Before(cutoff)
}

// ActiveSince returns the nodes in list that were last heard at or after
// cutoff, in their original order. The hop resolver is built from these: a node
// that has been silent for longer than the active window is no candidate for a
// hop, so a long-dead repeater cannot make a prefix ambiguous or be named as the
// only match.
func ActiveSince(list []Node, cutoff time.Time) []Node {
	active := make([]Node, 0, len(list))
	for _, n := range list {
		if n.HeardSince(cutoff) {
			active = append(active, n)
		}
	}
	return active
}

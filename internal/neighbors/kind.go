// Package neighbors holds the rules for which nodes hear each other: the kinds of
// link a packet can show and how a hop prefix names a node.
package neighbors

import "github.com/OKI-Mesh/CoreScope/internal/types"

// Kind is where on a packet's journey a link was seen. Every kind is directed:
// the sender transmitted and the receiver heard it.
type Kind string

const (
	// ZeroHop: the observer heard the originator with no relay between them.
	ZeroHop Kind = "zero_hop"
	// FirstHop: the originator and the first relay on the path.
	FirstHop Kind = "first_hop"
	// MidHop: one relay on the path and the next.
	MidHop Kind = "mid_hop"
	// LastHop: the last relay on the path and the observer.
	LastHop Kind = "last_hop"
	// TraceHop: one node on a TRACE route and the next, measured by the next.
	TraceHop Kind = "trace_hop"
)

// Kinds lists every kind, in the order a packet travels.
var Kinds = []Kind{ZeroHop, FirstHop, MidHop, LastHop, TraceHop}

// ParseKind reads a stored kind, reporting false for anything else.
func ParseKind(s string) (Kind, bool) {
	k := Kind(s)
	for _, known := range Kinds {
		if k == known {
			return k, true
		}
	}
	return "", false
}

// CarriesSNR reports whether the link has a measured SNR: the observer's for
// zero_hop and last_hop, which it received, and the receiving node's own for
// trace_hop. The observer did not hear first_hop and mid_hop links, so it has
// nothing to say about them.
func (k Kind) CarriesSNR() bool { return k == ZeroHop || k == LastHop || k == TraceHop }

// CarriesRSSI reports whether the link has a measured RSSI, which only the
// observer's own reception supplies.
func (k Kind) CarriesRSSI() bool { return k == ZeroHop || k == LastHop }

// NeedsOriginatorKey reports whether the kind compares against the sender's key,
// which only payloads that carry a full public key can supply.
func (k Kind) NeedsOriginatorKey(payloadType types.PayloadType) bool {
	return (k == ZeroHop || k == FirstHop) && payloadType.CarriesOriginatorKey()
}

// SenderIsPrefix reports whether the transmitting end is known only as a hop
// prefix, so its key must be looked up. The originator and the observer come as
// full keys.
func (k Kind) SenderIsPrefix() bool { return k == LastHop || k == MidHop || k == TraceHop }

// ReceiverIsPrefix reports whether the receiving end is known only as a hop prefix.
func (k Kind) ReceiverIsPrefix() bool { return k == FirstHop || k == MidHop || k == TraceHop }

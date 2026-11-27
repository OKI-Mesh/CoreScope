// Package transmissions holds the rules that read what a transmission and the
// observations of it say about the nodes that sent and relayed it.
package transmissions

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Reception is one observer's copy of one transmission, as the direct-heard rule
// reads it. A route or payload type that is not known is nil.
type Reception struct {
	RouteType   *types.RouteType
	PayloadType *types.PayloadType
	// Origin is the pubkey an ADVERT announces, as AdvertOrigin returns it, so a
	// caller with several observations of one transmission reads it once.
	Origin string
	// Path is the stored path of this copy, a JSON array of hex hops.
	Path string
	// Observer is the pubkey of the observer that heard the copy.
	Observer string
}

// AdvertOrigin returns the lowercase pubkey an ADVERT announces, or "" when the
// transmission is not an ADVERT or its payload carries no pubkey.
func AdvertOrigin(payloadType *types.PayloadType, decodedJSON string) string {
	if payloadType == nil || *payloadType != types.PayloadADVERT || decodedJSON == "" {
		return ""
	}
	var advert struct {
		PubKey    string `json:"pubKey"`
		PublicKey string `json:"public_key"`
	}
	if err := json.Unmarshal([]byte(decodedJSON), &advert); err != nil {
		return ""
	}
	if advert.PubKey != "" {
		return strings.ToLower(advert.PubKey)
	}
	return strings.ToLower(advert.PublicKey)
}

// Heard names the node whose own transmission an observer received off the air.
//
// The rule follows the firmware:
//
//   - Flood routes build the path up as they travel: a forwarding repeater appends
//     its own hash before retransmitting (Mesh.cpp:349). The last hop is therefore
//     the node whose transmission the observer received.
//   - Direct routes carry the REMAINING route, not the travelled one. A forwarder
//     matches itself against the head of the path and calls removeSelfFromPath
//     (Mesh.cpp:89,103) before retransmitting, so the node the observer heard is
//     not in the path at all. Direct routes therefore never attribute, except for
//     a zero hop.
//   - An empty flood path means the observer received the originator's own
//     transmission. Only ADVERTs carry the originator's pubkey in the clear, so
//     other payload types with an empty path attribute to nobody.
//   - A last hop that several nodes could be is named only when the neighbor graph
//     backs one of them as a neighbor of the observer, which hears the last hop
//     directly. Otherwise it attributes to nobody: under-attribute rather than
//     credit the wrong node.
type Heard struct {
	resolver *neighbors.Resolver
	now      time.Time
	named    map[heardKey]string
}

type heardKey struct{ hop, observer string }

// NewHeard returns the rule over resolver, with now as the time its graph is
// judged at. Answers are remembered for the life of the value, so make one per
// pass over the store.
func NewHeard(resolver *neighbors.Resolver, now time.Time) *Heard {
	return &Heard{resolver: resolver, now: now, named: make(map[heardKey]string, 1024)}
}

// Node returns the lowercase pubkey of the node whose transmission r received
// off the air, or "" when that cannot be established.
func (h *Heard) Node(r Reception) string {
	if r.RouteType == nil {
		return ""
	}
	hop := packetpath.LastHop(r.Path)
	switch *r.RouteType {
	case types.RouteFlood, types.RouteTransportFlood:
		// An empty path is the originator; otherwise the last hop was heard.
	case types.RouteDirect, types.RouteTransportDirect:
		// Mesh::sendZeroHop sets ROUTE_TYPE_DIRECT (its transport overload
		// ROUTE_TYPE_TRANSPORT_DIRECT) and path_len = 0, commented there as "path_len
		// of zero means Zero Hop". Repeaters send their periodic local advert that
		// way, and so do companions. An ADVERT arriving direct with an empty path
		// cannot have been forwarded, so the observer heard the advertiser itself.
		// Any other direct route says nothing about the transmitter.
		if hop == "" {
			return r.Origin
		}
		return ""
	default:
		return ""
	}
	if hop == "" {
		return r.Origin
	}
	if h == nil || h.resolver == nil {
		return ""
	}
	key := heardKey{hop: strings.ToLower(hop), observer: strings.ToLower(r.Observer)}
	if pk, ok := h.named[key]; ok {
		return pk
	}
	var context []string
	if key.observer != "" {
		context = []string{key.observer}
	}
	pk := h.resolver.Resolve(key.hop, context, neighbors.AffinityOnly, h.now).Node
	h.named[key] = pk
	return pk
}

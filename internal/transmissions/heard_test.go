package transmissions_test

import (
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// The fixtures are lowercase hex placeholders only.

// Two repeaters collide on the 1-byte prefix "a4" and one is unique: the shape that
// produced the original report, where a 433 MHz repeater was credited with 868 MHz
// traffic it could not have relayed.
const (
	collideA = "a433ec0000000000000000000000000000000000000000000000000000000001"
	collideB = "a4ef4b0000000000000000000000000000000000000000000000000000000002"
	unique   = "bb11220000000000000000000000000000000000000000000000000000000003"
	observer = "e100000000000000000000000000000000000000000000000000000000000001"
)

var now = time.Date(2026, 3, 10, 15, 0, 0, 0, time.UTC)

func relays(listeners ...string) *neighbors.Directory {
	role := types.RoleRepeater
	list := []nodes.Node{
		{PublicKey: collideA, Role: &role},
		{PublicKey: collideB, Role: &role},
		{PublicKey: unique, Role: &role},
	}
	return neighbors.NewDirectory(list, listeners)
}

func heard(directory *neighbors.Directory, graph *neighbors.Graph) *transmissions.Heard {
	return transmissions.NewHeard(neighbors.NewResolver(directory, graph), now)
}

func route(r types.RouteType) *types.RouteType { return &r }

func payload(p types.PayloadType) *types.PayloadType { return &p }

func TestAdvertOriginReadsThePubkeyOfAnAdvertOnly(t *testing.T) {
	advert := payload(types.PayloadADVERT)
	for name, tc := range map[string]struct {
		payloadType *types.PayloadType
		decoded     string
		want        string
	}{
		"pubKey":            {advert, `{"pubKey":"BB11AA"}`, "bb11aa"},
		"public_key":        {advert, `{"public_key":"BB11AA"}`, "bb11aa"},
		"pubKey wins":       {advert, `{"pubKey":"AA","public_key":"BB"}`, "aa"},
		"no pubkey":         {advert, `{"name":"x"}`, ""},
		"not json":          {advert, `garbage`, ""},
		"empty":             {advert, ``, ""},
		"not an advert":     {payload(types.PayloadTXT_MSG), `{"pubKey":"BB11AA"}`, ""},
		"unknown payload":   {nil, `{"pubKey":"BB11AA"}`, ""},
		"upper-case in key": {advert, `{"pubKey":"AbCd"}`, "abcd"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := transmissions.AdvertOrigin(tc.payloadType, tc.decoded); got != tc.want {
				t.Fatalf("AdvertOrigin = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestHeardNodeFollowsTheFirmwareRoutingRules(t *testing.T) {
	advert := payload(types.PayloadADVERT)
	text := payload(types.PayloadTXT_MSG)
	cases := []struct {
		name string
		r    transmissions.Reception
		want string
	}{
		{"flood, unique two-byte last hop, credits that node",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: text, Path: `["A433","BB11"]`}, unique},
		{"transport flood counts as flood",
			transmissions.Reception{RouteType: route(types.RouteTransportFlood), PayloadType: text, Path: `["BB11"]`}, unique},
		{"flood, the node is an earlier hop, credits the last one",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: text, Path: `["BB11","A433"]`}, collideA},
		{"ambiguous one-byte last hop credits nobody",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: text, Path: `["66","E8","A4"]`}, ""},
		{"unknown last hop credits nobody",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: text, Path: `["9999"]`}, ""},
		{"direct route never credits, even when the node is the last entry",
			transmissions.Reception{RouteType: route(types.RouteDirect), PayloadType: text, Path: `["A433","BB11"]`}, ""},
		{"transport direct never credits",
			transmissions.Reception{RouteType: route(types.RouteTransportDirect), PayloadType: text, Path: `["BB11"]`}, ""},
		// Mesh::sendZeroHop sets ROUTE_TYPE_DIRECT and path_len = 0, and repeaters send
		// their periodic local advert that way: the observer heard the advertiser.
		{"zero-hop advert on a direct route credits the advertiser",
			transmissions.Reception{RouteType: route(types.RouteDirect), PayloadType: advert, Origin: unique, Path: ""}, unique},
		{"zero-hop advert on a transport-direct route credits the advertiser",
			transmissions.Reception{RouteType: route(types.RouteTransportDirect), PayloadType: advert, Origin: unique, Path: `[]`}, unique},
		{"direct route, empty path, not an advert, credits nobody",
			transmissions.Reception{RouteType: route(types.RouteDirect), PayloadType: text, Path: ""}, ""},
		{"direct advert with a non-empty path credits nobody: the path is the remaining route",
			transmissions.Reception{RouteType: route(types.RouteDirect), PayloadType: advert, Origin: unique, Path: `["A433","BB11"]`}, ""},
		{"flood advert with an empty path credits the originator",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: advert, Origin: unique, Path: `[]`}, unique},
		{"flood non-advert with an empty path credits nobody: the originator is unknown",
			transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: text, Path: `[]`}, ""},
		{"missing route type credits nobody",
			transmissions.Reception{PayloadType: text, Path: `["BB11"]`}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.r.Observer = "obs1"
			if got := heard(relays(), nil).Node(tc.r); got != tc.want {
				t.Fatalf("Node = %q, want %q", got, tc.want)
			}
		})
	}
}

// A long 868 MHz flood path whose one-byte "A4" hop matches two repeaters must not
// credit either of them while nothing in the graph backs one.
func TestHeardNodeCreditsNobodyForAnAmbiguousPrefixWithoutEvidence(t *testing.T) {
	r := transmissions.Reception{
		RouteType: route(types.RouteFlood), PayloadType: payload(types.PayloadTXT_MSG), Observer: observer,
		Path: `["A4","F1","AE","6A","77","5C","29","ED","4D","3F","6A","E7","6A","C2","68"]`,
	}
	if got := heard(relays(), nil).Node(r); got != "" {
		t.Fatalf("an ambiguous A4 hop credited %q, want nobody", got)
	}
	last := transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: payload(types.PayloadTXT_MSG), Observer: observer, Path: `["A4"]`}
	if got := heard(relays(), nil).Node(last); got != "" {
		t.Fatalf("an ambiguous last hop credited %q, want nobody", got)
	}
}

func TestHeardNodeNamesAnAmbiguousLastHopWhenTheGraphPutsOneNextToTheObserver(t *testing.T) {
	directory := relays()
	link := neighbors.Link{
		Day: now.Truncate(24 * time.Hour), Kind: neighbors.FirstHop, Sender: collideB, Receiver: observer,
		Transmissions: 12, Observations: 12, FirstSeen: now, LastSeen: now,
	}
	graph := neighbors.NewGraph([]neighbors.Link{link}, directory, now, neighbors.Options{})
	r := transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: payload(types.PayloadTXT_MSG), Observer: strings.ToUpper(observer), Path: `["A4"]`}
	if got := heard(directory, graph).Node(r); got != collideB {
		t.Fatalf("Node = %q, want %q: the observer's neighbor among the A4 relays", got, collideB)
	}
	other := r
	other.Observer = "e200000000000000000000000000000000000000000000000000000000000002"
	if got := heard(directory, graph).Node(other); got != "" {
		t.Fatalf("an observer with no link to either relay credited %q", got)
	}
}

// An observer that reported repeat:off cannot have retransmitted the packet, so it
// must not survive as a last-hop candidate.
func TestHeardNodeNeverCreditsAListener(t *testing.T) {
	r := transmissions.Reception{RouteType: route(types.RouteFlood), PayloadType: payload(types.PayloadTXT_MSG), Observer: "obs1", Path: `["BB11"]`}
	if got := heard(relays(unique), nil).Node(r); got != "" {
		t.Fatalf("a listener-only node was credited as the last hop: %q", got)
	}
}

func TestHeardNodeOfARuleWithoutAResolverCreditsOnlyAnOrigin(t *testing.T) {
	var none *transmissions.Heard
	flood := route(types.RouteFlood)
	if got := none.Node(transmissions.Reception{RouteType: flood, Path: `["BB11"]`}); got != "" {
		t.Errorf("a last hop was named without a resolver: %q", got)
	}
	if got := none.Node(transmissions.Reception{RouteType: flood, Origin: unique, Path: `[]`}); got != unique {
		t.Errorf("an empty path = %q, want the origin", got)
	}
}

package neighbors_test

import (
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

var now = time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)

func key(prefix string) string { return prefix + strings.Repeat("0", 64-len(prefix)) }

func relay(prefix string, adverts int, lat, lon *float64) nodes.Node {
	role := types.RoleRepeater
	return nodes.Node{PublicKey: key(prefix), Role: &role, Lat: lat, Lon: lon, AdvertCount: adverts}
}

func companion(prefix string) nodes.Node {
	role := types.RoleCompanion
	return nodes.Node{PublicKey: key(prefix), Role: &role}
}

func at(lat, lon float64) (*float64, *float64) { return &lat, &lon }

func directory(list ...nodes.Node) *neighbors.Directory { return neighbors.NewDirectory(list, nil) }

// resolvedLink is a link between two known nodes, seen in a given number of
// transmissions at now.
func resolvedLink(kind neighbors.Kind, sender, receiver string, transmissions int64) neighbors.Link {
	return neighbors.Link{
		Day: now.Truncate(24 * time.Hour), Kind: kind, Sender: key(sender), Receiver: key(receiver),
		Transmissions: transmissions, Observations: transmissions, FirstSeen: now, LastSeen: now,
	}
}

// openReceiver is a link from a known sender to a hop that several nodes start
// with.
func openReceiver(sender, prefix string, transmissions int64, candidates ...string) neighbors.Link {
	l := neighbors.Link{
		Day: now.Truncate(24 * time.Hour), Kind: neighbors.FirstHop, Sender: key(sender), ReceiverPrefix: prefix,
		Transmissions: transmissions, Observations: transmissions, FirstSeen: now, LastSeen: now,
	}
	for _, c := range candidates {
		l.ReceiverCandidates = append(l.ReceiverCandidates, key(c))
	}
	return l
}

// pair is a mid-hop link whose two hops both have several candidates.
func pair(senderPrefix string, senders []string, receiverPrefix string, receivers []string, transmissions int64) neighbors.Link {
	l := neighbors.Link{
		Day: now.Truncate(24 * time.Hour), Kind: neighbors.MidHop, SenderPrefix: senderPrefix, ReceiverPrefix: receiverPrefix,
		Transmissions: transmissions, Observations: transmissions, FirstSeen: now, LastSeen: now,
	}
	for _, s := range senders {
		l.SenderCandidates = append(l.SenderCandidates, key(s))
	}
	for _, r := range receivers {
		l.ReceiverCandidates = append(l.ReceiverCandidates, key(r))
	}
	return l
}

func edgeBetween(t *testing.T, g *neighbors.Graph, a, b string) *neighbors.Edge {
	t.Helper()
	for _, e := range g.Neighbors(key(a)) {
		if e.Other(key(a)) == key(b) {
			return e
		}
	}
	return nil
}

func TestGraphMergesBothDirectionsIntoOneEdgeAndKeepsThemApart(t *testing.T) {
	early := now.Add(-48 * time.Hour)
	forward := resolvedLink(neighbors.LastHop, "aa", "bb", 2)
	forward.Observations = 3
	forward.SenderPrefix = "aa"
	forward.FirstSeen, forward.LastSeen = early, early.Add(time.Hour)
	forward.SNR = neighbors.Signal{Count: 3, Sum: 9, Min: 2, Max: 4}
	back := resolvedLink(neighbors.MidHop, "bb", "aa", 1)
	back.SenderPrefix, back.ReceiverPrefix = "bb", "aa"
	back.SNR = neighbors.Signal{}
	zero := resolvedLink(neighbors.ZeroHop, "aa", "bb", 4)
	zero.SNR = neighbors.Signal{Count: 1, Sum: 8, Min: 8, Max: 8}

	g := neighbors.NewGraph([]neighbors.Link{forward, back, zero}, directory(relay("aa", 1, nil, nil), relay("bb", 1, nil, nil)), now, neighbors.Options{})

	edges := g.Edges()
	if len(edges) != 1 {
		t.Fatalf("%d edges, want 1", len(edges))
	}
	e := edges[0]
	want := neighbors.Edge{
		A: key("aa"), B: key("bb"), Prefix: "aa",
		Transmissions: 7, Observations: 8, AToB: 6, BToA: 1,
		FirstSeen: early, LastSeen: now,
		SNR:          neighbors.Signal{Count: 4, Sum: 17, Min: 2, Max: 8},
		CountsByMode: map[int]int64{0: 4, 1: 3},
	}
	if !reflect.DeepEqual(*e, want) {
		t.Errorf("edge:\n got  %+v\n want %+v", *e, want)
	}
	if got := e.AvgSNR(); got != 4.25 {
		t.Errorf("AvgSNR = %v, want 4.25", got)
	}
	for _, node := range []string{"aa", "bb"} {
		if got := g.Neighbors(key(node)); len(got) != 1 || got[0] != e {
			t.Errorf("Neighbors(%s) = %v", node, got)
		}
	}
	if !g.BuiltAt().Equal(now) {
		t.Errorf("BuiltAt = %v", g.BuiltAt())
	}
}

func TestEdgeScoreDecaysAndConfidenceGrowsWithTransmissions(t *testing.T) {
	cases := []struct {
		transmissions int64
		age           time.Duration
		score         float64
		confidence    float64
	}{
		{50, 0, 0.5, 1},
		{1, 0, 0.01, 1.0 / 3},
		{100, 0, 1, 1},
		{500, 0, 1, 1},
		{100, neighbors.HalfLife, 0.5, 1},
		{2, 0, 0.02, 2.0 / 3},
		{0, 0, 0, 1.0 / 3},
	}
	for _, c := range cases {
		e := neighbors.Edge{Transmissions: c.transmissions, LastSeen: now.Add(-c.age)}
		if got := e.Score(now); math.Abs(got-c.score) > 1e-9 {
			t.Errorf("%d transmissions, %v old: Score = %v, want %v", c.transmissions, c.age, got, c.score)
		}
		if got := e.Confidence(); math.Abs(got-c.confidence) > 1e-9 {
			t.Errorf("%d transmissions: Confidence = %v, want %v", c.transmissions, got, c.confidence)
		}
	}
	future := neighbors.Edge{Transmissions: 100, LastSeen: now.Add(time.Hour)}
	if got := future.Score(now); got != 1 {
		t.Errorf("an edge seen after now scores %v, want no decay", got)
	}
}

func TestEdgeOtherNamesTheFarEnd(t *testing.T) {
	e := neighbors.Edge{A: "a", B: "b"}
	if e.Other("a") != "b" || e.Other("b") != "a" || e.Other("c") != "" {
		t.Errorf("Other: %q %q %q", e.Other("a"), e.Other("b"), e.Other("c"))
	}
}

func TestGraphKeepsALinkWithAnOpenEndAsAnAmbiguousEdgeOfTheKnownNode(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil))
	toBoth := openReceiver("aa", "b", 2, "b1", "b2")
	again := openReceiver("aa", "b", 3, "b1", "b2")
	unmatched := openReceiver("aa", "dd", 1)
	fromBoth := neighbors.Link{
		Kind: neighbors.LastHop, Receiver: key("aa"), SenderPrefix: "b", SenderCandidates: []string{key("b1"), key("b2")},
		Transmissions: 4, Observations: 4, FirstSeen: now, LastSeen: now,
	}

	g := neighbors.NewGraph([]neighbors.Link{toBoth, again, unmatched, fromBoth}, list, now, neighbors.Options{})

	var got []string
	for _, e := range g.Neighbors(key("aa")) {
		got = append(got, e.Prefix)
		if !e.Ambiguous || e.A != key("aa") || e.B != "" {
			t.Errorf("edge %+v is not an ambiguous edge of aa", *e)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"b", "dd"}) {
		t.Errorf("prefixes of aa's edges = %v", got)
	}
	for _, e := range g.Neighbors(key("aa")) {
		switch e.Prefix {
		case "b":
			if e.Transmissions != 9 || e.AToB != 5 || e.BToA != 4 || !slices.Equal(e.Candidates, []string{key("b1"), key("b2")}) {
				t.Errorf("edge b = %+v", *e)
			}
		case "dd":
			if len(e.Candidates) != 0 {
				t.Errorf("an unmatched prefix has candidates %v", e.Candidates)
			}
		}
	}
	if len(g.Neighbors(key("b1"))) != 0 {
		t.Error("a candidate got the edge before it was settled")
	}
}

func TestGraphIgnoresALinkToItselfAndSingleCandidateLinksResolve(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("bb", 1, nil, nil))
	toSelf := resolvedLink(neighbors.ZeroHop, "aa", "aa", 1)
	onlySelf := openReceiver("aa", "aa", 1, "aa")
	single := openReceiver("aa", "bb", 2, "bb")
	g := neighbors.NewGraph([]neighbors.Link{toSelf, onlySelf, single}, list, now, neighbors.Options{})
	if e := edgeBetween(t, g, "aa", "bb"); e == nil || e.Ambiguous || e.AToB != 2 || len(g.Edges()) != 1 {
		t.Errorf("edges = %+v", g.Edges())
	}
}

func TestGraphDropsHopsTooShortForTheTrustSetting(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("bb", 1, nil, nil))
	oneByte := resolvedLink(neighbors.FirstHop, "aa", "bb", 1)
	oneByte.ReceiverPrefix = "bb"
	twoBytes := resolvedLink(neighbors.LastHop, "bb", "aa", 1)
	twoBytes.SenderPrefix = "bb00"
	zero := resolvedLink(neighbors.ZeroHop, "aa", "bb", 1)

	strict := neighbors.NewGraph([]neighbors.Link{oneByte}, list, now, neighbors.Options{PathTrust: &packetpath.TrustConfig{MinHashBytesForMapping: 2}})
	if len(strict.Edges()) != 0 {
		t.Errorf("a 1-byte hop counted under a 2-byte rule: %+v", strict.Edges())
	}
	for name, links := range map[string][]neighbors.Link{"two bytes": {twoBytes}, "zero hop": {zero}} {
		g := neighbors.NewGraph(links, list, now, neighbors.Options{PathTrust: &packetpath.TrustConfig{MinHashBytesForMapping: 2}})
		if len(g.Edges()) != 1 {
			t.Errorf("%s: %d edges, want 1", name, len(g.Edges()))
		}
	}
	lenient := neighbors.NewGraph([]neighbors.Link{oneByte}, list, now, neighbors.Options{})
	if len(lenient.Edges()) != 1 {
		t.Errorf("a 1-byte hop did not count by default")
	}
}

func TestGraphRejectsEdgesBetweenNodesFurtherApartThanTheLimit(t *testing.T) {
	brusselsLat, brusselsLon := at(50.85, 4.35)
	romeLat, romeLon := at(41.9, 12.5)
	antwerpLat, antwerpLon := at(51.22, 4.4)
	list := directory(
		relay("aa", 1, brusselsLat, brusselsLon), relay("bb", 1, romeLat, romeLon),
		relay("cc", 1, antwerpLat, antwerpLon), relay("dd", 1, nil, nil))
	links := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "aa", "bb", 1),
		resolvedLink(neighbors.ZeroHop, "aa", "cc", 1),
		resolvedLink(neighbors.ZeroHop, "aa", "dd", 1),
	}
	g := neighbors.NewGraph(links, list, now, neighbors.Options{MaxEdgeKm: neighbors.DefaultMaxEdgeKm})
	if edgeBetween(t, g, "aa", "bb") != nil || edgeBetween(t, g, "aa", "cc") == nil || edgeBetween(t, g, "aa", "dd") == nil {
		t.Errorf("edges = %+v", g.Edges())
	}
	if g.RejectedGeoFar() != 1 {
		t.Errorf("RejectedGeoFar = %d, want 1", g.RejectedGeoFar())
	}
	unlimited := neighbors.NewGraph(links, list, now, neighbors.Options{})
	if len(unlimited.Edges()) != 3 || unlimited.RejectedGeoFar() != 0 {
		t.Errorf("without a limit: %d edges, %d rejected", len(unlimited.Edges()), unlimited.RejectedGeoFar())
	}
}

func TestGraphSettlesAnAmbiguousEdgeTowardTheCandidateTheKnownNodeAlreadyHears(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil))
	links := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "aa", "b1", 10),
		openReceiver("aa", "b", 4, "b1", "b2"),
	}
	g := neighbors.NewGraph(links, list, now, neighbors.Options{})
	e := edgeBetween(t, g, "aa", "b1")
	if e == nil || e.Ambiguous || e.Transmissions != 14 || e.AToB != 14 {
		t.Fatalf("edge aa-b1 = %+v", e)
	}
	if len(g.Edges()) != 1 {
		t.Errorf("%d edges left, want the one settled edge", len(g.Edges()))
	}
}

func TestGraphSettlesFromPositionButNotFromActivityAlone(t *testing.T) {
	aaLat, aaLon := at(50.0, 4.0)
	nearLat, nearLon := at(50.1, 4.1)
	farLat, farLon := at(51.0, 5.0)
	positioned := directory(relay("aa", 1, aaLat, aaLon), relay("b1", 9, farLat, farLon), relay("b2", 1, nearLat, nearLon))
	g := neighbors.NewGraph([]neighbors.Link{openReceiver("aa", "b", 1, "b1", "b2")}, positioned, now, neighbors.Options{})
	if e := edgeBetween(t, g, "aa", "b2"); e == nil || e.Ambiguous || !e.Resolved {
		t.Errorf("the nearer candidate was not picked: %+v", g.Edges())
	}

	bare := directory(relay("aa", 1, nil, nil), relay("b1", 9, nil, nil), relay("b2", 1, nil, nil))
	g = neighbors.NewGraph([]neighbors.Link{openReceiver("aa", "b", 1, "b1", "b2")}, bare, now, neighbors.Options{})
	if e := g.Neighbors(key("aa")); len(e) != 1 || !e[0].Ambiguous {
		t.Errorf("activity alone settled an edge: %+v", e)
	}

	withGPS := directory(relay("aa", 1, nil, nil), relay("b1", 9, farLat, farLon), relay("b2", 1, nearLat, nearLon))
	g = neighbors.NewGraph([]neighbors.Link{openReceiver("aa", "b", 1, "b1", "b2")}, withGPS, now, neighbors.Options{})
	if e := g.Neighbors(key("aa")); len(e) != 1 || !e[0].Ambiguous {
		t.Errorf("a GPS preference settled an edge: %+v", e)
	}
}

func TestGraphSettlesByOverlapOfNeighborsWhenTheBestIsClearlyAhead(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil),
		relay("n1", 1, nil, nil), relay("n2", 1, nil, nil), relay("n3", 1, nil, nil), relay("m1", 1, nil, nil))
	shared := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "aa", "n1", 1), resolvedLink(neighbors.ZeroHop, "aa", "n2", 1), resolvedLink(neighbors.ZeroHop, "aa", "n3", 1),
		resolvedLink(neighbors.ZeroHop, "b1", "n1", 1), resolvedLink(neighbors.ZeroHop, "b1", "n2", 1), resolvedLink(neighbors.ZeroHop, "b1", "n3", 1),
		resolvedLink(neighbors.ZeroHop, "b2", "m1", 1),
	}
	var logged []string
	options := neighbors.Options{Log: func(prefix, message string) { logged = append(logged, prefix+": "+message) }}

	g := neighbors.NewGraph(append(slices.Clone(shared), openReceiver("aa", "b", 3, "b1", "b2")), list, now, options)
	if e := edgeBetween(t, g, "aa", "b1"); e == nil || !e.Resolved || e.Transmissions != 3 {
		t.Errorf("edge aa-b1 = %+v", e)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "neighbor_affinity") {
		t.Errorf("log = %v", logged)
	}

	logged = nil
	tooFew := neighbors.NewGraph(append(slices.Clone(shared), openReceiver("aa", "b", 2, "b1", "b2")), list, now, options)
	if e := edgeBetween(t, tooFew, "aa", "b1"); e != nil {
		t.Errorf("an edge seen twice was settled: %+v", e)
	}

	level := append(slices.Clone(shared), resolvedLink(neighbors.ZeroHop, "b2", "n1", 1), resolvedLink(neighbors.ZeroHop, "b2", "n2", 1), resolvedLink(neighbors.ZeroHop, "b2", "n3", 1))
	tied := neighbors.NewGraph(append(level, openReceiver("aa", "b", 3, "b1", "b2")), list, now, options)
	ambiguous := 0
	for _, e := range tied.Neighbors(key("aa")) {
		if e.Ambiguous {
			ambiguous++
		}
	}
	if ambiguous != 1 || !strings.Contains(strings.Join(logged, "\n"), "too close") {
		t.Errorf("tied candidates: %d ambiguous edges, log %v", ambiguous, logged)
	}
}

func TestGraphSwapsDirectionsWhenTheSettledNodeSortsBeforeTheKnownOne(t *testing.T) {
	list := directory(relay("cc", 1, nil, nil), relay("a1", 1, nil, nil), relay("a2", 1, nil, nil))
	links := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "cc", "a1", 10),
		openReceiver("cc", "a", 5, "a1", "a2"),
	}
	g := neighbors.NewGraph(links, list, now, neighbors.Options{})
	e := edgeBetween(t, g, "cc", "a1")
	if e == nil || e.A != key("a1") || e.AToB != 0 || e.BToA != 15 {
		t.Errorf("edge = %+v, want cc transmitting all 15", e)
	}
}

func TestGraphNarrowsALinkBetweenTwoOpenHopsToTheCandidatesTheGraphAlreadyConnects(t *testing.T) {
	list := directory(relay("a1", 1, nil, nil), relay("a2", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil), relay("c1", 1, nil, nil))
	settled := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "a1", "b1", 10),
		resolvedLink(neighbors.ZeroHop, "a2", "c1", 1),
	}

	both := neighbors.NewGraph(append(slices.Clone(settled), pair("a", []string{"a1", "a2"}, "b", []string{"b1", "b2"}, 3)), list, now, neighbors.Options{})
	e := edgeBetween(t, both, "a1", "b1")
	if e == nil || e.Ambiguous || e.Transmissions != 13 || e.AToB != 13 {
		t.Errorf("both narrowed: edge a1-b1 = %+v", e)
	}
	if edgeBetween(t, both, "a2", "b2") != nil || edgeBetween(t, both, "a1", "b2") != nil {
		t.Error("an unconnected pair of candidates got an edge")
	}

	connectedAtOneEnd := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "a1", "b1", 2),
		resolvedLink(neighbors.ZeroHop, "a1", "b2", 2),
	}
	one := neighbors.NewGraph(append(connectedAtOneEnd, pair("a", []string{"a1", "a2"}, "b", []string{"b1", "b2"}, 2)), list, now, neighbors.Options{})
	var open *neighbors.Edge
	for _, e := range one.Neighbors(key("a1")) {
		if e.Ambiguous {
			open = e
		}
	}
	if open == nil || open.Prefix != "b" || !slices.Equal(open.Candidates, []string{key("b1"), key("b2")}) || open.AToB != 2 {
		t.Errorf("one end narrowed: open edge = %+v", open)
	}

	reversed := neighbors.NewGraph(append([]neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "a1", "b1", 2),
		resolvedLink(neighbors.ZeroHop, "a2", "b1", 2),
	}, pair("a", []string{"a1", "a2"}, "b", []string{"b1", "b2"}, 2)), list, now, neighbors.Options{})
	open = nil
	for _, e := range reversed.Neighbors(key("b1")) {
		if e.Ambiguous {
			open = e
		}
	}
	if open == nil || open.Prefix != "a" || open.BToA != 2 || !slices.Equal(open.Candidates, []string{key("a1"), key("a2")}) {
		t.Errorf("receiver narrowed: open edge = %+v", open)
	}

	none := neighbors.NewGraph(append(slices.Clone(settled), pair("a", []string{"a1", "a2"}, "c", []string{"c1", "b2"}, 3)), list, now, neighbors.Options{})
	if len(none.Edges()) != len(settled) {
		t.Errorf("a pair with no connected candidate added edges: %d", len(none.Edges()))
	}
}

func TestGraphNeedsASettledEdgeBeforeANarrowedPairCounts(t *testing.T) {
	list := directory(relay("a1", 1, nil, nil), relay("a2", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil))
	g := neighbors.NewGraph([]neighbors.Link{pair("a", []string{"a1", "a2"}, "b", []string{"b1", "b2"}, 5)}, list, now, neighbors.Options{})
	if len(g.Edges()) != 0 {
		t.Errorf("a pair with nothing to connect it made %d edges", len(g.Edges()))
	}
}

func TestSignalMergeAddsCountsAndWidensTheRange(t *testing.T) {
	a := neighbors.Signal{Count: 2, Sum: 6, Min: 1, Max: 5}
	b := neighbors.Signal{Count: 1, Sum: -4, Min: -4, Max: -4}
	if got := a.Merge(b); got != (neighbors.Signal{Count: 3, Sum: 2, Min: -4, Max: 5}) {
		t.Errorf("Merge = %+v", got)
	}
	if got := a.Merge(neighbors.Signal{}); got != a {
		t.Errorf("merging nothing changed it: %+v", got)
	}
	if got := (neighbors.Signal{}).Merge(b); got != b {
		t.Errorf("merging into nothing lost it: %+v", got)
	}
}

func TestGraphDecisionsRankTheCandidatesOfSettledAndOpenEdges(t *testing.T) {
	list := directory(relay("aa", 1, nil, nil), relay("b1", 1, nil, nil), relay("b2", 1, nil, nil),
		relay("n1", 1, nil, nil), relay("n2", 1, nil, nil), relay("n3", 1, nil, nil), relay("m1", 1, nil, nil))
	shared := []neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "aa", "n1", 1), resolvedLink(neighbors.ZeroHop, "aa", "n2", 1), resolvedLink(neighbors.ZeroHop, "aa", "n3", 1),
		resolvedLink(neighbors.ZeroHop, "b1", "n1", 1), resolvedLink(neighbors.ZeroHop, "b1", "n2", 1), resolvedLink(neighbors.ZeroHop, "b1", "n3", 1),
		resolvedLink(neighbors.ZeroHop, "b2", "m1", 1),
	}

	settled := neighbors.NewGraph(append(slices.Clone(shared), openReceiver("aa", "b", 3, "b1", "b2")), list, now, neighbors.Options{})
	got := settled.Decisions()
	if len(got) != 1 {
		t.Fatalf("decisions = %+v", got)
	}
	d := got[0]
	if d.Prefix != "b" || d.Known != key("aa") || d.Chosen != key("b1") || !d.Settled() || d.Transmissions != 3 {
		t.Errorf("decision = %+v", d)
	}
	if len(d.Candidates) != 2 || d.Candidates[0].Node != key("b1") || d.Candidates[0].Jaccard <= 0 || d.Candidates[1].Jaccard != 0 {
		t.Errorf("candidates = %+v", d.Candidates)
	}
	if d.Ratio != neighbors.Unbounded {
		t.Errorf("ratio = %v, want unbounded", d.Ratio)
	}

	open := neighbors.NewGraph(append(slices.Clone(shared), openReceiver("aa", "b", 2, "b1", "b2")), list, now, neighbors.Options{})
	got = open.Decisions()
	if len(got) != 1 || got[0].Settled() || got[0].Known != key("aa") || len(got[0].Candidates) != 2 {
		t.Errorf("open decisions = %+v", got)
	}

	none := neighbors.NewGraph(shared, list, now, neighbors.Options{})
	if got := none.Decisions(); len(got) != 0 {
		t.Errorf("a graph with nothing ambiguous has decisions: %+v", got)
	}
}

func TestGraphGivesAnEdgeTheSortedObserversOfEveryLinkThatMadeIt(t *testing.T) {
	observerA, observerB, observerC := key("e1"), key("e2"), key("e3")
	monday := resolvedLink(neighbors.FirstHop, "aa", "bb", 2)
	monday.ReceiverPrefix = "bb"
	monday.Observers = []string{observerB, observerC}
	tuesday := resolvedLink(neighbors.FirstHop, "aa", "bb", 1)
	tuesday.Day = tuesday.Day.AddDate(0, 0, 1)
	tuesday.ReceiverPrefix = "bb"
	tuesday.Observers = []string{observerA, observerB}
	back := resolvedLink(neighbors.MidHop, "bb", "aa", 1)
	back.SenderPrefix, back.ReceiverPrefix = "bb", "aa"
	silent := resolvedLink(neighbors.TraceHop, "aa", "cc", 1)
	silent.SenderPrefix, silent.ReceiverPrefix = "aa", "cc"

	g := neighbors.NewGraph([]neighbors.Link{monday, tuesday, back, silent},
		directory(relay("aa", 1, nil, nil), relay("bb", 1, nil, nil), relay("cc", 1, nil, nil)), now, neighbors.Options{})

	byPair := map[string][]string{}
	for _, e := range g.Edges() {
		byPair[e.A[:2]+e.B[:2]] = e.Observers
	}
	if want := []string{observerA, observerB, observerC}; !slices.Equal(byPair["aabb"], want) {
		t.Errorf("observers of aa-bb = %v, want %v", byPair["aabb"], want)
	}
	if len(byPair["aacc"]) != 0 {
		t.Errorf("observers of aa-cc = %v, want none: a trace has no observer", byPair["aacc"])
	}
}

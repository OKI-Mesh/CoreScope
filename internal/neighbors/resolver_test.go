package neighbors_test

import (
	"slices"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

func TestDirectoryOffersOnlyNodesThatCanBeAHop(t *testing.T) {
	zeroLat, zeroLon := at(0, 0)
	list := []nodes.Node{
		relay("aa11", 1, nil, nil), relay("aa22", 1, nil, nil), relay("AA33", 1, nil, nil),
		companion("aa44"), relay("aa55", 1, zeroLat, zeroLon), {PublicKey: key("aa66")},
	}
	d := neighbors.NewDirectory(list, []string{key("aa22")})

	if got := d.Candidates("aa"); !slices.Equal(got, []string{key("aa11"), key("aa33"), key("aa55")}) {
		t.Errorf("Candidates(aa) = %v", got)
	}
	if got := d.Candidates("AA11"); !slices.Equal(got, []string{key("aa11")}) {
		t.Errorf("Candidates(AA11) = %v", got)
	}
	if got := d.Candidates("aa44"); len(got) != 0 {
		t.Errorf("a companion is a candidate: %v", got)
	}
	for key, want := range map[string]bool{key("aa11"): true, key("aa22"): false, key("aa44"): false, key("aa66"): false, key("zz"): false} {
		if got := d.Relays(key); got != want {
			t.Errorf("Relays(%s) = %v, want %v", key[:4], got, want)
		}
	}
	if p := d.Position(key("aa55")); p != nil {
		t.Errorf("(0, 0) is a position: %+v", p)
	}
	if _, ok := d.Node(key("aa44")); !ok {
		t.Error("a companion is not in the directory")
	}
	if _, ok := d.Node(key("zz")); ok {
		t.Error("an unknown node is in the directory")
	}
}

func TestResolveNamesAUniquePrefixWithoutAGraph(t *testing.T) {
	r := neighbors.NewResolver(directory(relay("aa11", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil)), nil)
	got := r.Resolve("aa", nil, neighbors.AffinityOnly, now)
	if got != (neighbors.Choice{Node: key("aa11"), Method: neighbors.MethodUnique, Score: 1}) || !got.Found() {
		t.Errorf("unique = %+v", got)
	}
	none := r.Resolve("cc", nil, neighbors.AllTiers, now)
	if none.Found() || none.Method != neighbors.MethodNone {
		t.Errorf("no match = %+v", none)
	}
	if got := r.Resolve("bb", nil, neighbors.AffinityOnly, now); got.Found() || got.Method != neighbors.MethodNone {
		t.Errorf("an ambiguous hop with no evidence = %+v", got)
	}
}

func TestUniqueNamesAHopOnlyWhenOneNodeCanBeIt(t *testing.T) {
	r := neighbors.NewResolver(directory(
		relay("aa11", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil), companion("cc11"),
	), nil)
	if got, ok := r.Unique("aa"); !ok || got != key("aa11") {
		t.Errorf("Unique(aa) = %q, %v, want aa11", got, ok)
	}
	if got, ok := r.Unique("bb"); ok || got != "" {
		t.Errorf("Unique(bb) = %q, %v, want no node: two relays start with bb", got, ok)
	}
	if got, ok := r.Unique("bb22"); !ok || got != key("bb22") {
		t.Errorf("Unique(bb22) = %q, %v, want bb22: a longer prefix separates them", got, ok)
	}
	if got, ok := r.Unique("cc"); ok {
		t.Errorf("Unique(cc) = %q: a companion cannot be a hop", got)
	}
	if got, ok := r.Unique("dd"); ok {
		t.Errorf("Unique(dd) = %q: no node starts with dd", got)
	}
}

func TestUniquePubkeysSkipsAmbiguousHopsAndRepeats(t *testing.T) {
	r := neighbors.NewResolver(directory(
		relay("aa11", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil), relay("dd11", 1, nil, nil),
	), nil)
	got := r.UniquePubkeys([]string{"aa", "bb", "dd", "aa11", "ee", "dd"})
	want := []string{key("aa11"), key("dd11")}
	if !slices.Equal(got, want) {
		t.Errorf("UniquePubkeys = %v, want %v: bb is shared, ee is unknown, aa and dd repeat", got, want)
	}
	if got := r.UniquePubkeys(nil); len(got) != 0 {
		t.Errorf("UniquePubkeys(nil) = %v, want none", got)
	}
}

func TestResolvePrefersTheCandidateTheGraphConnectsToTheContext(t *testing.T) {
	list := directory(relay("cc00", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil))
	g := neighbors.NewGraph([]neighbors.Link{
		resolvedLink(neighbors.ZeroHop, "cc00", "bb11", 30),
		resolvedLink(neighbors.ZeroHop, "cc00", "bb22", 3),
	}, list, now, neighbors.Options{})
	r := neighbors.NewResolver(list, g)

	got := r.Resolve("bb", []string{key("cc00")}, neighbors.AffinityOnly, now)
	if got.Node != key("bb11") || got.Method != neighbors.MethodAffinity || got.Score <= 0 {
		t.Errorf("affinity = %+v", got)
	}
	if got := r.Resolve("bb", []string{key("CC00")}, neighbors.AffinityOnly, now); got.Node != key("bb11") {
		t.Errorf("a context key in upper case = %+v", got)
	}
	if got := r.Resolve("bb", nil, neighbors.AffinityOnly, now); got.Found() {
		t.Errorf("no context still resolved: %+v", got)
	}
}

func TestResolveNeedsAClearWinnerAndEnoughTransmissionsForAffinity(t *testing.T) {
	list := directory(relay("cc00", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil))
	for name, links := range map[string][]neighbors.Link{
		"too close":      {resolvedLink(neighbors.ZeroHop, "cc00", "bb11", 30), resolvedLink(neighbors.ZeroHop, "cc00", "bb22", 20)},
		"too few":        {resolvedLink(neighbors.ZeroHop, "cc00", "bb11", 2)},
		"only ambiguous": {openReceiver("cc00", "bb", 40, "bb11", "bb22")},
	} {
		g := neighbors.NewGraph(links, list, now, neighbors.Options{})
		got := neighbors.NewResolver(list, g).Resolve("bb", []string{key("cc00")}, neighbors.AffinityOnly, now)
		if got.Found() {
			t.Errorf("%s: resolved %+v", name, got)
		}
	}
}

func TestResolveFallsBackToPositionThenAdvertsOnlyWhenAllTiersAreAllowed(t *testing.T) {
	ctxLat, ctxLon := at(50.0, 4.0)
	nearLat, nearLon := at(50.1, 4.1)
	farLat, farLon := at(52.0, 6.0)
	located := directory(relay("cc00", 1, ctxLat, ctxLon), relay("bb11", 9, farLat, farLon), relay("bb22", 1, nearLat, nearLon), relay("bb33", 20, nil, nil))
	r := neighbors.NewResolver(located, nil)
	if got := r.Resolve("bb", []string{key("cc00")}, neighbors.AllTiers, now); got.Node != key("bb22") || got.Method != neighbors.MethodGeo {
		t.Errorf("geo = %+v", got)
	}
	if got := r.Resolve("bb", []string{key("cc00")}, neighbors.AffinityOnly, now); got.Found() {
		t.Errorf("AffinityOnly guessed from position: %+v", got)
	}

	noContext := directory(relay("bb11", 9, farLat, farLon), relay("bb22", 9, nearLat, nearLon), relay("bb33", 20, nil, nil))
	r = neighbors.NewResolver(noContext, nil)
	if got := r.Resolve("bb", nil, neighbors.AllTiers, now); got.Node != key("bb11") || got.Method != neighbors.MethodGPS {
		t.Errorf("gps preference (tie goes to the smaller key) = %+v", got)
	}

	bare := directory(relay("bb11", 4, nil, nil), relay("bb22", 7, nil, nil), relay("bb33", 7, nil, nil))
	r = neighbors.NewResolver(bare, nil)
	if got := r.Resolve("bb", nil, neighbors.AllTiers, now); got.Node != key("bb22") || got.Method != neighbors.MethodObservationCount {
		t.Errorf("observation count = %+v", got)
	}
}

func TestResolveIgnoresContextNodesThatDoNotRelayWhenLookingForPosition(t *testing.T) {
	ctxLat, ctxLon := at(50.0, 4.0)
	nearLat, nearLon := at(50.1, 4.1)
	farLat, farLon := at(52.0, 6.0)
	list := directory(companionAt("cc00", ctxLat, ctxLon), relay("bb11", 9, farLat, farLon), relay("bb22", 1, nearLat, nearLon))
	got := neighbors.NewResolver(list, nil).Resolve("bb", []string{key("cc00")}, neighbors.AllTiers, now)
	if got.Method != neighbors.MethodGPS || got.Node != key("bb11") {
		t.Errorf("a companion's position steered the pick: %+v", got)
	}
}

func companionAt(prefix string, lat, lon *float64) nodes.Node {
	n := companion(prefix)
	n.Lat, n.Lon = lat, lon
	return n
}

func TestAmongDropsCandidatesThatCannotBeAHopAnyMore(t *testing.T) {
	list := neighbors.NewDirectory([]nodes.Node{relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil), companion("bb33")}, []string{key("bb22")})
	r := neighbors.NewResolver(list, nil)
	got := r.Among([]string{key("bb11"), key("bb22"), key("bb33"), key("zz")}, nil, neighbors.AffinityOnly, now)
	if got.Node != key("bb11") || got.Method != neighbors.MethodUnique {
		t.Errorf("Among = %+v", got)
	}
	if got := r.Among(nil, nil, neighbors.AllTiers, now); got.Found() {
		t.Errorf("no candidates = %+v", got)
	}
}

func TestPathResolvesEachHopNextToTheOneBeforeAndNeverRevisitsANode(t *testing.T) {
	list := directory(relay("0f", 1, nil, nil), relay("aa11", 1, nil, nil), relay("aa22", 1, nil, nil),
		relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil), relay("cc11", 1, nil, nil))
	g := neighbors.NewGraph([]neighbors.Link{
		resolvedLink(neighbors.FirstHop, "0f", "aa11", 20),
		resolvedLink(neighbors.MidHop, "aa11", "bb22", 20),
		resolvedLink(neighbors.MidHop, "aa22", "bb11", 20),
	}, list, now, neighbors.Options{})
	r := neighbors.NewResolver(list, g)

	got := r.Path([]string{"aa", "bb", "cc11", "aa11"}, key("0F"), neighbors.AffinityOnly, now)
	want := []string{key("aa11"), key("bb22"), key("cc11"), ""}
	if !slices.Equal(got, want) {
		t.Errorf("Path = %v, want %v", got, want)
	}
}

func TestPathLeavesLaterAmbiguousHopsOpenOnceTheChainBreaks(t *testing.T) {
	list := directory(relay("0f", 1, nil, nil), relay("aa11", 1, nil, nil), relay("aa22", 1, nil, nil), relay("bb11", 1, nil, nil), relay("bb22", 1, nil, nil))
	g := neighbors.NewGraph([]neighbors.Link{
		resolvedLink(neighbors.MidHop, "aa11", "bb11", 20),
		resolvedLink(neighbors.MidHop, "aa22", "bb11", 20),
	}, list, now, neighbors.Options{})
	got := neighbors.NewResolver(list, g).Path([]string{"aa", "bb"}, key("0f"), neighbors.AffinityOnly, now)
	if !slices.Equal(got, []string{"", ""}) {
		t.Errorf("Path = %v, want nothing resolved", got)
	}
	if got := neighbors.NewResolver(list, g).Path(nil, key("0f"), neighbors.AllTiers, now); len(got) != 0 {
		t.Errorf("empty path = %v", got)
	}
}

func TestPathPicksTheOnlyCandidateLeftAfterSetAsideNodesOnThePath(t *testing.T) {
	list := directory(relay("0f", 1, nil, nil), relay("aa11", 1, nil, nil), relay("0f22", 1, nil, nil))
	got := neighbors.NewResolver(list, nil).Path([]string{"aa11", "0f"}, key("0f"), neighbors.AffinityOnly, now)
	if !slices.Equal(got, []string{key("aa11"), key("0f22")}) {
		t.Errorf("Path = %v", got)
	}
}

func TestDirectoryMatchingKeepsListenersThatCandidatesDrops(t *testing.T) {
	list := []nodes.Node{relay("aa11", 1, nil, nil), relay("aa22", 1, nil, nil), companion("aa44")}
	d := neighbors.NewDirectory(list, []string{key("aa22")})

	if got := d.Matching("aa"); !slices.Equal(got, []string{key("aa11"), key("aa22")}) {
		t.Errorf("Matching(aa) = %v, want both relays, the listener included and the companion left out", got)
	}
	if got := d.Candidates("aa"); !slices.Equal(got, []string{key("aa11")}) {
		t.Errorf("Candidates(aa) = %v, want the listener left out", got)
	}
	if got := d.Matching("AA2"); len(got) != 0 {
		t.Errorf("an odd-length hop names a node: %v", got)
	}
	if got := d.Matching("AA22"); !slices.Equal(got, []string{key("aa22")}) {
		t.Errorf("Matching(AA22) = %v, want the match whatever the case", got)
	}
}

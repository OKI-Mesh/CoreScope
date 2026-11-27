package transmissions_test

import (
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// resolver only resolves the exact tokens it is told are unique.
func resolver(unique map[string]string) func(string) string {
	return func(tok string) string {
		if pk, ok := unique[tok]; ok {
			return pk
		}
		return "" // ambiguous or unknown: skipped
	}
}

func TestAttributeDirections_PredecessorAndSuccessor(t *testing.T) {
	// path A(aa) -> N(01fa) -> B(bb): we hear A, B hears us.
	unique := map[string]string{"AA": "aa00", "BB": "bb00"}
	rows := []transmissions.PathRow{{
		Observer: "obs1", PayloadType: 5,
		Path: []string{"AA", "01FA", "BB"},
	}}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b", resolver(unique))
	if d.We["aa00"] != 1 {
		t.Fatalf("we_hear[aa00]=%d want 1", d.We["aa00"])
	}
	if d.They["bb00"] != 1 {
		t.Fatalf("they_hear[bb00]=%d want 1", d.They["bb00"])
	}
	if d.Relay != 1 {
		t.Fatalf("relay=%d want 1", d.Relay)
	}
}

func TestAttributeDirections_LastHopObserverAndAdvertFirstHop(t *testing.T) {
	rows := []transmissions.PathRow{
		// N is last hop → observer heard us directly (+snr).
		{Observer: "obsx", PayloadType: 5, Path: []string{"AA", "01FA"}, SNR: 4.0, SNRValid: true},
		// N is first hop of an ADVERT (type 4) → we heard the originator.
		{Observer: "obsy", PayloadType: 4, From: "origin1", Path: []string{"01FA", "CC"}},
	}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b",
		resolver(map[string]string{"CC": "cc00"}))
	if a, ok := d.Observers["obsx"]; !ok || a.Count != 1 {
		t.Fatalf("observer obsx not counted")
	}
	if a := d.Observers["obsx"]; a.SNRCount != 1 || a.SNRSum != 4.0 {
		t.Fatalf("observer snr not aggregated")
	}
	if d.They["obsx"] != 1 {
		t.Fatalf("they_hear[obsx]=%d want 1", d.They["obsx"])
	}
	if d.We["origin1"] != 1 {
		t.Fatalf("we_hear[origin1]=%d want 1 (advert first-hop)", d.We["origin1"])
	}
	if d.They["cc00"] != 1 {
		t.Fatalf("they_hear[cc00]=%d want 1 (successor)", d.They["cc00"])
	}
}

func TestAttributeDirections_AmbiguousSkippedAndSelfIgnored(t *testing.T) {
	// No observer, so the last-hop observer branch can't fire — this isolates
	// the resolve logic. ZZ is unresolved (ambiguous → skipped); the trailing
	// 01FA resolves to self (ourPK) and must be ignored as a successor.
	rows := []transmissions.PathRow{{Observer: "", PayloadType: 5, Path: []string{"ZZ", "01FA", "01FA"}}}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b",
		resolver(map[string]string{"01FA": "01fa326b"}))
	if len(d.We) != 0 || len(d.They) != 0 {
		t.Fatalf("ambiguous/self should yield no edges, got we=%v they=%v", d.We, d.They)
	}
}

func TestAttributeDirections_LastHopWithObserverCountsObserver(t *testing.T) {
	// Guards the case the previous test deliberately excludes: when our token is
	// the last hop AND an observer is present, that observer heard us directly.
	rows := []transmissions.PathRow{{Observer: "obs1", PayloadType: 5, Path: []string{"ZZ", "01FA"}}}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b",
		resolver(map[string]string{}))
	if a, ok := d.Observers["obs1"]; d.They["obs1"] != 1 || !ok || a.Count != 1 {
		t.Fatalf("last-hop observer should be counted, got they=%v", d.They)
	}
}

func TestAttributeDirections_NonAdvertFirstHopNotCredited(t *testing.T) {
	// Our token is the FIRST hop but payloadType is NOT an advert. The
	// fromPubkey must NOT be credited as we_hear (only adverts carry a
	// trustworthy originator → first-hop relationship). Guards the
	// `payloadType == PayloadADVERT` condition on the first-hop branch.
	rows := []transmissions.PathRow{{
		Observer: "obs1", PayloadType: 5, From: "origin1",
		Path: []string{"01FA", "BB"},
	}}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b",
		resolver(map[string]string{"BB": "bb00"}))
	if d.We["origin1"] != 0 {
		t.Fatalf("non-advert first hop must not credit we_hear[origin1], got %d", d.We["origin1"])
	}
	if len(d.We) != 0 {
		t.Fatalf("expected no we_hear edges, got %v", d.We)
	}
	if d.They["bb00"] != 1 { // successor still counts
		t.Fatalf("they_hear[bb00]=%d want 1", d.They["bb00"])
	}
}

func TestAttributeDirections_ObserverAggregatesAcrossRows(t *testing.T) {
	// Same observer on the last hop across multiple rows: count and SNR must
	// accumulate, not overwrite.
	rows := []transmissions.PathRow{
		{Observer: "obs1", PayloadType: 5, Path: []string{"AA", "01FA"}, SNR: 2.0, SNRValid: true},
		{Observer: "obs1", PayloadType: 5, Path: []string{"BB", "01FA"}, SNR: 6.0, SNRValid: true},
	}
	d := transmissions.AttributeDirections(rows, map[string]bool{"01FA": true}, "01fa326b", resolver(nil))
	a, ok := d.Observers["obs1"]
	if !ok || a.Count != 2 {
		t.Fatalf("observer count should aggregate to 2, got %+v", a)
	}
	if a.SNRCount != 2 || a.SNRSum != 8.0 {
		t.Fatalf("snr should aggregate (n=2,sum=8), got n=%d sum=%v", a.SNRCount, a.SNRSum)
	}
	if d.They["obs1"] != 2 {
		t.Fatalf("they_hear[obs1]=%d want 2", d.They["obs1"])
	}
}

func TestAttributeDirections_LowercaseTokensAndPaths(t *testing.T) {
	ourTokens := map[string]bool{"1000": true}
	resolve := func(tok string) string {
		switch tok {
		case "aaaa":
			return "pk-a"
		case "bbbb":
			return "pk-b"
		}
		return ""
	}
	rows := []transmissions.PathRow{
		{Observer: "obs1", From: "pk-from", PayloadType: types.PayloadADVERT, Path: []string{"aaaa", "1000", "bbbb"}},
		{Observer: "obs1", From: "pk-from", PayloadType: types.PayloadADVERT, Path: []string{"1000"}, SNR: 5, SNRValid: true},
		{Observer: "obs2", From: "pk-from", PayloadType: types.PayloadADVERT, Path: []string{"cccc"}},
	}

	d := transmissions.AttributeDirections(rows, ourTokens, "pk-self", resolve)

	if d.Relay != 2 {
		t.Errorf("relay = %d, want 2", d.Relay)
	}
	if d.We["pk-a"] != 1 || d.We["pk-from"] != 1 {
		t.Errorf("we = %v, want pk-a:1 and pk-from:1", d.We)
	}
	if d.They["pk-b"] != 1 || d.They["obs1"] != 1 {
		t.Errorf("they = %v, want pk-b:1 and obs1:1", d.They)
	}
	got := d.Observers["obs1"]
	if got.Count != 1 || got.SNRCount != 1 || got.SNRSum != 5 {
		t.Errorf("obs[obs1] = %+v, want count 1, snrN 1, snrSum 5", got)
	}
	if _, ok := d.Observers["obs2"]; ok {
		t.Errorf("obs2 appeared in obs though its path never touched our token")
	}
}

func directory(t *testing.T, keys ...string) *neighbors.Directory {
	t.Helper()
	list := make([]nodes.Node, len(keys))
	for i, key := range keys {
		role := types.RoleRepeater
		list[i] = nodes.Node{PublicKey: key, Role: &role}
	}
	return neighbors.NewDirectory(list, nil)
}

func TestReliableTokensAreTheUniquePrefixesOfARelay(t *testing.T) {
	// "01fa" is unique, "01" is shared with the other relay.
	d := directory(t, "01fa326b0000", "0188aaaa0000")
	tokens := transmissions.ReliableTokens("01fa326b0000", d)
	if !tokens["01FA"] {
		t.Fatalf("expected 01FA reliable, got %v", tokens)
	}
	if tokens["01"] {
		t.Fatalf("1-byte 01 must be excluded (collision), got %v", tokens)
	}
}

func TestReliableTokensGiveACompanionNoneWhenItsPrefixPointsAtARelay(t *testing.T) {
	// The directory holds only relays. A companion whose prefix uniquely matches an
	// unrelated relay must get no reliable tokens, or that relay's traffic would be
	// credited to the companion.
	relay := "aa11000000000000"
	d := directory(t, relay)
	companion := "aa11ffff00000000" // shares 2-byte "aa11" with the relay, differs at byte 3
	if tokens := transmissions.ReliableTokens(companion, d); len(tokens) != 0 {
		t.Fatalf("companion must get no reliable tokens, got %v", tokens)
	}
	if !transmissions.ReliableTokens(relay, d)["AA11"] {
		t.Fatalf("relay should keep its own AA11 token")
	}
}

func TestReliableTokensFallBackToThreeBytesWhenTwoCollide(t *testing.T) {
	// Two relays share "01fa" and diverge at byte 3, so 6 hex characters is the
	// shortest unique token.
	d := directory(t, "01fa32000000", "01fa99000000")
	tokens := transmissions.ReliableTokens("01fa32000000", d)
	if tokens["01FA"] {
		t.Fatalf("2-byte 01FA collides here and must be excluded, got %v", tokens)
	}
	if !tokens["01FA32"] {
		t.Fatalf("expected 3-byte 01FA32 reliable token, got %v", tokens)
	}
}

func TestReliableTokensOfNoDirectoryAreNone(t *testing.T) {
	if tokens := transmissions.ReliableTokens("01fa326b0000", nil); len(tokens) != 0 {
		t.Fatalf("tokens = %v, want none", tokens)
	}
}

func TestUniqueResolverNamesAHopOnlyWhenOneRelayStartsWithIt(t *testing.T) {
	d := directory(t, "aa11000000000000", "aa22000000000000", "bb33000000000000")
	resolve := transmissions.UniqueResolver(d)
	for hop, want := range map[string]string{
		"BB33": "bb33000000000000",
		"aa11": "aa11000000000000",
		"AA":   "", // two relays start with it
		"cc":   "", // none does
	} {
		if got := resolve(hop); got != want {
			t.Errorf("resolve(%q) = %q, want %q", hop, got, want)
		}
	}
	if got := transmissions.UniqueResolver(nil)("aa11"); got != "" {
		t.Errorf("a resolver without a directory named %q", got)
	}
}

func TestUniqueResolverIgnoresAListenerThatSharesThePrefix(t *testing.T) {
	role := types.RoleRepeater
	list := []nodes.Node{
		{PublicKey: "aa11000000000000", Role: &role},
		{PublicKey: "aa22000000000000", Role: &role},
	}
	resolve := transmissions.UniqueResolver(neighbors.NewDirectory(list, []string{"aa22000000000000"}))
	if got := resolve("aa"); got != "aa11000000000000" {
		t.Fatalf("resolve(aa) = %q, want the one relay left: the other is a listener", got)
	}
}

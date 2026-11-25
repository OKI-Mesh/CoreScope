package scopes

import (
	"slices"
	"testing"
	"time"
)

func TestParseWindowAcceptsOnlyTheThreeWindows(t *testing.T) {
	for in, want := range map[string]time.Duration{"1h": time.Hour, "24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour} {
		w, ok := ParseWindow(in)
		if !ok || w.Lookback() != want {
			t.Errorf("ParseWindow(%q) = %q, %v with lookback %v, want lookback %v", in, w, ok, w.Lookback(), want)
		}
	}
	for _, in := range []string{"", "30d", "1d", "1w", "24H"} {
		if _, ok := ParseWindow(in); ok {
			t.Errorf("ParseWindow(%q) accepted", in)
		}
	}
}

func forwarded(scopes ...string) *Forwarding {
	f := &Forwarding{Scopes: map[string]*Observation{}}
	for _, name := range scopes {
		f.Scopes[name] = &Observation{Scope: name, Packets: 3}
	}
	return f
}

func TestNewRepeaterAuditsSeparatesObservedNotObservedAndUndeclared(t *testing.T) {
	const target = "aa" + "11111111111111111111111111111111111111111111111111111111111111"
	declared := []Declaration{{Target: target, Regions: []string{"#be", "nl", "*"}}}
	forwarding := map[string]*Forwarding{target: forwarded("be", "uk")}

	got := NewRepeaterAudits(declared, forwarding, nil)
	if len(got) != 1 {
		t.Fatalf("got %d audits, want 1", len(got))
	}
	a := got[0]
	if !slices.Equal(a.NotObserved, []string{"nl"}) {
		t.Errorf("NotObserved = %v, want [nl]", a.NotObserved)
	}
	if len(a.Undeclared) != 1 || a.Undeclared[0].Scope != "uk" {
		t.Errorf("Undeclared = %+v, want [uk]", a.Undeclared)
	}
	if a.WildcardContradiction() {
		t.Error("WildcardContradiction with a declared wildcard")
	}
}

func TestNewRepeaterAuditsLowercasesTheTargetAndReportsNoForwarding(t *testing.T) {
	got := NewRepeaterAudits([]Declaration{{Target: "AABB", Regions: []string{"be"}}}, nil, nil)
	if got[0].Declaration.Target != "aabb" {
		t.Errorf("Target = %q, want aabb", got[0].Declaration.Target)
	}
	if !slices.Equal(got[0].NotObserved, []string{"be"}) || got[0].Undeclared == nil || got[0].Evidence == nil {
		t.Errorf("got %+v, want be not observed and non-nil collections", got[0])
	}
}

func TestNewRepeaterAuditsVerifiesARegionFromTheRepeatersOwnUnmatchedPackets(t *testing.T) {
	const target = "bb" + "22222222222222222222222222222222222222222222222222222222222222"
	verifier := NewVerifier([]Candidate{{ID: 1, RawHex: realTransportFloodPacket}, {ID: 2, RawHex: realTransportFloodPacket}})
	declared := []Declaration{{Target: target, Regions: []string{"fm-112", "behss"}}}
	f := forwarded()
	f.UnmatchedPackets, f.UnmatchedTxIDs = 2, []int64{1, 2}

	a := NewRepeaterAudits(declared, map[string]*Forwarding{target: f}, verifier)[0]
	if !slices.Equal(a.NotObserved, []string{"behss"}) {
		t.Errorf("NotObserved = %v, want [behss]: fm-112 has two corroborating packets", a.NotObserved)
	}
	if a.Evidence["fm-112"] != 2 {
		t.Errorf("Evidence = %v, want fm-112:2", a.Evidence)
	}
	if a.UnmatchedPackets != 2 || a.UnmatchedSampled != 2 {
		t.Errorf("unmatched %d sampled %d, want 2 and 2", a.UnmatchedPackets, a.UnmatchedSampled)
	}

	without := NewRepeaterAudits(declared, map[string]*Forwarding{target: f}, nil)[0]
	if !slices.Equal(without.NotObserved, []string{"fm-112", "behss"}) {
		t.Errorf("without a verifier NotObserved = %v, want both", without.NotObserved)
	}
}

func TestWildcardContradictionNeedsUnscopedTrafficAndNoDeclaredWildcard(t *testing.T) {
	a := RepeaterAudit{Declaration: Declaration{Regions: []string{"be"}}, UnscopedPackets: 1}
	if !a.WildcardContradiction() {
		t.Error("unscoped traffic with no declared wildcard is a contradiction")
	}
	a.Declaration.Regions = []string{"be", "*"}
	if a.WildcardContradiction() {
		t.Error("a declared wildcard is not a contradiction")
	}
	a.Declaration.Regions, a.UnscopedPackets = []string{"be"}, 0
	if a.WildcardContradiction() {
		t.Error("no unscoped traffic is not a contradiction")
	}
}

func TestMoreUrgentThanRanksMissingRegionsThenContradictionThenUndeclared(t *testing.T) {
	missingTwo := RepeaterAudit{NotObserved: []string{"a", "b"}}
	missingOne := RepeaterAudit{NotObserved: []string{"a"}}
	contradiction := RepeaterAudit{UnscopedPackets: 1}
	undeclared := RepeaterAudit{Undeclared: []Observation{{Scope: "x"}}}
	clean := RepeaterAudit{}

	order := []RepeaterAudit{missingTwo, missingOne, contradiction, undeclared, clean}
	for i := range order {
		for j := range order {
			if got, want := order[i].MoreUrgentThan(order[j]), i < j; got != want {
				t.Errorf("order[%d].MoreUrgentThan(order[%d]) = %v, want %v", i, j, got, want)
			}
		}
	}
}

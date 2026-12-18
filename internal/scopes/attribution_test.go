package scopes_test

import (
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

var (
	pubkeyA = "1a2b" + strings.Repeat("11", 30)
	pubkeyB = "1a2b" + strings.Repeat("22", 30) // shares pubkeyA's first four hex characters
	hopTime = time.Date(2026, time.September, 1, 12, 0, 0, 0, time.UTC)
)

func namedHop(tx int64, hop, region string) scopes.Hop {
	return scopes.Hop{TxID: tx, Hop: hop, Match: scopes.ReasonUnique, ScopeName: region, FirstSeen: hopTime}
}

func unscopedHop(tx int64, hop string) scopes.Hop {
	return scopes.Hop{TxID: tx, Hop: hop, FirstSeen: hopTime}
}

func unmatchedHop(tx int64, hop string) scopes.Hop {
	return scopes.Hop{TxID: tx, Hop: hop, Match: scopes.ReasonNone, FirstSeen: hopTime}
}

func TestAttributeCreditsAHopToItsOnlyTarget(t *testing.T) {
	got := scopes.Attribute([]scopes.Hop{namedHop(1, pubkeyA[:4], "#be")}, []string{pubkeyA})
	f := got[pubkeyA]
	if f == nil || f.Scopes["be"] == nil || f.Scopes["be"].Packets != 1 {
		t.Fatalf("want the hop attributed to the sole matching target, got %+v", got)
	}
	if f.AmbiguousHops != 0 {
		t.Errorf("AmbiguousHops = %d, want 0", f.AmbiguousHops)
	}
}

// A hop at a prefix two targets share is credited to neither, and both count it,
// so a row can say its not-observed region might be a prefix collision.
func TestAttributeAmbiguousHopCreditsNeitherTarget(t *testing.T) {
	targets := []string{pubkeyA, pubkeyB}
	got := scopes.Attribute([]scopes.Hop{namedHop(1, pubkeyA[:4], "#be")}, targets)
	for _, pk := range targets {
		f := got[pk]
		if f == nil {
			t.Fatalf("%s: want a result to carry the ambiguity counter, got none", pk)
		}
		if len(f.Scopes) != 0 || f.UnscopedPackets != 0 {
			t.Errorf("%s: %+v, want nothing attributed", pk, f)
		}
		if f.AmbiguousHops != 1 {
			t.Errorf("%s: AmbiguousHops = %d, want 1", pk, f.AmbiguousHops)
		}
	}
}

// Attribution keys on the hop's own length: at eight characters the two targets
// no longer collide.
func TestAttributeResolvesALongerHopByItsOwnLength(t *testing.T) {
	other := pubkeyA[:4] + strings.Repeat("33", 30)
	got := scopes.Attribute([]scopes.Hop{namedHop(1, pubkeyA[:8], "#be")}, []string{pubkeyA, other})
	if f := got[pubkeyA]; f == nil || f.Scopes["be"] == nil || f.Scopes["be"].Packets != 1 || f.AmbiguousHops != 0 {
		t.Fatalf("want the 8-character hop credited to its sole target, got %+v", got)
	}
	if f := got[other]; f != nil && (len(f.Scopes) != 0 || f.AmbiguousHops != 0) {
		t.Errorf("other = %+v, want no attribution and no ambiguity", f)
	}
}

func TestAttributeCountsOneTransmissionOncePerTarget(t *testing.T) {
	hops := []scopes.Hop{
		namedHop(1, pubkeyA[:4], "#be"),
		namedHop(1, pubkeyA[:6], "#be"),
	}
	got := scopes.Attribute(hops, []string{pubkeyA})
	if n := got[pubkeyA].Scopes["be"].Packets; n != 1 {
		t.Errorf("Packets = %d, want 1: one transmission matched on two of its hops", n)
	}
}

func TestAttributeSeparatesUnscopedFromUnmatched(t *testing.T) {
	hops := []scopes.Hop{unscopedHop(1, pubkeyA[:4]), unmatchedHop(2, pubkeyA[:4]), unmatchedHop(2, pubkeyA[:6])}
	f := scopes.Attribute(hops, []string{pubkeyA})[pubkeyA]
	if f.UnscopedPackets != 1 {
		t.Errorf("UnscopedPackets = %d, want 1", f.UnscopedPackets)
	}
	if f.UnmatchedPackets != 1 {
		t.Errorf("UnmatchedPackets = %d, want 1: one transmission seen on two hops", f.UnmatchedPackets)
	}
	if len(f.Scopes) != 0 {
		t.Errorf("Scopes = %+v, want none: unmatched and unscoped name no region", f.Scopes)
	}
	if len(f.UnmatchedTxIDs) != 1 || f.UnmatchedTxIDs[0] != 2 {
		t.Errorf("UnmatchedTxIDs = %v, want [2]", f.UnmatchedTxIDs)
	}
}

func TestAttributeBoundsTheUnmatchedEvidenceButNotTheCount(t *testing.T) {
	var hops []scopes.Hop
	for tx := int64(1); tx <= scopes.MaxPacketsPerTarget+10; tx++ {
		hops = append(hops, unmatchedHop(tx, pubkeyA[:4]))
	}
	f := scopes.Attribute(hops, []string{pubkeyA})[pubkeyA]
	if f.UnmatchedPackets != scopes.MaxPacketsPerTarget+10 {
		t.Errorf("UnmatchedPackets = %d, want the honest total %d", f.UnmatchedPackets, scopes.MaxPacketsPerTarget+10)
	}
	if len(f.UnmatchedTxIDs) != scopes.MaxPacketsPerTarget {
		t.Errorf("len(UnmatchedTxIDs) = %d, want the cap %d", len(f.UnmatchedTxIDs), scopes.MaxPacketsPerTarget)
	}
}

func TestAttributeTracksFirstAndLastSeen(t *testing.T) {
	early, late := hopTime.Add(-time.Hour), hopTime.Add(time.Hour)
	a, b := namedHop(1, pubkeyA[:4], "#be"), namedHop(2, pubkeyA[:4], "#be")
	a.FirstSeen, b.FirstSeen = late, early
	o := scopes.Attribute([]scopes.Hop{a, b}, []string{pubkeyA})[pubkeyA].Scopes["be"]
	if !o.FirstSeen.Equal(early) || !o.LastSeen.Equal(late) {
		t.Errorf("FirstSeen %v LastSeen %v, want %v and %v", o.FirstSeen, o.LastSeen, early, late)
	}
}

func TestAttributeIgnoresHopsThatNameNoTarget(t *testing.T) {
	got := scopes.Attribute([]scopes.Hop{namedHop(1, "ffff", "#be")}, []string{pubkeyA})
	if len(got) != 0 {
		t.Errorf("got %+v, want nothing", got)
	}
}

func TestPrefixesCoverEveryEvenLengthFromTheFloor(t *testing.T) {
	got := scopes.Prefixes([]string{"aabbccdd"})
	want := map[string]bool{"aabb": true, "aabbcc": true, "aabbccdd": true}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %d prefixes", got, len(want))
	}
	for _, p := range got {
		if !want[p] {
			t.Errorf("unexpected prefix %q", p)
		}
	}
}

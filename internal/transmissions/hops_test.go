package transmissions_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
)

func linkBetween(sender, receiver string) neighbors.Link {
	return neighbors.Link{
		Day: now.Truncate(24 * time.Hour), Kind: neighbors.FirstHop, Sender: sender, Receiver: receiver,
		Transmissions: 12, Observations: 12, FirstSeen: now, LastSeen: now,
	}
}

func TestStrictHopAtResolvesAHopWithOneCandidate(t *testing.T) {
	a := transmissions.NewHopAttributor(relays(), nil)
	pk, end, ok := a.StrictHopAt(`["A433","BB11"]`, 1, "bb11", "")
	if !ok || pk != unique {
		t.Fatalf("StrictHopAt = %q, ok %v, want %q", pk, ok, unique)
	}
	if want := len(`["A433","BB11"`); end != want {
		t.Errorf("end = %d, want %d", end, want)
	}
}

func TestStrictHopAtReportsNoHopWhenThePathHasNoSuchIndexOrADifferentPrefix(t *testing.T) {
	a := transmissions.NewHopAttributor(relays(), nil)
	if _, _, ok := a.StrictHopAt(`["A433"]`, 1, "bb11", ""); ok {
		t.Error("a path with one hop answered for index 1")
	}
	if _, _, ok := a.StrictHopAt(`["A433","BB11"]`, 1, "cc22", ""); ok {
		t.Error("a hop with another prefix answered")
	}
}

func TestStrictHopAtNeedsAGraphNeighborOfThePreviousHopToSettleACollision(t *testing.T) {
	directory := relays()
	path := `["BB11","A4"]`
	without := transmissions.NewHopAttributor(directory, nil)
	if pk, _, ok := without.StrictHopAt(path, 1, "a4", ""); !ok || pk != "" {
		t.Fatalf("without a graph, StrictHopAt = %q ok %v, want unresolved", pk, ok)
	}
	graph := neighbors.NewGraph([]neighbors.Link{linkBetween(unique, collideB)}, directory, now, neighbors.Options{})
	with := transmissions.NewHopAttributor(directory, graph)
	if pk, _, ok := with.StrictHopAt(path, 1, "a4", ""); !ok || pk != collideB {
		t.Fatalf("with the graph, StrictHopAt = %q ok %v, want %q", pk, ok, collideB)
	}
}

func TestStrictHopAtNeverVisitsANodeTwice(t *testing.T) {
	directory := relays()
	graph := neighbors.NewGraph([]neighbors.Link{linkBetween(unique, collideB)}, directory, now, neighbors.Options{})
	a := transmissions.NewHopAttributor(directory, graph)
	// The originator is the only neighbor of BB11 among the A4 relays, but it is
	// already on the path, so the hop stays unresolved.
	if pk, _, ok := a.StrictHopAt(`["BB11","A4"]`, 1, "a4", collideB); !ok || pk != "" {
		t.Fatalf("StrictHopAt = %q ok %v, want unresolved: the node is the originator", pk, ok)
	}
}

func TestHopAttributorCandidatesAreLowercaseAndSkipListeners(t *testing.T) {
	a := transmissions.NewHopAttributor(relays(collideA), nil)
	got := a.Candidates("A4")
	if len(got) != 1 || got[0] != collideB {
		t.Fatalf("Candidates(A4) = %v, want only %q: collideA is a listener", got, collideB)
	}
	if got := transmissions.NewHopAttributor(nil, nil).Candidates("A4"); len(got) != 0 {
		t.Fatalf("Candidates without a directory = %v", got)
	}
}

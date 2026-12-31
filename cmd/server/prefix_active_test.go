package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestCandidateKeysSkipNodesNotHeardSinceActiveSince(t *testing.T) {
	cutoff := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	live := "ab12" + strings.Repeat("0", 60)
	dead := "ab34" + strings.Repeat("0", 60)
	pm := buildPrefixMap([]nodeInfo{
		{PublicKey: live, Role: types.RoleRepeater, LastSeen: cutoff.Add(time.Hour)},
		{PublicKey: dead, Role: types.RoleRepeater, LastSeen: cutoff.Add(-time.Hour)},
	})

	if got := pm.candidateKeys("ab"); len(got) != 2 {
		t.Fatalf("with no activeSince both nodes are candidates, got %v", got)
	}

	pm.activeSince = cutoff
	if got := pm.candidateKeys("ab"); !slices.Equal(got, []string{live}) {
		t.Errorf("candidates for ab = %v, want only the node heard since the cutoff", got)
	}
	if got := pm.candidateKeys("ab34"); len(got) != 0 {
		t.Errorf("a hop that only a silent node matches has no candidate, got %v", got)
	}
	if got := pm.matchingKeys("ab34"); len(got) != 1 {
		t.Errorf("matchingKeys must still list the silent node, because the blacklist check needs it, got %v", got)
	}
}

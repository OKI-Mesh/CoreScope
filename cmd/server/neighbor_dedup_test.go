package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// ─── API dedup tests ───────────────────────────────────────────────────────────

// Test 4: API dedup merges unresolved prefix with resolved pubkey in response.
func TestDedupPrefixEntries_MergesUnresolved(t *testing.T) {
	pk := "b0b1eeeeb0b1eeee"
	name := "NodeB"
	entries := []api.NeighborEntry{
		{
			Pubkey:    nil, // unresolved
			Prefix:    "b0",
			Count:     207,
			LastSeen:  types.WireTimeSeconds{Time: time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)},
			Observers: []string{"obs1"},
			Ambiguous: true,
		},
		{
			Pubkey:    &pk,
			Prefix:    "b0b1",
			Name:      &name,
			Count:     1,
			LastSeen:  types.WireTimeSeconds{Time: time.Date(2026, 4, 9, 12, 0, 0, 0, time.UTC)},
			Observers: []string{"obs2"},
		},
	}

	result := dedupPrefixEntries(entries)

	if len(result) != 1 {
		t.Fatalf("expected 1 entry after dedup, got %d", len(result))
	}
	if result[0].Pubkey == nil || *result[0].Pubkey != pk {
		t.Error("expected resolved entry to remain")
	}
	if result[0].Count != 208 { // 1 + 207
		t.Errorf("expected merged count 208, got %d", result[0].Count)
	}
	want := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	if !result[0].LastSeen.Equal(want) {
		t.Errorf("expected higher LastSeen %s, got %s", want, result[0].LastSeen)
	}
	// Both observers should be present.
	obsMap := make(map[string]bool)
	for _, o := range result[0].Observers {
		obsMap[o] = true
	}
	if !obsMap["obs1"] || !obsMap["obs2"] {
		t.Error("expected both observers after merge")
	}
}

func TestDedupPrefixEntries_NoMatchNoChange(t *testing.T) {
	pk := "dddd4444"
	entries := []api.NeighborEntry{
		{Pubkey: nil, Prefix: "b0", Count: 5, Ambiguous: true, Observers: []string{}},
		{Pubkey: &pk, Prefix: "dd", Count: 10, Observers: []string{}},
	}
	result := dedupPrefixEntries(entries)
	if len(result) != 2 {
		t.Errorf("expected 2 entries (no match), got %d", len(result))
	}
}

func TestDedupPrefixEntries_MultiMatchNoMerge(t *testing.T) {
	pk1 := "b0b1eeeeb0b1eeee"
	pk2 := "b0c2ffffb0c2ffff"
	name1 := "NodeB1"
	name2 := "NodeB2"
	entries := []api.NeighborEntry{
		{
			Pubkey:    nil, // unresolved
			Prefix:    "b0",
			Count:     100,
			LastSeen:  types.WireTimeSeconds{Time: time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)},
			Observers: []string{"obs1"},
			Ambiguous: true,
		},
		{
			Pubkey:    &pk1,
			Prefix:    "b0b1",
			Name:      &name1,
			Count:     5,
			LastSeen:  types.WireTimeSeconds{Time: time.Date(2026, 4, 9, 12, 0, 0, 0, time.UTC)},
			Observers: []string{"obs2"},
		},
		{
			Pubkey:    &pk2,
			Prefix:    "b0c2",
			Name:      &name2,
			Count:     3,
			LastSeen:  types.WireTimeSeconds{Time: time.Date(2026, 4, 8, 12, 0, 0, 0, time.UTC)},
			Observers: []string{"obs3"},
		},
	}

	result := dedupPrefixEntries(entries)

	if len(result) != 3 {
		t.Fatalf("expected 3 entries (no merge for ambiguous prefix), got %d", len(result))
	}
	// Counts should be unchanged.
	for _, e := range result {
		if e.Pubkey != nil && *e.Pubkey == pk1 && e.Count != 5 {
			t.Errorf("pk1 count should be unchanged at 5, got %d", e.Count)
		}
		if e.Pubkey != nil && *e.Pubkey == pk2 && e.Count != 3 {
			t.Errorf("pk2 count should be unchanged at 3, got %d", e.Count)
		}
	}
}

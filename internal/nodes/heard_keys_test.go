package nodes

import (
	"slices"
	"testing"
)

func TestHeardKeysPrefixesAreDistinctLowercaseHex(t *testing.T) {
	h := NewHeardKeys([]string{"AABBCC", "aabbcc", "", "zz", "ddee", "ddee"})
	want := []string{"aabbcc", "ddee"}
	if got := h.Prefixes(); !slices.Equal(got, want) {
		t.Errorf("Prefixes = %v, want %v", got, want)
	}
}

func TestHeardKeysResolve(t *testing.T) {
	h := NewHeardKeys([]string{"aabbccdd", "aabbcc", "ffff", "ddee11", "zz", "AABBCCDD", ""})
	matches := map[string]PrefixMatch{
		"aabbccdd": {Pubkey: "aabbccdd11223344", Name: "Alice", Matches: 1},
		"aabbcc":   {Matches: 2},
		"ddee11":   {Pubkey: "ddee110000000000", Name: "Hidden", Matches: 1},
	}
	hide := func(m PrefixMatch) bool { return m.Name == "Hidden" }

	got := h.Resolve(matches, hide)
	want := map[string]HeardNode{
		"aabbccdd": {Pubkey: "aabbccdd11223344", Name: "Alice"},
		"AABBCCDD": {Pubkey: "AABBCCDD"},
		"aabbcc":   {Pubkey: "aabbcc"},
		"ffff":     {Pubkey: "ffff"},
		"ddee11":   {Pubkey: "ddee11"},
		"zz":       {Pubkey: "zz"},
	}
	if len(got) != len(want) {
		t.Fatalf("Resolve returned %d keys, want %d: %v", len(got), len(want), got)
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("Resolve[%q] = %v, want %v", k, got[k], w)
		}
	}
}

func TestHeardKeysUnresolvedEchoesEveryKey(t *testing.T) {
	got := NewHeardKeys([]string{"aabb", "", "ccdd", "aabb"}).Unresolved()
	if len(got) != 2 || got["aabb"] != (HeardNode{Pubkey: "aabb"}) || got["ccdd"] != (HeardNode{Pubkey: "ccdd"}) {
		t.Errorf("Unresolved = %v", got)
	}
}

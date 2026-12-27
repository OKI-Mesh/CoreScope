package coverage

import (
	"slices"
	"testing"
)

// A node answers a prefix-only discover request with the first 8 bytes of its
// key (#2111). Those rows are stored with a 16-hex heard_key, which only a
// candidate of that length matches.
func TestHeardKeyCandidatesIncludeTheDiscoverPrefix(t *testing.T) {
	pubkey := "AABBCCDD11223344556677889900AABBCCDDEEFF00112233445566778899AABB"
	got := HeardKeyCandidates(pubkey)
	want := []string{
		"aabbccdd11223344556677889900aabbccddeeff00112233445566778899aabb",
		"aabbccdd11223344",
		"aabbcc",
		"aabb",
	}
	if !slices.Equal(got, want) {
		t.Errorf("HeardKeyCandidates = %v, want %v", got, want)
	}
}

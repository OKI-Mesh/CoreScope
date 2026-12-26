package nodes

import "regexp"

var hexPrefix = regexp.MustCompile(`^[0-9a-f]{2,64}$`)

// IsHexPrefix reports whether s is a lowercase hex node-key prefix or public key
// (1 to 32 bytes).
func IsHexPrefix(s string) bool {
	return hexPrefix.MatchString(s)
}

// HeardNode is the node a heard_key resolved to. A key that did not resolve
// maps to a HeardNode whose Pubkey is the key itself and whose Name is empty.
type HeardNode struct {
	Pubkey string
	Name   string
}

// HeardKeys is the set of heard_keys (2-3 byte prefixes or full public keys)
// that one request needs resolved. Resolving them is one lookup for the whole
// set: the caller looks up Prefixes and hands the matches to Resolve.
type HeardKeys struct {
	keys     []string // distinct, non-empty, in first-seen order
	prefixes []string // distinct keys that are valid lowercase hex
}

// NewHeardKeys collects the distinct non-empty keys.
func NewHeardKeys(keys []string) HeardKeys {
	var h HeardKeys
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		if k == "" || seen[k] {
			continue
		}
		seen[k] = true
		h.keys = append(h.keys, k)
		if hexPrefix.MatchString(k) {
			h.prefixes = append(h.prefixes, k)
		}
	}
	return h
}

// Prefixes returns the keys to look up. Keys that are not lowercase hex are
// left out: they can never match a node, and prefix matching is case-sensitive.
func (h HeardKeys) Prefixes() []string {
	return h.prefixes
}

// Resolve maps every key to a node. matches holds the lookup result for
// Prefixes, keyed by prefix. A key resolves only on a unique match
// that hide does not reject; an unknown, ambiguous or hidden key resolves to
// itself with no name, so a hidden node is indistinguishable from an unknown one.
func (h HeardKeys) Resolve(matches map[string]PrefixMatch, hide func(PrefixMatch) bool) map[string]HeardNode {
	out := make(map[string]HeardNode, len(h.keys))
	for _, k := range h.keys {
		m, ok := matches[k]
		if ok && m.Matches == 1 && !hide(m) {
			out[k] = HeardNode{Pubkey: m.Pubkey, Name: m.Name}
		} else {
			out[k] = HeardNode{Pubkey: k}
		}
	}
	return out
}

// Unresolved maps every key to itself with no name, for when the lookup failed.
func (h HeardKeys) Unresolved() map[string]HeardNode {
	out := make(map[string]HeardNode, len(h.keys))
	for _, k := range h.keys {
		out[k] = HeardNode{Pubkey: k}
	}
	return out
}

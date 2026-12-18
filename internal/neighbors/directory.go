package neighbors

import (
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

// Directory is the nodes a hop can name. Only nodes that relay traffic can be a
// hop on someone else's path, and a node known to be a listener only (it
// advertised repeat:off) never is, so both are left out of Candidates.
type Directory struct {
	byKey    map[string]nodes.Node
	relays   Prefixes
	nonRelay map[string]struct{}
}

// NewDirectory indexes list by public key. nonRelay holds the keys of nodes
// known to be listeners only.
func NewDirectory(list []nodes.Node, nonRelay []string) *Directory {
	d := &Directory{
		byKey:    make(map[string]nodes.Node, len(list)),
		nonRelay: make(map[string]struct{}, len(nonRelay)),
	}
	var relayKeys []string
	for _, n := range list {
		key := strings.ToLower(n.PublicKey)
		d.byKey[key] = n
		if n.Role != nil && n.Role.RelaysTraffic() {
			relayKeys = append(relayKeys, key)
		}
	}
	for _, key := range nonRelay {
		d.nonRelay[strings.ToLower(key)] = struct{}{}
	}
	d.relays = NewPrefixes(relayKeys, MaxPrefixChars)
	return d
}

// Node is the node with the key, if it is in the directory.
func (d *Directory) Node(key string) (nodes.Node, bool) {
	n, ok := d.byKey[strings.ToLower(key)]
	return n, ok
}

// Relays reports whether the key is a node that can be a hop: it relays traffic
// and is not a listener only.
func (d *Directory) Relays(key string) bool {
	key = strings.ToLower(key)
	n, ok := d.byKey[key]
	if !ok || n.Role == nil || !n.Role.RelaysTraffic() {
		return false
	}
	_, listener := d.nonRelay[key]
	return !listener
}

// Matching lists, in key order, every node of a relay role whose key starts
// with the hop, listeners included. Candidates is the subset that can be a hop
// on a path; Matching is for the callers that must see a node whether or not it
// relays, such as hiding a blacklisted node. A hop that is not whole bytes (an
// odd number of characters) names no node. The slice belongs to the index:
// callers must not change it.
func (d *Directory) Matching(hop string) []string {
	return d.relays.Matches(hop)
}

// Candidates lists, in order, the keys of the nodes a hop could name.
func (d *Directory) Candidates(hop string) []string {
	matches := d.relays.Matches(hop)
	if len(d.nonRelay) == 0 {
		return matches
	}
	var kept []string
	for _, key := range matches {
		if _, listener := d.nonRelay[key]; !listener {
			kept = append(kept, key)
		}
	}
	return kept
}

// Position is where the node is, or nil when it is unknown or has no real fix.
func (d *Directory) Position(key string) *nodes.Position {
	n, ok := d.Node(key)
	if !ok {
		return nil
	}
	return n.Position()
}

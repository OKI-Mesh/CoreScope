package transmissions

import (
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// PathRow is one observation read for the directions of a node's neighbors. Path
// holds the lowercase or uppercase hex hop prefixes as stored, in the case the
// caller's tokens use, and is shared with the query result, so it is never
// modified here. SNR is a value and a validity flag rather than a pointer, to
// avoid a heap escape per row.
type PathRow struct {
	// Observer is the lowercase pubkey of the observer, "" when unknown.
	Observer string
	// From is the lowercase pubkey of the originator, "" when unknown.
	From        string
	PayloadType types.PayloadType
	Path        []string
	SNR         float64
	SNRValid    bool
}

// ObserverTally is what one observer heard of a node as its last hop.
type ObserverTally struct {
	Count    int
	SNRSum   float64
	SNRCount int
}

// Directions is the evidence, per neighbor, of who a node heard and who heard it.
type Directions struct {
	// We counts the neighbors the node heard, by pubkey.
	We map[string]int
	// They counts the neighbors that heard the node, observers included.
	They map[string]int
	// Observers is what each observer heard of the node as the last hop.
	Observers map[string]ObserverTally
	// Relay is how many paths the node is on.
	Relay int
}

// AttributeDirections walks each path and attributes directional evidence for the
// node whose hop tokens are ours (any token in ourTokens). Tokens in ourTokens and
// in the paths must use the same case. resolve maps a hop token to a unique relay
// pubkey, "" when it is ambiguous or unknown, which is skipped. ourPK is the node's
// own lowercase pubkey, so edges to itself are ignored.
func AttributeDirections(rows []PathRow, ourTokens map[string]bool, ourPK string, resolve func(string) string) Directions {
	// A small constant covers the neighbor fan-out of a node (dozens) without
	// over-allocating on a large scan.
	const hint = 64
	d := Directions{
		We:        make(map[string]int, hint),
		They:      make(map[string]int, hint),
		Observers: make(map[string]ObserverTally, hint),
	}
	for _, r := range rows {
		n := len(r.Path)
		if n == 0 {
			continue
		}
		hit := false
		for i, tok := range r.Path {
			if !ourTokens[tok] {
				continue
			}
			hit = true
			// The predecessor is a node we heard.
			if i > 0 {
				if pk := resolve(r.Path[i-1]); pk != "" && pk != ourPK {
					d.We[pk]++
				}
			} else if r.PayloadType == types.PayloadADVERT && r.From != "" && r.From != ourPK {
				d.We[r.From]++
			}
			// The successor heard us; and if we are the last hop, so did the observer.
			if i < n-1 {
				if pk := resolve(r.Path[i+1]); pk != "" && pk != ourPK {
					d.They[pk]++
				}
			} else if r.Observer != "" && r.Observer != ourPK {
				d.They[r.Observer]++
				t := d.Observers[r.Observer]
				t.Count++
				if r.SNRValid {
					t.SNRSum += r.SNR
					t.SNRCount++
				}
				d.Observers[r.Observer] = t
			}
		}
		if hit {
			d.Relay++
		}
	}
	return d
}

// ReliableTokens returns the uppercase hex prefixes (1, 2 and 3 bytes) of pubkey
// that only one relay in the directory starts with, and that relay is pubkey
// itself. A 1-byte prefix almost always collides and drops out. The check that it
// is pubkey itself matters for a node that does not relay (a companion or sensor):
// the directory holds only relays, so such a node has no candidates of its own and
// its prefix could otherwise be unique while pointing at an unrelated relay, which
// would then credit that relay's traffic to the node.
func ReliableTokens(pubkey string, directory *neighbors.Directory) map[string]bool {
	out := map[string]bool{}
	if directory == nil {
		return out
	}
	lower := strings.ToLower(pubkey)
	for _, chars := range []int{2, 4, 6} {
		if len(lower) < chars {
			continue
		}
		candidates := directory.Candidates(lower[:chars])
		if len(candidates) == 1 && strings.EqualFold(candidates[0], lower) {
			out[strings.ToUpper(lower[:chars])] = true
		}
	}
	return out
}

// UniqueResolver returns a hop-token to pubkey function that answers only when
// one relay in the directory starts with the token, and "" for zero or several.
// Paths reuse the same tokens across thousands of rows, so answers are remembered
// for the life of the function: make one per request.
func UniqueResolver(directory *neighbors.Directory) func(string) string {
	cache := make(map[string]string)
	return func(token string) string {
		if pk, ok := cache[token]; ok {
			return pk
		}
		pk := ""
		if directory != nil {
			if candidates := directory.Candidates(token); len(candidates) == 1 {
				pk = strings.ToLower(candidates[0])
			}
		}
		cache[token] = pk
		return pk
	}
}

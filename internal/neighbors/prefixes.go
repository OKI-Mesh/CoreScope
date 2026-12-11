package neighbors

import (
	"slices"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

const fullKeyChars = 64

// MaxPrefixChars is the longest hop prefix looked up by prefix. A hop is 1 to 3
// bytes and a TRACE hash up to 8, so 16 characters covers both. Anything longer
// is matched only as a full key.
const MaxPrefixChars = 16

// Prefixes indexes public keys by every even-length prefix up to a limit, and
// by the full key, so a hop as sent can be matched to the nodes it could name.
type Prefixes struct {
	byPrefix map[string][]string
}

// NewPrefixes indexes keys (lowercased) by each even prefix length from 2 up to
// maxChars characters, and by the full key. Each prefix lists its keys in order.
func NewPrefixes(keys []string, maxChars int) Prefixes {
	lowered := make([]string, len(keys))
	for i, key := range keys {
		lowered[i] = strings.ToLower(key)
	}
	slices.Sort(lowered)
	lowered = slices.Compact(lowered)
	p := Prefixes{byPrefix: make(map[string][]string, len(lowered)*(maxChars/2+1))}
	for _, key := range lowered {
		for n := 2; n <= maxChars && n < len(key); n += 2 {
			p.byPrefix[key[:n]] = append(p.byPrefix[key[:n]], key)
		}
		p.byPrefix[key] = append(p.byPrefix[key], key)
	}
	return p
}

// Matches lists the keys a hop could name, in order. The slice belongs to the
// index: callers must not change it.
func (p Prefixes) Matches(hop string) []string {
	return p.byPrefix[strings.ToLower(hop)]
}

// All lists every indexed prefix of at least minChars characters, in order,
// including the full keys.
func (p Prefixes) All(minChars int) []string {
	out := make([]string, 0, len(p.byPrefix))
	for prefix := range p.byPrefix {
		if len(prefix) >= minChars {
			out = append(out, prefix)
		}
	}
	slices.Sort(out)
	return out
}

// Outcome is what a hop prefix names.
type Outcome int

const (
	// Unknown: no indexed node starts with the prefix.
	Unknown Outcome = iota
	// Resolved: exactly one node other than the known end starts with it.
	Resolved
	// Ambiguous: several nodes other than the known end start with it.
	Ambiguous
	// OnlyKnown: the one node it names is the known end, so there is no edge.
	OnlyKnown
)

// Resolution is the outcome and, when Resolved, the node.
type Resolution struct {
	Outcome Outcome
	Node    string
}

// Resolve names the node a hop prefix stands for at the other end from known.
// Several nodes may start with the prefix; the known end is set aside first,
// and the edge exists only when exactly one remains. A prefix that only the
// known end matches names no edge at all.
func (p Prefixes) Resolve(hop, known string) Resolution {
	candidates := p.byPrefix[strings.ToLower(hop)]
	if len(candidates) == 0 {
		return Resolution{Outcome: Unknown}
	}
	known = strings.ToLower(known)
	var others []string
	for _, c := range candidates {
		if c != known {
			others = append(others, c)
		}
	}
	switch {
	case len(candidates) == 1 && len(others) == 0:
		return Resolution{Outcome: OnlyKnown}
	case len(others) == 1:
		return Resolution{Outcome: Resolved, Node: others[0]}
	case len(others) == 0:
		return Resolution{Outcome: Unknown}
	}
	return Resolution{Outcome: Ambiguous}
}

// Strict names the node only when exactly one indexed node starts with the
// prefix and the prefix is long enough to trust under the operator's setting.
// A short hop that happens to be unique today turns into a wrong edge when an
// unknown node with the same start joins, so the length gate comes first.
func (p Prefixes) Strict(hop string, trust *packetpath.TrustConfig) (string, bool) {
	if !packetpath.MeetsPathTrust(len(hop)/2, trust) {
		return "", false
	}
	candidates := p.byPrefix[strings.ToLower(hop)]
	if len(candidates) != 1 {
		return "", false
	}
	return candidates[0], true
}

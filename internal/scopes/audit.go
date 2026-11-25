package scopes

import (
	"sort"
	"strings"
	"time"
)

// Window is a lookback an audit is computed over.
type Window string

const (
	Window1h  Window = "1h"
	Window24h Window = "24h"
	Window7d  Window = "7d"
)

// Windows lists the windows in the order a refresh works through them.
var Windows = []Window{Window1h, Window24h, Window7d}

// ParseWindow reads the ?window= vocabulary: 1h, 24h or 7d and nothing else.
func ParseWindow(s string) (Window, bool) {
	w := Window(s)
	return w, w.Valid()
}

// Valid reports whether w is one of the three windows.
func (w Window) Valid() bool { return w == Window1h || w == Window24h || w == Window7d }

// Lookback is how far before now the window reaches.
func (w Window) Lookback() time.Duration {
	switch w {
	case Window1h:
		return time.Hour
	case Window7d:
		return 7 * 24 * time.Hour
	default:
		return 24 * time.Hour
	}
}

// RepeaterAudit compares what one repeater declared with what it was seen
// forwarding in a window.
type RepeaterAudit struct {
	Declaration Declaration
	// NotObserved are the declared named regions with neither a named packet nor
	// a verified unmatched one.
	NotObserved []string
	// Undeclared are regions it was seen forwarding by name without declaring.
	Undeclared []Observation
	// Evidence counts, per declared region this instance holds no key for, the
	// repeater's own unmatched packets that derive to it.
	Evidence map[string]int

	UnscopedPackets  int64
	AmbiguousHops    int64
	UnmatchedPackets int64
	// UnmatchedSampled is how many of the unmatched packets verification could
	// see. The list is capped; UnmatchedPackets is the honest total.
	UnmatchedSampled int64
}

// WildcardContradiction reports a repeater that declared no flood wildcard yet
// was seen forwarding plain unscoped floods.
func (a RepeaterAudit) WildcardContradiction() bool {
	return a.UnscopedPackets > 0 && !a.Declaration.Wildcard()
}

// MoreUrgentThan orders audits for display. A repeater silently not forwarding a
// declared region is the headline, ranked by how many it misses; the wildcard
// contradiction and the undeclared count break ties. Two audits that tie on all
// three are neither more urgent, and the caller breaks the tie.
func (a RepeaterAudit) MoreUrgentThan(b RepeaterAudit) bool {
	if len(a.NotObserved) != len(b.NotObserved) {
		return len(a.NotObserved) > len(b.NotObserved)
	}
	if a.WildcardContradiction() != b.WildcardContradiction() {
		return a.WildcardContradiction()
	}
	return len(a.Undeclared) > len(b.Undeclared)
}

// Audit is one window's stored result.
type Audit struct {
	Window Window
	// Since is the start of the window the audit was computed over.
	Since time.Time
	// ComputedAt is when the audit was computed.
	ComputedAt time.Time
	// VerificationTruncated is true when more unnameable packets existed in the
	// window than verification looked at, so an unverified region means "not
	// corroborated in this sample", not "not forwarded".
	VerificationTruncated bool
	// Verified is false when verification could not run at all.
	Verified  bool
	Repeaters []RepeaterAudit
}

// NewRepeaterAudits compares every declaration with the forwarding attributed to
// its target. verifier may be nil, in which case no region is verified.
//
// A declared region with no named evidence is put to the verifier against the
// repeater's own unmatched traffic: a region this instance holds no key for is
// unnameable, not absent. The verifier derives each (region, packet) pair at
// most once across every repeater, and CapRegions bounds the per-target half of
// its work, since the declared list is client supplied and each distinct name
// costs a pass over the packet set.
func NewRepeaterAudits(declared []Declaration, forwarding map[string]*Forwarding, verifier *Verifier) []RepeaterAudit {
	out := make([]RepeaterAudit, 0, len(declared))
	for _, d := range declared {
		d.Target = strings.ToLower(d.Target)
		named := d.Named()
		declaredSet := make(map[string]bool, len(named))
		for _, region := range named {
			declaredSet[region] = true
		}
		f := forwarding[d.Target]

		var open []string
		for _, region := range named {
			if f == nil || f.Scopes[region] == nil {
				open = append(open, region)
			}
		}
		evidence := map[string]int{}
		verified := map[string]bool{}
		if verifier != nil && f != nil && len(open) > 0 {
			evidence = verifier.Evidence(f.UnmatchedTxIDs, CapRegions(open))
			for _, region := range Verified(evidence) {
				verified[region] = true
			}
		}
		notObserved := []string{}
		for _, region := range open {
			if !verified[region] {
				notObserved = append(notObserved, region)
			}
		}

		a := RepeaterAudit{Declaration: d, NotObserved: notObserved, Undeclared: []Observation{}, Evidence: evidence}
		if f != nil {
			names := make([]string, 0, len(f.Scopes))
			for name := range f.Scopes {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				if !declaredSet[name] {
					a.Undeclared = append(a.Undeclared, *f.Scopes[name])
				}
			}
			a.UnscopedPackets = f.UnscopedPackets
			a.AmbiguousHops = f.AmbiguousHops
			a.UnmatchedPackets = f.UnmatchedPackets
			a.UnmatchedSampled = int64(len(f.UnmatchedTxIDs))
		}
		out = append(out, a)
	}
	return out
}

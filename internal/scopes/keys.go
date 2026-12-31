package scopes

import (
	"sort"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Reason records how a scope decision was made.
type Reason string

const (
	// ReasonNone: no key produced the packet's code.
	ReasonNone Reason = "none"
	// ReasonUnique: exactly one key produced it.
	ReasonUnique Reason = "unique"
	// ReasonExplicitOverDerived: several keys produced it and exactly one was
	// configured by the operator.
	ReasonExplicitOverDerived Reason = "explicit-over-derived"
	// ReasonAmbiguous: several keys produced it and no principled winner exists.
	ReasonAmbiguous Reason = "ambiguous"
)

// Valid reports whether r is one of the four outcomes.
func (r Reason) Valid() bool {
	switch r {
	case ReasonNone, ReasonUnique, ReasonExplicitOverDerived, ReasonAmbiguous:
		return true
	}
	return false
}

// Named reports whether the outcome names a region.
func (r Reason) Named() bool { return r == ReasonUnique || r == ReasonExplicitOverDerived }

// Decision is the result of naming one packet's region.
type Decision struct {
	// Name is the region, with its leading "#". It is empty when the packet could
	// not be named: naming a packet wrongly is worse than leaving it unnamed.
	Name   string
	Reason Reason
	// Candidates is every region whose key produced the packet's code, sorted. It
	// is filled whatever the reason, so a caller that needs the count reads it
	// from the same result that carries the verdict.
	Candidates []string
}

// Keys is the set of region keys in force: the ones the operator configured
// and, optionally, ones derived from names nodes declared. A Keys never changes;
// WithDerived returns a new one.
type Keys struct {
	all      map[string]Key
	explicit map[string]bool
}

// NewKeys builds the set from the configured regions. A name that repeats an
// earlier one, or is empty, is ignored. Names are held with their leading "#".
func NewKeys(configured []types.RegionName) Keys {
	k := Keys{all: make(map[string]Key, len(configured)), explicit: make(map[string]bool, len(configured))}
	for _, region := range configured {
		if region.Key() == "" {
			continue
		}
		name := "#" + region.Key()
		if _, dup := k.all[name]; dup {
			continue
		}
		k.all[name] = KeyFor(region)
		k.explicit[name] = true
	}
	return k
}

// Len is the number of keys in force.
func (k Keys) Len() int { return len(k.all) }

// Has reports whether a key is in force for the region, named with its leading
// "#".
func (k Keys) Has(name string) bool {
	_, ok := k.all[name]
	return ok
}

// Configured reports whether the region's key came from operator configuration
// rather than from a name declared over the air.
func (k Keys) Configured(name string) bool { return k.explicit[name] }

// Names lists the regions in force, with their leading "#", in name order.
func (k Keys) Names() []string {
	names := make([]string, 0, len(k.all))
	for name := range k.all {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// WithDerived returns the configured keys plus a key for each of names that is
// a legal region name and not already configured. It replaces any derived keys
// the receiver had, so a region that stops being declared leaves the set. It
// also returns the names it added, with their leading "#".
func (k Keys) WithDerived(names []string) (Keys, []string) {
	next := Keys{all: make(map[string]Key, len(k.explicit)+len(names)), explicit: k.explicit}
	for name := range k.explicit {
		next.all[name] = k.all[name]
	}
	added := make([]string, 0, len(names))
	for _, raw := range names {
		canonical, ok := types.RegionName(raw).Canonical()
		if !ok {
			continue
		}
		name := "#" + canonical
		if _, exists := next.all[name]; exists {
			continue
		}
		next.all[name] = KeyFor(types.RegionName(canonical))
		added = append(added, name)
	}
	return next, added
}

// Matching returns every region whose key produces code1 for this payload, in
// name order. It does not stop at the first, because two regions collide on a
// given payload with probability 1/65536 and the answer must not depend on map
// order.
func (k Keys) Matching(payloadType types.PayloadType, payload []byte, code1 string) []string {
	code, ok := ParseCode(code1)
	if !ok || len(payload) == 0 || len(k.all) == 0 {
		return nil
	}
	var matched []string
	for name, key := range k.all {
		if key.Code(payloadType, payload) == code {
			matched = append(matched, name)
		}
	}
	sort.Strings(matched)
	return matched
}

// Decide names the region of a transport-scoped packet:
//
//  1. exactly one key matches: that region;
//  2. several match but exactly one was configured by the operator: that one,
//     because configuration outranks a name picked up off the air;
//  3. otherwise no name.
func (k Keys) Decide(payloadType types.PayloadType, payload []byte, code1 string) Decision {
	matched := k.Matching(payloadType, payload, code1)
	switch len(matched) {
	case 0:
		return Decision{Reason: ReasonNone, Candidates: matched}
	case 1:
		return Decision{Name: matched[0], Reason: ReasonUnique, Candidates: matched}
	}
	var configured []string
	for _, name := range matched {
		if k.explicit[name] {
			configured = append(configured, name)
		}
	}
	if len(configured) == 1 {
		return Decision{Name: configured[0], Reason: ReasonExplicitOverDerived, Candidates: matched}
	}
	return Decision{Reason: ReasonAmbiguous, Candidates: matched}
}

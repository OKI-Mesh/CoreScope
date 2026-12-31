package scopes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// ConfigState is how a repeater's region configuration reads. The first four are
// the states of a repeater that answered a declared-regions request; the last two
// only make sense for one that never did.
type ConfigState string

const (
	StateFull       ConfigState = "full"        // named regions AND '*'
	StateNoScopes   ConfigState = "no-scopes"   // '*' only, no named regions
	StateNoUnscoped ConfigState = "no-unscoped" // named regions, no '*'
	StateNoFlood    ConfigState = "no-flood"    // neither named regions nor '*'

	// StateObserved: never answered, but it has been seen forwarding scoped
	// traffic, so it demonstrably has a region configured. Which ones, and
	// whether it also forwards unscoped floods, is not known.
	StateObserved ConfigState = "observed"
	// StateNone: never answered, and nothing scoped has been seen through it.
	// This is not a finding. Firmware drops scoped floods for regions it holds no
	// key for, so a repeater with no region configuration and one nobody has sent
	// scoped traffic past look the same from here. The value means "we have not
	// been told".
	StateNone ConfigState = "none"
)

// IsWildcard recognises both spellings of the flood wildcard. The ingestor treats
// "*" and "#*" as the same thing, and every reader of a declared list has to
// agree: counting the prefixed form as a named region would turn a fully
// configured repeater into StateNoUnscoped, which reads as a fault.
func IsWildcard(region string) bool {
	return region == "*" || region == "#*"
}

// Declaration is a repeater's own answer to "which regions do you forward", from
// an observer's neighbors report or from a mobile companion. Regions is kept as
// sent: region names are case sensitive, "#cvg" and "cvg" are the same region,
// and an empty list is a deliberate answer, "nothing flood-allowed", which is
// different from never having been asked.
type Declaration struct {
	Target     string
	ObservedAt time.Time
	Regions    []string
	// Truncated is a hint from a source that records it. False means "not
	// flagged", not "known complete".
	Truncated bool
}

// Named is the declared regions that name a region, reduced to their key so the
// leading "#" does not matter. The wildcard is not one of them.
func (d Declaration) Named() []string {
	named := make([]string, 0, len(d.Regions))
	for _, region := range d.Regions {
		if IsWildcard(region) {
			continue
		}
		named = append(named, types.RegionName(region).Key())
	}
	return named
}

// Wildcard reports whether the list contains the flood wildcard. Its absence is
// exact, not an inference: it means plain unscoped floods are not forwarded.
func (d Declaration) Wildcard() bool {
	for _, region := range d.Regions {
		if IsWildcard(region) {
			return true
		}
	}
	return false
}

// State classifies the answer from its two facts, the named regions and the
// wildcard.
//
// The firmware exports the flood-allowed set, so "no named regions" does not
// strictly prove "no regions defined": a repeater whose regions are all marked
// deny-flood exports the same list as one with no region tree. That caveat lands
// on StateNoScopes and StateNoFlood. It does not land on the wildcard half, which
// is exact.
func (d Declaration) State() ConfigState {
	named, wildcard := len(d.Named()) > 0, d.Wildcard()
	switch {
	case named && wildcard:
		return StateFull
	case !named && wildcard:
		return StateNoScopes
	case named:
		return StateNoUnscoped
	default:
		return StateNoFlood
	}
}

// StateWithoutAnswer classifies a repeater that has not answered, from the
// scopes it has been seen carrying. A declared answer always wins over this: the
// answer is the repeater's own word, traffic is what happened to be seen, and
// where the two disagree reporting that is the audit's job.
func StateWithoutAnswer(transported []string) ConfigState {
	if len(transported) > 0 {
		return StateObserved
	}
	return StateNone
}

package scopes

import (
	"encoding/hex"
	"sort"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/decoder"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// MaxPacketsPerTarget bounds the per-target evidence list. The corroboration
// threshold is 2, so past a few hundred packets more evidence changes no
// verdict, it only costs memory. Forwarding.UnmatchedPackets keeps counting past
// this: the count is the honest total, the list is the working set.
const MaxPacketsPerTarget = 512

// MaxWindowPackets bounds how many unnameable packets one refresh holds and
// derives over.
//
// The ingestor stores a scope match that names no region for every
// transport-scoped packet no configured key names, so the fewer regions an
// instance configures, the more rows land in that set; an instance with none
// puts every scoped packet there. The cost is one HMAC per distinct region name
// per packet, measured at ~0.7µs (BenchmarkVerifierAudit: 124 names over 400
// packets in 36ms). At this cap and 124 distinct names that is ~500k HMACs,
// roughly 0.35s worst case. Ten times this cap would be seconds on every refresh.
const MaxWindowPackets = 4096

// MaxRegionsPerTarget bounds how many of one repeater's declared names are put to
// the verifier. Every distinct name costs a full pass over the packet set, and
// the list is client-supplied: the ingestor validates the shape of each entry,
// but nothing limits how many one companion may report. The longest genuine list
// on this network declares 21 regions.
const MaxRegionsPerTarget = 32

// MinCorroboration is how many of a repeater's own unmatched packets must derive
// to a declared region before that region counts as observed.
//
// One is not enough: code1 is two bytes, so an unrelated name matches a given
// packet with probability 1/65536. Across ~400 unmatched packets and ~124
// distinct declared names, chance alone produces roughly one false match per
// refresh. Two matches on the same region for the same repeater is
// (1/65536)^2, about one in four billion. Raising this costs recall on quiet
// regions; lowering it to 1 makes the feature unsound, not merely noisy.
const MinCorroboration = 2

// CapRegions applies MaxRegionsPerTarget, keeping the first entries in the order
// supplied. A declared list has no priority order to respect, and reordering
// would make which regions get verified depend on something the reader cannot see.
func CapRegions(regions []string) []string {
	if len(regions) <= MaxRegionsPerTarget {
		return regions
	}
	return regions[:MaxRegionsPerTarget]
}

// Candidate is a transport-scoped transmission no configured region key named.
// RawHex is empty when the stored frame is NULL.
type Candidate struct {
	ID     int64
	RawHex string
}

// hmacInputs pulls the three values needed to test a region hypothesis against
// one packet: the payload type and raw payload bytes the sender HMACed, and the
// two-byte code it put on the wire.
//
// It does not call DecodePacket, which decodes payload fields this has no use
// for, over every unmatched packet on every refresh. decoder.ParseEnvelope walks
// the same offsets and bounds without touching the payload, so the two cannot
// disagree on what a valid frame is.
//
// ok is false for anything that cannot carry a region scope: malformed hex, a
// truncated header, an invalid path byte, an oversized payload, or a
// non-transport route.
func hmacInputs(rawHex string) (payloadType types.PayloadType, payload []byte, code Code, ok bool) {
	buf, err := hex.DecodeString(strings.TrimSpace(rawHex))
	if err != nil {
		return 0, nil, 0, false
	}
	env, err := decoder.ParseEnvelope(buf)
	if err != nil || env.TransportCodes == nil || len(env.Payload) == 0 {
		return 0, nil, 0, false
	}
	code, ok = ParseCode(env.TransportCodes.Code1)
	return env.Header.PayloadType, env.Payload, code, ok
}

// Verifier answers "how many of these transmissions are region X" while deriving
// each region's code over each packet at most once.
//
// The cache is keyed per region, holding the set of transmissions that derive to
// it, and where it sits was measured: keyed per (region, transmission) it cut the
// HMACs from ~10M to ~50k but left the iteration cubic, 501ms of map lookups.
// Keyed per region, a region is HMACed over every packet once and a target then
// asks one question per declared region. The overwhelmingly common answer is an
// empty set, which costs a single lookup and no packet loop.
//
// Not safe for concurrent use: build one per computation.
type Verifier struct {
	packets         map[int64]verifyInput
	matchesByRegion map[string]map[int64]bool
	hmacCount       int
}

type verifyInput struct {
	payloadType types.PayloadType
	payload     []byte
	code        Code
	ok          bool
}

// NewVerifier parses each candidate once. One whose frame cannot be walked is
// kept as unusable rather than dropped, so its id still resolves and a caller
// asking about it gets "no evidence" instead of a miss.
func NewVerifier(candidates []Candidate) *Verifier {
	v := &Verifier{
		packets:         make(map[int64]verifyInput, len(candidates)),
		matchesByRegion: map[string]map[int64]bool{},
	}
	for _, c := range candidates {
		pt, payload, code, ok := hmacInputs(c.RawHex)
		v.packets[c.ID] = verifyInput{payloadType: pt, payload: payload, code: code, ok: ok}
	}
	return v
}

// HMACs is how many derivations the verifier has performed.
func (v *Verifier) HMACs() int { return v.hmacCount }

func (v *Verifier) regionMatches(region string) map[int64]bool {
	if m, ok := v.matchesByRegion[region]; ok {
		return m
	}
	key := KeyFor(types.RegionName(region))
	m := map[int64]bool{}
	for txID, in := range v.packets {
		if !in.ok {
			continue
		}
		v.hmacCount++
		if key.Code(in.payloadType, in.payload) == in.code {
			m[txID] = true
		}
	}
	v.matchesByRegion[region] = m
	return m
}

// Evidence counts, for each declared region, how many of txIDs derive to it.
// Regions with no matches are absent, so the map is the "we found something" set.
func (v *Verifier) Evidence(txIDs []int64, declared []string) map[string]int {
	out := map[string]int{}
	for _, region := range declared {
		m := v.regionMatches(region)
		if len(m) == 0 {
			continue
		}
		n := 0
		for _, txID := range txIDs {
			if m[txID] {
				n++
			}
		}
		if n > 0 {
			out[region] = n
		}
	}
	return out
}

// Verified returns the regions in an evidence map that clear MinCorroboration,
// sorted so the result is stable across refreshes.
func Verified(evidence map[string]int) []string {
	var out []string
	for region, n := range evidence {
		if n >= MinCorroboration {
			out = append(out, region)
		}
	}
	sort.Strings(out)
	return out
}

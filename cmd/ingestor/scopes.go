package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// declaredRegionStat is one region name as reported over RF, with the two
// facts the cap ranks on: how many distinct repeaters declare it, and how
// recently any of them last answered.
type declaredRegionStat struct {
	Name      string
	Declarers int
	LastSeen  time.Time // greatest observed_at across declarers; zero when unknown
}

// declaredRegionSources reads the declared region names from every source this
// instance has, newest answer per node, and counts how many distinct nodes
// declare each name.
//
// Both sources live in node_declared_regions, the same table the server's audit
// reads, so the derived tier sees exactly what the audit sees: the observer
// /neighbors reports (#1865) and the answers mobile companions relay. An empty
// table is not an error.
//
// A node counts once per name however many times it declares it, so the
// ranking below reflects how widely a region is claimed rather than how
// chatty one node is.
func (s *Store) declaredRegionSources(ctx context.Context) ([]declaredRegionStat, error) {
	agg := map[string]*declaredRegionStat{}
	count := func(regions []string, at time.Time) {
		seenHere := map[string]bool{} // one node counts once per region
		for _, raw := range regions {
			name := types.RegionName(raw)
			// '*' is the flood wildcard, not a region. regionNameAcceptable rejects it
			// too, but skipping it here keeps it out of the declared-name count that the
			// cap arithmetic and the refresh log are stated in: nearly every node
			// declares it, so counting it would overstate both on every deployment.
			if name.IsWildcard() || seenHere[name.Key()] {
				continue
			}
			seenHere[name.Key()] = true
			st, ok := agg[name.Key()]
			if !ok {
				st = &declaredRegionStat{Name: name.Key()}
				agg[name.Key()] = st
			}
			st.Declarers++
			if at.After(st.LastSeen) {
				st.LastSeen = at
			}
		}
	}

	declared, err := s.db.AllCurrentDeclaredRegions(ctx)
	if err != nil {
		return nil, fmt.Errorf("declared regions: %w", err)
	}
	for _, r := range declared {
		count(r.Regions, r.ObservedAt)
	}

	out := make([]declaredRegionStat, 0, len(agg))
	for _, st := range agg {
		out = append(out, *st)
	}
	return out, nil
}

// rankDeclaredRegions filters stats through regionNameAcceptable and returns at
// most max names, most-worth-keeping first: by declarer count descending, then
// by recency, then by name. The name tie-break is what makes the result
// deterministic — without it the derived tier would churn between refreshes on
// equally-ranked names and the add/drop logging would be noise.
func rankDeclaredRegions(stats []declaredRegionStat, max int) []string {
	kept := make([]declaredRegionStat, 0, len(stats))
	for _, s := range stats {
		if canonical, ok := types.RegionName(s.Name).Canonical(); ok {
			s.Name = canonical
			kept = append(kept, s)
		}
	}
	sort.Slice(kept, func(i, j int) bool {
		if kept[i].Declarers != kept[j].Declarers {
			return kept[i].Declarers > kept[j].Declarers
		}
		if !kept[i].LastSeen.Equal(kept[j].LastSeen) {
			return kept[i].LastSeen.After(kept[j].LastSeen)
		}
		return kept[i].Name < kept[j].Name
	})
	if max > 0 && len(kept) > max {
		kept = kept[:max]
	}
	names := make([]string, 0, len(kept))
	for _, s := range kept {
		names = append(names, s.Name)
	}
	return names
}

// regionKeySet holds the live region keys. Readers take one atomic load; a
// refresh builds the replacement off to the side and swaps the pointer, so the
// ingest hot path never blocks on a rebuild (AGENTS.md rule 0).
type regionKeySet struct {
	cur     atomic.Pointer[scopes.Keys]
	enabled bool
	max     int
}

// newRegionKeySet builds the configured tier from hashRegions. The derived tier
// starts empty; refreshDerived fills it, and does nothing at all when
// autoRegionKeys is off.
func newRegionKeySet(cfg *Config) *regionKeySet {
	s := &regionKeySet{
		enabled: cfg.AutoRegionKeysEnabled(),
		max:     cfg.AutoRegionKeysMaxDerived(),
	}
	keys := scopes.NewKeys(configuredRegions(cfg))
	s.cur.Store(&keys)
	return s
}

// regionKeySetFromKeys wraps configured keys in a set with no derived tier.
func regionKeySetFromKeys(keys scopes.Keys) *regionKeySet {
	s := &regionKeySet{}
	s.cur.Store(&keys)
	return s
}

// configuredRegions reads hashRegions, skipping blanks and repeats.
func configuredRegions(cfg *Config) []types.RegionName {
	regions := make([]types.RegionName, 0, len(cfg.HashRegions))
	seen := map[string]bool{}
	for _, raw := range cfg.HashRegions {
		region := types.RegionName(strings.TrimSpace(raw))
		if region.Key() == "" {
			log.Printf("[regions] skipping empty hashRegions entry")
			continue
		}
		if seen[region.Key()] {
			log.Printf("[regions] duplicate region %q ignored", "#"+region.Key())
			continue
		}
		seen[region.Key()] = true
		regions = append(regions, region)
	}
	if len(regions) > 0 {
		log.Printf("[regions] %d region key(s) loaded", len(regions))
	}
	return regions
}

// snapshot is nil-safe on purpose. A nil *regionKeySet means "no region keys",
// which is what a nil key map meant before M2 and what several call sites and
// tests still pass. Panicking there would turn an absent key set into a crash
// on the ingest path, which is a far worse failure than naming nothing.
func (s *regionKeySet) snapshot() scopes.Keys {
	if s == nil {
		return scopes.Keys{}
	}
	return *s.cur.Load()
}

// refreshDerived replaces the derived tier with names (already ranked and
// capped by the caller) and swaps in the new keys. It REPLACES the derived tier
// rather than merging into it, so a region that stops being declared leaves the
// key set and the cap keeps meaning something. A name that duplicates a
// configured key is skipped: the configured tier must stay authoritative for
// the tie-break.
//
// Returns the names actually added, for the caller to log.
func (s *regionKeySet) refreshDerived(names []string) []string {
	if !s.enabled {
		return nil
	}
	next, added := s.snapshot().WithDerived(names)
	s.cur.Store(&next)
	return added
}

// decide names the region of a transport-scoped packet. A nil set (no region
// keys at all) names nothing, which is what an unconfigured instance did before
// this existed. The outcome is stored with the transmission, so nothing is
// tallied here; the two outcomes that are rare by construction get a log line.
func (s *regionKeySet) decide(payloadType types.PayloadType, payloadRaw []byte, code1 string) scopes.Decision {
	d := s.snapshot().Decide(payloadType, payloadRaw, code1)
	switch d.Reason {
	case scopes.ReasonExplicitOverDerived:
		log.Printf("[regions] collision resolved to explicit %s over derived candidates %v", d.Name, d.Candidates)
	case scopes.ReasonAmbiguous:
		log.Printf("[regions] ambiguous collision between %v; storing unmatched", d.Candidates)
	}
	return d
}

// refreshFromStore reads the declared region names, ranks and caps them, and
// swaps in a new snapshot. Shared by startup and the ticker so both apply
// identical rules.
//
// A DB error is logged and the CURRENT snapshot is kept. That matters: an
// empty key set would silently unname all traffic, which looks exactly like
// the bug this feature exists to fix.
func (s *regionKeySet) refreshFromStore(ctx context.Context, store *Store) {
	if s == nil || !s.enabled {
		return
	}
	stats, err := store.declaredRegionSources(ctx)
	if err != nil {
		log.Printf("[regions] derived-key refresh failed, keeping %d existing key(s): %v", s.snapshot().Len(), err)
		return
	}
	ranked := rankDeclaredRegions(stats, s.max)
	added := s.refreshDerived(ranked)
	snap := s.snapshot()
	log.Printf("[regions] derived-key refresh: %d name(s) declared, %d kept after filter+cap(%d), %d total key(s) in force",
		len(stats), len(ranked), s.max, snap.Len())
	if len(added) > 0 {
		log.Printf("[regions] derived keys now active: %v", added)
	}
	if len(stats) > s.max {
		log.Printf("[regions] NOTE: %d declared name(s) exceeded maxDerived=%d and were dropped, least-declared first", len(stats)-s.max, s.max)
	}
}

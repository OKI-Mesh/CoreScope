package main

import (
	"context"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

// The /api/nodes scope_config_state field (#2001). The Scope Audit lists only
// repeaters that have answered a declared-regions request, 232 of 1289 on one
// live instance, and /api/nodes has to say something about the rest because the
// map colours every repeater it draws. The field carries the audit's four
// declared states, plus scopes.StateObserved and scopes.StateNone for a node
// with no answer.
//
// StateObserved is not a pure function of stored data: it reads
// transported_scopes, which the in-memory packet store accumulates over its
// retention window, so a repeater can move between observed and none after a
// restart with nothing having changed in the network.

func declaredRegionsPtr(named []string) *[]string {
	if named == nil {
		named = []string{}
	}
	return &named
}

// declaredRegionsTTL bounds how stale the per-request declared map may be.
// A declared answer changes when an observer reports or a drive is uploaded,
// which is hours apart per node, so a few seconds of staleness is invisible —
// while /api/nodes is the busiest endpoint in the server and the map pages
// through it. The scope-audit handler caches the same lookup for 30s
// (scope_audit.go), and using the same figure keeps the two pages from
// disagreeing for longer than either is stale on its own.
const declaredRegionsTTL = 30 * time.Second

// declaredRegions maps target pubkey to its newest declared answer,
// merged across every collector this database carries, keyed lowercase.
//
// Keys are lowercased because the two sides of the join disagree by design:
// nodes.public_key is lowercased by migration, while node_declared_regions is
// filled by an external collector whose casing this repo does not control. The
// audit already lowercases the declared target before joining; a map that did
// not would classify the same repeater differently on two pages.
//
// The bool is false when the answer is unknown rather than absent, which
// callers must not confuse with an empty map. Two things make it unknown: the
// query failed, or this database carries neither source, in which case "no
// repeater has answered" is a statement the schema cannot support. An empty map
// with ok=true means the sources exist and nobody has answered yet, which IS a
// finding and is what scopes.StateNone reports.
func (s *Server) declaredRegions(ctx context.Context) (map[string]scopes.Declaration, bool) {
	s.declaredRegionsMu.Lock()
	cached, at := s.declaredRegionsCache, s.declaredRegionsAt
	s.declaredRegionsMu.Unlock()
	if cached != nil && time.Since(at) < declaredRegionsTTL {
		return cached, true
	}

	// The query runs outside the mutex, and singleflight collapses the herd at
	// the TTL boundary into one execution. Holding the lock across it would
	// serialise every concurrent /api/nodes request behind a full scan of nodes
	// plus a window function over node_declared_regions — on the busiest
	// endpoint in the server, every 30s. AGENTS.md: copy under the lock,
	// process outside it.
	v, err, _ := s.declaredRegionsSF.Do("declared-regions", func() (interface{}, error) {
		// Double-check inside the flight: a previous winner may have stored a
		// fresh map between this caller's read above and its arrival here, and
		// singleflight frees the key as soon as that winner returns. Without
		// this, a TTL boundary under load can run the query a second time for
		// nothing. Same idiom as the stats cache in routes.go.
		s.declaredRegionsMu.Lock()
		fresh, freshAt := s.declaredRegionsCache, s.declaredRegionsAt
		s.declaredRegionsMu.Unlock()
		if fresh != nil && time.Since(freshAt) < declaredRegionsTTL {
			return fresh, nil
		}

		rows, qerr := s.db.AllCurrentDeclaredRegions(context.WithoutCancel(ctx))
		if qerr != nil {
			return nil, qerr
		}
		atomic.AddInt64(&s.declaredRegionsQueries, 1)
		out := make(map[string]scopes.Declaration, len(rows))
		for _, r := range rows {
			out[strings.ToLower(r.Target)] = r
		}
		s.declaredRegionsMu.Lock()
		// Cached maps are handed to concurrent readers and never written again.
		s.declaredRegionsCache = out
		s.declaredRegionsAt = time.Now()
		s.declaredRegionsMu.Unlock()
		return out, nil
	})
	if err != nil {
		log.Printf("[nodes] declared-regions lookup failed, scope_config_state omitted: %v", err)
		return nil, false
	}
	return v.(map[string]scopes.Declaration), true
}

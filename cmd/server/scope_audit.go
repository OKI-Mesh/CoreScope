package main

// Issue #1975: the network-wide Scope Audit, GET /api/scope-audit.
//
// One row per repeater whose declared region list is known, answering a
// question no other view answers: you declare these regions, but were you
// actually seen forwarding them? default_scope says what a node's adverts were
// observed under and transported_scopes (#1751) says what it carried, but
// nothing lines the declared list up against observed forwarding, so a
// repeater configured for eight regions that only ever forwards one looks
// healthy everywhere else.
//
// The comparison itself is internal/scopes (NewRepeaterAudits), computed by the
// analytics service. This file serves the stored result.

import (
	"context"
	"net/http"
	"sort"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// handleScopeAudit serves GET /api/scope-audit?window=1h|24h|7d: the
// network-wide answer to "which repeaters declare a region they are not
// actually forwarding".
//
// The comparison is computed by the analytics service and stored with the time
// it was computed (database.RefreshScopeAudit), because it reads every forwarder
// hop in the window and a seven day window is seconds of work. This handler only
// reads that result and applies what can change between runs: the blacklist, the
// hidden-name rules and the node names and roles. Until the service has stored
// an audit for a window the response has no repeaters and a null computedAt.
func (s *Server) handleScopeAudit(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	raw := r.URL.Query().Get("window")
	if raw == "" {
		raw = string(scopes.Window24h)
	}
	window, ok := scopes.ParseWindow(raw)
	if !ok {
		writeError(w, 400, "window must be 1h, 24h, or 7d")
		return
	}

	audit, found, err := s.db.ScopeAudit(ctx, window)
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	resp, err := s.scopeAuditResponse(ctx, window, audit, found)
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, resp)
}

// scopeAuditResponse builds the response for one window from its stored audit.
// found is false when no audit has been stored for the window yet.
func (s *Server) scopeAuditResponse(ctx context.Context, window scopes.Window, audit scopes.Audit, found bool) (*api.ScopeAuditResponse, error) {
	resp := &api.ScopeAuditResponse{
		Window:    string(window),
		Since:     types.WireTimeSeconds{Time: time.Now().UTC().Add(-window.Lookback())},
		Repeaters: []api.ScopeAuditRow{},
	}
	if !found {
		return resp, nil
	}
	resp.Since = types.WireTimeSeconds{Time: audit.Since}
	computedAt := types.WireTimeSeconds{Time: audit.ComputedAt}
	resp.ComputedAt = &computedAt
	resp.VerificationTruncated = audit.VerificationTruncated
	resp.VerificationUnavailable = !audit.Verified

	targets := make([]string, 0, len(audit.Repeaters))
	for _, a := range audit.Repeaters {
		targets = append(targets, a.Declaration.Target)
	}
	identities, err := s.db.ListNodeIdentities(ctx, targets)
	if err != nil {
		return nil, err
	}

	kept := make([]scopes.RepeaterAudit, 0, len(audit.Repeaters))
	for _, a := range audit.Repeaters {
		pk := a.Declaration.Target
		if s.cfg != nil && s.cfg.IsBlacklisted(pk) {
			continue
		}
		// A target with no nodes row has no name to match a hidden-prefix rule
		// against; it cannot be hidden by name, so only check when we have one.
		if name := identities[pk].Name; name != nil && s.cfg != nil && s.cfg.IsNameHidden(*name) {
			continue
		}
		kept = append(kept, a)
	}

	// Fall back to the pubkey for an unnamed or unknown node so the order is
	// still total and stable rather than grouping every nameless row together.
	label := func(a scopes.RepeaterAudit) string {
		if name := identities[a.Declaration.Target].Name; name != nil && *name != "" {
			return *name
		}
		return a.Declaration.Target
	}
	sort.Slice(kept, func(i, j int) bool {
		a, b := kept[i], kept[j]
		if a.MoreUrgentThan(b) != b.MoreUrgentThan(a) {
			return a.MoreUrgentThan(b)
		}
		return label(a) < label(b)
	})

	for _, a := range kept {
		id := identities[a.Declaration.Target]
		undeclared := make([]api.ScopeObservation, 0, len(a.Undeclared))
		for _, o := range a.Undeclared {
			undeclared = append(undeclared, api.ScopeObservation{
				Scope:     o.Scope,
				Packets:   o.Packets,
				FirstSeen: types.WireTimeMillis{Time: o.FirstSeen},
				LastSeen:  types.WireTimeMillis{Time: o.LastSeen},
			})
		}
		resp.Repeaters = append(resp.Repeaters, api.ScopeAuditRow{
			PublicKey:                a.Declaration.Target,
			Name:                     id.Name,
			Role:                     id.Role,
			DeclaredRegions:          a.Declaration.Named(),
			DeclaredWildcard:         a.Declaration.Wildcard(),
			ConfigState:              api.ScopeConfigState(a.Declaration.State()),
			DeclaredAt:               types.WireTimeSeconds{Time: a.Declaration.ObservedAt},
			Truncated:                a.Declaration.Truncated,
			NotObserved:              a.NotObserved,
			UndeclaredObserved:       undeclared,
			ObservedUnscopedPackets:  a.UnscopedPackets,
			WildcardContradiction:    a.WildcardContradiction(),
			AmbiguousHops:            a.AmbiguousHops,
			ObservedUnmatchedPackets: a.UnmatchedPackets,
			ObservedUnmatchedSampled: a.UnmatchedSampled,
			RegionEvidence:           a.Evidence,
		})
	}
	return resp, nil
}

package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

// RefreshScopeAudit computes the scope audit for one window and stores it in
// place of the last one. It reads every declared region list, every forwarder
// hop in the window and the window's unnameable packets, which on a seven day
// window is seconds of work, so it belongs to the analytics service and not to a
// request.
//
// Verification failing to read its packets does not fail the refresh: the audit
// was useful before verification existed, so it is stored without it and marked
// VerificationFailed. A failure to read the declared lists or the hops is an
// error and leaves the previous audit in place.
func (db *DB) RefreshScopeAudit(ctx context.Context, window scopes.Window, now time.Time) (scopes.Audit, error) {
	if !window.Valid() {
		return scopes.Audit{}, fmt.Errorf("refresh scope audit: unknown window %q", window)
	}
	now = now.UTC()
	since := now.Add(-window.Lookback())

	declared, err := db.AllCurrentDeclaredRegions(ctx)
	if err != nil {
		return scopes.Audit{}, fmt.Errorf("refresh scope audit %s: %w", window, err)
	}
	targets := make([]string, 0, len(declared))
	for _, d := range declared {
		targets = append(targets, strings.ToLower(d.Target))
	}
	hops, err := db.ListScopeAuditHops(ctx, scopes.AuditQuery{
		Since:      since,
		Prefixes:   scopes.Prefixes(targets),
		MinHopLen:  scopes.MinForwarderHopHexLen,
		RouteTypes: scopes.ForwarderRouteTypes,
	})
	if err != nil {
		return scopes.Audit{}, fmt.Errorf("refresh scope audit %s: forwarder scan: %w", window, err)
	}

	audit := scopes.Audit{Window: window, Since: since, ComputedAt: now}
	var verifier *scopes.Verifier
	candidates, err := db.ListUnmatchedTransmissions(ctx, since, scopes.ForwarderRouteTypes, scopes.MaxWindowPackets)
	if err == nil {
		audit.Verified = true
		audit.VerificationTruncated = len(candidates) == scopes.MaxWindowPackets
		verifier = scopes.NewVerifier(candidates)
	}
	audit.Repeaters = scopes.NewRepeaterAudits(declared, scopes.Attribute(hops, targets), verifier)

	if err := db.storeScopeAudit(ctx, audit); err != nil {
		return scopes.Audit{}, fmt.Errorf("refresh scope audit %s: %w", window, err)
	}
	return audit, nil
}

func (db *DB) storeScopeAudit(ctx context.Context, a scopes.Audit) error {
	lookback := string(a.Window)
	return db.q.InTx(ctx, func(q *pgdb.Queries) error {
		if err := q.DeleteScopeAudit(ctx, lookback); err != nil {
			return fmt.Errorf("delete: %w", err)
		}
		err := q.InsertScopeAudit(ctx, pgdb.InsertScopeAuditParams{
			Lookback:              lookback,
			ComputedAt:            a.ComputedAt,
			Since:                 a.Since,
			VerificationTruncated: a.VerificationTruncated,
			VerificationFailed:    !a.Verified,
		})
		if err != nil {
			return fmt.Errorf("insert audit: %w", err)
		}
		for _, r := range a.Repeaters {
			target := r.Declaration.Target
			err := q.InsertScopeAuditRepeater(ctx, pgdb.InsertScopeAuditRepeaterParams{
				Lookback:          lookback,
				Target:            target,
				DeclaredAt:        r.Declaration.ObservedAt,
				Regions:           nonNilStrings(r.Declaration.Regions),
				DeclaredTruncated: r.Declaration.Truncated,
				NotObserved:       nonNilStrings(r.NotObserved),
				UnscopedPackets:   r.UnscopedPackets,
				AmbiguousHops:     r.AmbiguousHops,
				UnmatchedPackets:  r.UnmatchedPackets,
				UnmatchedSampled:  r.UnmatchedSampled,
			})
			if err != nil {
				return fmt.Errorf("insert repeater %s: %w", target, err)
			}
			for _, o := range r.Undeclared {
				err := q.InsertScopeAuditUndeclared(ctx, pgdb.InsertScopeAuditUndeclaredParams{
					Lookback: lookback, Target: target, Scope: o.Scope, Packets: o.Packets,
					FirstSeen: o.FirstSeen, LastSeen: o.LastSeen,
				})
				if err != nil {
					return fmt.Errorf("insert undeclared %s %s: %w", target, o.Scope, err)
				}
			}
			for region, packets := range r.Evidence {
				err := q.InsertScopeAuditEvidence(ctx, pgdb.InsertScopeAuditEvidenceParams{
					Lookback: lookback, Target: target, Region: region, Packets: int64(packets),
				})
				if err != nil {
					return fmt.Errorf("insert evidence %s %s: %w", target, region, err)
				}
			}
		}
		return nil
	})
}

// ScopeAudit reads the stored audit for a window. found is false until the
// analytics service has computed one.
func (db *DB) ScopeAudit(ctx context.Context, window scopes.Window) (audit scopes.Audit, found bool, err error) {
	lookback := string(window)
	head, err := db.q.GetScopeAudit(ctx, lookback)
	if errors.Is(err, pgx.ErrNoRows) {
		return scopes.Audit{}, false, nil
	}
	if err != nil {
		return scopes.Audit{}, false, fmt.Errorf("scope audit %s: %w", window, err)
	}
	repeaters, err := db.q.ListScopeAuditRepeaters(ctx, lookback)
	if err != nil {
		return scopes.Audit{}, false, fmt.Errorf("scope audit %s repeaters: %w", window, err)
	}
	undeclared, err := db.q.ListScopeAuditUndeclared(ctx, lookback)
	if err != nil {
		return scopes.Audit{}, false, fmt.Errorf("scope audit %s undeclared: %w", window, err)
	}
	evidence, err := db.q.ListScopeAuditEvidence(ctx, lookback)
	if err != nil {
		return scopes.Audit{}, false, fmt.Errorf("scope audit %s evidence: %w", window, err)
	}

	audit = scopes.Audit{
		Window:                window,
		Since:                 head.Since.UTC(),
		ComputedAt:            head.ComputedAt.UTC(),
		VerificationTruncated: head.VerificationTruncated,
		Verified:              !head.VerificationFailed,
		Repeaters:             make([]scopes.RepeaterAudit, 0, len(repeaters)),
	}
	byTarget := make(map[string]int, len(repeaters))
	for i, r := range repeaters {
		byTarget[r.Target] = i
		audit.Repeaters = append(audit.Repeaters, scopes.RepeaterAudit{
			Declaration: scopes.Declaration{
				Target: r.Target, ObservedAt: r.DeclaredAt.UTC(), Regions: nonNilStrings(r.Regions), Truncated: r.DeclaredTruncated,
			},
			NotObserved:      nonNilStrings(r.NotObserved),
			Undeclared:       []scopes.Observation{},
			Evidence:         map[string]int{},
			UnscopedPackets:  r.UnscopedPackets,
			AmbiguousHops:    r.AmbiguousHops,
			UnmatchedPackets: r.UnmatchedPackets,
			UnmatchedSampled: r.UnmatchedSampled,
		})
	}
	for _, u := range undeclared {
		i, ok := byTarget[u.Target]
		if !ok {
			return scopes.Audit{}, false, fmt.Errorf("scope audit %s: undeclared region %q for unknown repeater %s", window, u.Scope, u.Target)
		}
		audit.Repeaters[i].Undeclared = append(audit.Repeaters[i].Undeclared, scopes.Observation{
			Scope: u.Scope, Packets: u.Packets, FirstSeen: u.FirstSeen.UTC(), LastSeen: u.LastSeen.UTC(),
		})
	}
	for _, e := range evidence {
		i, ok := byTarget[e.Target]
		if !ok {
			return scopes.Audit{}, false, fmt.Errorf("scope audit %s: evidence for %q on unknown repeater %s", window, e.Region, e.Target)
		}
		audit.Repeaters[i].Evidence[e.Region] = int(e.Packets)
	}
	return audit, true, nil
}

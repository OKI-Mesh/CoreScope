package database_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

var auditTarget = "aabb" + strings.Repeat("11", 30)

func TestRefreshScopeAudit_StoresTheComparisonAndReadsItBack_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	b := scopeBase
	observer := dbtest.Observer(t, db, "obsa", "Obs A", "CVG", b, b)

	declare(t, db, auditTarget, "0b5e", "#be,nl,*", true, b.Add(-time.Hour))
	be := scopeTx(t, db, "audit_be", types.RouteTransportFlood, ptr("#be"), b.Add(-10*time.Minute), nil)
	uk := scopeTx(t, db, "audit_uk", types.RouteTransportFlood, ptr("#uk"), b.Add(-9*time.Minute), nil)
	plain := scopeTx(t, db, "audit_plain", types.RouteFlood, nil, b.Add(-8*time.Minute), nil)
	unmatched := scopeTx(t, db, "audit_unmatched", types.RouteTransportFlood, ptr(""), b.Add(-7*time.Minute), nil)
	for i, tx := range []int64{be, uk, plain, unmatched} {
		dbtest.Observation(t, db, tx, observer, b.Add(-time.Duration(10-i)*time.Minute), 7.5, -90, "ff", "aabb")
	}

	audit, err := db.RefreshScopeAudit(ctx, scopes.Window1h, b)
	if err != nil {
		t.Fatal(err)
	}
	if !audit.Verified || audit.VerificationTruncated {
		t.Errorf("Verified %v VerificationTruncated %v, want true and false", audit.Verified, audit.VerificationTruncated)
	}

	got, found, err := db.ScopeAudit(ctx, scopes.Window1h)
	if err != nil || !found {
		t.Fatalf("ScopeAudit found=%v err=%v", found, err)
	}
	if !got.ComputedAt.Equal(b) || !got.Since.Equal(b.Add(-time.Hour)) || got.Window != scopes.Window1h {
		t.Errorf("head = window %q since %v computed %v, want 1h, %v, %v", got.Window, got.Since, got.ComputedAt, b.Add(-time.Hour), b)
	}
	if len(got.Repeaters) != 1 {
		t.Fatalf("repeaters = %+v, want 1", got.Repeaters)
	}
	r := got.Repeaters[0]
	if r.Declaration.Target != auditTarget || !r.Declaration.Truncated || !slices.Equal(r.Declaration.Regions, []string{"#be", "nl", "*"}) {
		t.Errorf("declaration = %+v, want the declared list as sent", r.Declaration)
	}
	if !slices.Equal(r.NotObserved, []string{"nl"}) {
		t.Errorf("NotObserved = %v, want [nl]", r.NotObserved)
	}
	if len(r.Undeclared) != 1 || r.Undeclared[0].Scope != "uk" || r.Undeclared[0].Packets != 1 {
		t.Errorf("Undeclared = %+v, want one packet in uk", r.Undeclared)
	}
	if r.UnscopedPackets != 1 || r.UnmatchedPackets != 1 || r.UnmatchedSampled != 1 {
		t.Errorf("unscoped %d unmatched %d sampled %d, want 1 each", r.UnscopedPackets, r.UnmatchedPackets, r.UnmatchedSampled)
	}
	if r.WildcardContradiction() {
		t.Error("the repeater declared the wildcard, so plain floods are not a contradiction")
	}
}

func TestScopeAudit_NotFoundUntilRefreshed_DB(t *testing.T) {
	db := newDB(t)
	_, found, err := db.ScopeAudit(t.Context(), scopes.Window24h)
	if err != nil || found {
		t.Fatalf("found=%v err=%v, want not found and no error", found, err)
	}
}

func TestRefreshScopeAudit_ReplacesThePreviousAuditOfTheWindowOnly_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	b := scopeBase

	declare(t, db, auditTarget, "0b5e", "be", false, b.Add(-time.Hour))
	if _, err := db.RefreshScopeAudit(ctx, scopes.Window24h, b); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RefreshScopeAudit(ctx, scopes.Window7d, b); err != nil {
		t.Fatal(err)
	}

	other := "ccdd" + strings.Repeat("22", 30)
	declare(t, db, other, "0b5e", "nl", false, b)
	if _, err := db.RefreshScopeAudit(ctx, scopes.Window24h, b.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	day, _, err := db.ScopeAudit(ctx, scopes.Window24h)
	if err != nil {
		t.Fatal(err)
	}
	if len(day.Repeaters) != 2 || !day.ComputedAt.Equal(b.Add(time.Minute)) {
		t.Errorf("24h = %d repeaters computed %v, want 2 repeaters computed %v", len(day.Repeaters), day.ComputedAt, b.Add(time.Minute))
	}
	week, _, err := db.ScopeAudit(ctx, scopes.Window7d)
	if err != nil {
		t.Fatal(err)
	}
	if len(week.Repeaters) != 1 || !week.ComputedAt.Equal(b) {
		t.Errorf("7d = %d repeaters computed %v, want the earlier run untouched: 1 repeater computed %v", len(week.Repeaters), week.ComputedAt, b)
	}
}

func TestRefreshScopeAudit_RejectsAnUnknownWindow_DB(t *testing.T) {
	db := newDB(t)
	if _, err := db.RefreshScopeAudit(t.Context(), scopes.Window("30d"), scopeBase); err == nil {
		t.Fatal("an unknown window was accepted")
	}
}

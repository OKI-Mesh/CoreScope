package database_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// A hop only matches a prefix it equals. The query joins the prefixes as a set, so a
// prefix listed twice must not repeat a row, a hop longer than six characters (a
// four or eight byte hash) must match like any other, and a hop that merely starts
// with a prefix must not.
func TestListScopeAuditHops_DuplicatePrefixesAndLongHops_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seen := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	obsF := dbtest.Observer(t, db, "obsf", "ObsF", "SJC", epoch, seen)
	obsG := dbtest.Observer(t, db, "obsg", "ObsG", "SJC", epoch, seen)

	tx := dbtest.ChannelTx(t, db, "audit_long_hops", "#audit",
		`{"type":"CHAN","channel":"#audit","text":"Carol: hi","sender":"Carol"}`, seen)
	dbtest.Observation(t, db, tx, obsF, seen, 10.0, -90, "aabbccdd", "0102030405060708", "aabbcc", "aa")
	dbtest.Observation(t, db, tx, obsG, seen, 9.0, -91, "aabbccdd")

	got, err := db.ListScopeAuditHops(ctx, scopes.AuditQuery{
		Since:      seen.Add(-time.Hour),
		Prefixes:   []string{"aabbccdd", "aabbccdd", "0102030405060708", "aa"},
		MinHopLen:  4,
		RouteTypes: []types.RouteType{types.RouteFlood},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantHops := []string{"0102030405060708", "aabbccdd"}
	if len(got) != len(wantHops) {
		t.Fatalf("want one row for each of %v (a duplicated prefix and a second observer must not repeat a row, aabbcc only starts with a prefix, aa is shorter than MinHopLen), got %+v", wantHops, got)
	}
	for i, want := range wantHops {
		if got[i].TxID != tx || got[i].Hop != want {
			t.Errorf("row %d: want tx %d hop %s, got tx %d hop %s", i, tx, want, got[i].TxID, got[i].Hop)
		}
	}
}

package multibyte_test

import (
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"slices"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

var seenAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestPlan_DropsUnknownAndInvalidAndKeepsTheHighestDuplicate(t *testing.T) {
	snap := multibyte.Snapshot{
		{PublicKey: "BB22", Status: "suspected", Evidence: "path"},
		{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "cc33", Status: "unknown"},
		{PublicKey: "dd44", Status: "bogus"},
		{PublicKey: "bb22", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "aa11", Status: "suspected", Evidence: "path"},
	}
	caps, res := snap.Plan()

	want := []nodes.MultibyteCap{
		{PublicKey: "aa11", Sup: int32(types.MultibyteConfirmed), Evidence: "advert"},
		{PublicKey: "bb22", Sup: int32(types.MultibyteConfirmed), Evidence: "advert"},
	}
	if !slices.Equal(caps, want) {
		t.Errorf("caps = %+v, want %+v", caps, want)
	}
	if res.Read != 6 || res.Skipped != 1 || res.Invalid != 1 || res.Duplicates != 2 {
		t.Errorf("result = %+v, want read 6, skipped 1, invalid 1, duplicates 2", res)
	}
}

func TestPlan_AnEmptySnapshotPlansNothing(t *testing.T) {
	caps, res := multibyte.Snapshot(nil).Plan()
	if len(caps) != 0 || res != (multibyte.Result{}) {
		t.Errorf("caps = %+v, result = %+v, want nothing", caps, res)
	}
}

func TestPersist_StoresConfirmedAndSuspected(t *testing.T) {
	db := dbtest.New(t)
	dbtest.Node(t, db, "aa11", "Alpha", types.RoleRepeater, seenAt)
	dbtest.Node(t, db, "bb22", "Bravo", types.RoleRepeater, seenAt)
	dbtest.Node(t, db, "cc33", "Charlie", types.RoleRepeater, seenAt)

	res, err := multibyte.Snapshot{
		{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "bb22", Status: "suspected", Evidence: "path"},
		{PublicKey: "cc33", Status: "unknown"},
	}.Persist(t.Context(), db)
	if err != nil {
		t.Fatalf("Persist(): %v", err)
	}
	if res.Updated != 2 || res.Skipped != 1 {
		t.Errorf("result = %+v, want 2 updated and 1 skipped", res)
	}

	got := stored(t, db)
	if len(got) != 2 ||
		got[0].Pubkey != "aa11" || got[0].Sup != int(types.MultibyteConfirmed) || got[0].Evidence != "advert" ||
		got[1].Pubkey != "bb22" || got[1].Sup != int(types.MultibyteSuspected) || got[1].Evidence != "path" {
		t.Errorf("stored = %+v, want aa11 confirmed/advert and bb22 suspected/path only", got)
	}
}

func TestPersist_AnUnknownNeverOverwritesAConfirmedValue(t *testing.T) {
	db := dbtest.New(t)
	dbtest.Node(t, db, "aa11", "Alpha", types.RoleRepeater, seenAt)
	if _, err := (multibyte.Snapshot{{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"}}).Persist(t.Context(), db); err != nil {
		t.Fatalf("first Persist(): %v", err)
	}

	res, err := multibyte.Snapshot{{PublicKey: "aa11", Status: "unknown"}}.Persist(t.Context(), db)
	if err != nil {
		t.Fatalf("second Persist(): %v", err)
	}
	if res.Updated != 0 {
		t.Errorf("updated = %d, want 0", res.Updated)
	}
	got := stored(t, db)
	if len(got) != 1 || got[0].Sup != int(types.MultibyteConfirmed) || got[0].Evidence != "advert" {
		t.Errorf("stored = %+v, want aa11 still confirmed/advert", got)
	}
}

func TestPersist_RepeatingASnapshotChangesNothing(t *testing.T) {
	db := dbtest.New(t)
	dbtest.Node(t, db, "aa11", "Alpha", types.RoleRepeater, seenAt)
	snap := multibyte.Snapshot{{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"}}
	if _, err := snap.Persist(t.Context(), db); err != nil {
		t.Fatalf("first Persist(): %v", err)
	}
	res, err := snap.Persist(t.Context(), db)
	if err != nil {
		t.Fatalf("second Persist(): %v", err)
	}
	if res.Updated != 0 {
		t.Errorf("updated = %d on a repeat, want 0", res.Updated)
	}
}

func TestPersist_ANodeTheDatabaseDoesNotHaveIsSkipped(t *testing.T) {
	db := dbtest.New(t)
	res, err := multibyte.Snapshot{{PublicKey: "ffff", Status: "confirmed", Evidence: "advert"}}.Persist(t.Context(), db)
	if err != nil {
		t.Fatalf("Persist(): %v", err)
	}
	if res.Updated != 0 {
		t.Errorf("updated = %d, want 0", res.Updated)
	}
}

func stored(t *testing.T, db *database.DB) []nodes.MultibyteNode {
	t.Helper()
	got, err := db.ListMultibyteCapNodes(t.Context())
	if err != nil {
		t.Fatalf("ListMultibyteCapNodes(): %v", err)
	}
	slices.SortFunc(got, func(a, b nodes.MultibyteNode) int {
		switch {
		case a.Pubkey < b.Pubkey:
			return -1
		case a.Pubkey > b.Pubkey:
			return 1
		}
		return 0
	})
	return got
}

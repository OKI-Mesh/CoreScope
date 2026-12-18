package database_test

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
)

func TestListDroppedPackets_LimitDefaultsAndClamps_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()

	for i := range 501 {
		dp := transmissions.Dropped{Hash: fmt.Sprintf("h%03d", i), Reason: "bad_hash"}
		if err := db.InsertDroppedPacket(ctx, dp); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name  string
		limit int
		want  int
	}{
		{"zero uses the default", 0, 100},
		{"negative uses the default", -1, 100},
		{"within range is honored", 250, 250},
		{"maximum is honored", 500, 500},
		{"above the maximum clamps to it", 1000, 500},
	}
	for _, c := range cases {
		got, err := db.ListDroppedPackets(ctx, c.limit, "", "")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(got) != c.want {
			t.Errorf("%s: want %d rows, got %d", c.name, c.want, len(got))
		}
	}
}

func TestPruneDroppedPackets_DeletesOnlyThoseBeforeTheCutoff_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	cutoff := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	// InsertDroppedPacket lets the database stamp dropped_at, so the fixture
	// writes the stamps itself.
	for hash, at := range map[string]time.Time{
		"before": cutoff.Add(-time.Hour),
		"at":     cutoff,
		"after":  cutoff.Add(time.Hour),
	} {
		dbtest.Exec(t, db, `INSERT INTO dropped_packets (hash, reason, dropped_at) VALUES ($1, 'test', $2)`, hash, at)
	}

	deleted, err := db.PruneDroppedPackets(ctx, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Errorf("deleted %d, want 1 (strictly before the cutoff)", deleted)
	}
	if got := dbtest.CountWhere(t, db, "dropped_packets", "hash = $1", "before"); got != 0 {
		t.Errorf("the row before the cutoff survived")
	}
	if got := dbtest.CountRows(t, db, "dropped_packets"); got != 2 {
		t.Errorf("dropped_packets has %d rows, want the two at or after the cutoff", got)
	}
}

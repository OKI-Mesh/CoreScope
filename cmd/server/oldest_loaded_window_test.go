package main

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func windowTxInput(hash string) transmissions.Input {
	return transmissions.Input{
		RawHex:         "aabb",
		Hash:           hash,
		RouteType:      types.RouteType(0),
		PayloadType:    types.PayloadType(4),
		PayloadVersion: 1,
		DecodedJSON:    "{}",
	}
}

// A packet first heard long ago and heard again recently is loaded (the load
// admits by last_seen) with its old first_seen. It must not drag oldestLoaded
// back to when it was first heard: memory holds the retention window, not the
// months before it, and a packet-list query reaching past the window has to be
// answered from the database.
func TestLoadChunked_OldFirstSeenPacketDoesNotMoveOldestLoaded(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	t.Cleanup(func() { db.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	first := dbtest.Observer(t, db, "obs1", "obs1", "", now, now)
	second := dbtest.Observer(t, db, "obs2", "obs2", "", now, now)

	// 20 packets inside the 48 hour retention window.
	for i := 0; i < 20; i++ {
		dbtest.TxWithObservation(t, db, first, windowTxInput(fmt.Sprintf("recent%04d", i)),
			now.Add(-time.Duration(i+1)*time.Hour), -10.0, -80.0, "aa", "bb")
	}
	// 5 packets three days old: in the database, outside the retention window.
	for i := 0; i < 5; i++ {
		dbtest.TxWithObservation(t, db, first, windowTxInput(fmt.Sprintf("old%04d", i)),
			now.Add(-72*time.Hour-time.Duration(i)*time.Minute), -10.0, -80.0, "aa", "bb")
	}
	// One packet first heard ten days ago and heard again a minute ago.
	dbtest.TxWithObservation(t, db, first, windowTxInput("outlier"), now.Add(-240*time.Hour), -10.0, -80.0, "aa", "bb")
	dbtest.TxWithObservation(t, db, second, windowTxInput("outlier"), now.Add(-time.Minute), -10.0, -80.0, "aa", "bb")

	store := NewPacketStore(db, &PacketStoreConfig{RetentionHours: 48})
	cutoffBefore := time.Now().UTC().Add(-48 * time.Hour)
	if err := store.LoadChunked(ctx, 100); err != nil {
		t.Fatalf("LoadChunked: %v", err)
	}
	cutoffAfter := time.Now().UTC().Add(-48 * time.Hour)

	if len(store.packets) != 21 {
		t.Fatalf("expected the 20 recent packets and the outlier in memory, got %d", len(store.packets))
	}
	if store.oldestLoaded.Before(cutoffBefore) || store.oldestLoaded.After(cutoffAfter) {
		t.Fatalf("oldestLoaded=%s must be the retention cutoff (between %s and %s), not the outlier's first_seen",
			store.oldestLoaded, cutoffBefore, cutoffAfter)
	}

	// Five days reaches past what memory holds, so the database answers:
	// 21 packets in the window plus the 5 three days old.
	since := now.Add(-120 * time.Hour)
	res, err := store.QueryPackets(ctx, PacketListRequest{PacketQuery: transmissions.PacketQuery{ObsSince: &since, Limit: 1}})
	if err != nil {
		t.Fatalf("QueryPackets: %v", err)
	}
	if res.Total != 26 {
		t.Fatalf("a query reaching past the window must be answered from the database: want total 26, got %d", res.Total)
	}
}

// Evicting packets for memory leaves the oldest evicted-through time as the
// start of what memory holds completely; queries before it go to the database.
func TestEviction_MovesOldestLoadedForward(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	t.Cleanup(func() { db.Close() })
	dbtest.SeedTransmissions(t, db, 5000)

	store := loadStoreFromDB(t, db, 1)

	firstSeen := make([]time.Time, len(store.packets))
	for i, p := range store.packets {
		firstSeen[i] = p.FirstSeen
	}
	sort.Slice(firstSeen, func(i, j int) bool { return firstSeen[i].Before(firstSeen[j]) })
	before := store.oldestLoaded

	evicted := store.RunEviction(ctx)
	if evicted == 0 {
		t.Fatal("expected the 1 MB budget to force an eviction pass; nothing was evicted")
	}

	want := firstSeen[evicted-1]
	if !store.oldestLoaded.Equal(want) {
		t.Fatalf("after evicting %d packets oldestLoaded=%s, want the first_seen of the newest evicted packet %s",
			evicted, store.oldestLoaded, want)
	}
	if !store.oldestLoaded.After(before) {
		t.Fatalf("oldestLoaded=%s must have moved forward from %s", store.oldestLoaded, before)
	}
}

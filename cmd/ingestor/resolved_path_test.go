package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestHopPubkeysMapsEmptyToNil(t *testing.T) {
	got := hopPubkeys([]string{"aa", "", "bb"})
	if len(got) != 3 || got[0] == nil || *got[0] != "aa" || got[1] != nil || got[2] == nil || *got[2] != "bb" {
		t.Errorf("hopPubkeys = %v, want [aa nil bb]", []string{deref(got[0]), deref(got[1]), deref(got[2])})
	}
	if got := hopPubkeys(nil); len(got) != 0 {
		t.Errorf("hopPubkeys(nil) = %v, want empty", got)
	}
}

// affinityFixture is four repeaters that share the 1-byte prefix 5c, plus an
// observer. a is heard first-hop by b: three adverts from a that name b by its
// two-byte prefix, which only b has, are enough for the rollup to store a link
// a to b with three transmissions behind it.
type affinityFixture struct {
	a, b, c, d string
	observerID string
	packets    int
}

func newAffinityFixture(t *testing.T, store *Store, at time.Time) *affinityFixture {
	t.Helper()
	ctx := t.Context()
	f := &affinityFixture{
		a:          "5ca0" + strings.Repeat("0", 60),
		b:          "5cb0" + strings.Repeat("0", 60),
		c:          "5cc0" + strings.Repeat("0", 60),
		d:          "5cd0" + strings.Repeat("0", 60),
		observerID: strings.Repeat("0b", 32),
	}
	for name, key := range map[string]string{"a": f.a, "b": f.b, "c": f.c, "d": f.d} {
		if err := store.db.CreateOrUpdateNode(ctx, database.NodeInput{
			PublicKey: key, Name: name, Role: "repeater", RxTime: at, IngestNow: at,
		}); err != nil {
			t.Fatalf("seed node %s: %v", name, err)
		}
	}
	if err := store.UpsertObserver(ctx, f.observerID, ptr("observer-1"), "", nil); err != nil {
		t.Fatalf("UpsertObserver: %v", err)
	}
	if err := store.RefreshResolver(ctx, at); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}
	for i := 0; i < 3; i++ {
		f.ingest(t, store, at, f.a, `["5cb0"]`)
	}
	return f
}

// ingest stores one advert from the node with the path and returns the resolved
// pubkey of its first hop, "" when the hop was left unresolved.
func (f *affinityFixture) ingest(t *testing.T, store *Store, at time.Time, from, pathJSON string) string {
	t.Helper()
	f.packets++
	pkt := &PacketData{
		RawHex:      fmt.Sprintf("%08x", f.packets),
		Timestamp:   at,
		ObserverID:  f.observerID,
		Hash:        fmt.Sprintf("%016x", f.packets),
		RouteType:   0,
		PayloadType: types.PayloadADVERT,
		PathJSON:    pathJSON,
		DecodedJSON: "{}",
		FromPubkey:  from,
		Advert:      &database.NodeInput{PublicKey: from, Name: "origin", Role: "repeater", RxTime: at, IngestNow: at},
	}
	if _, err := store.InsertTransmission(t.Context(), pkt); err != nil {
		t.Fatalf("InsertTransmission %d: %v", f.packets, err)
	}
	obs, err := store.db.GetObservationsForHash(t.Context(), pkt.Hash)
	if err != nil || len(obs) != 1 || len(obs[0].Path) != 1 {
		t.Fatalf("observations of %s: %+v, %v", pkt.Hash, obs, err)
	}
	if obs[0].Path[0].ResolvedPubkey == nil {
		return ""
	}
	return *obs[0].Path[0].ResolvedPubkey
}

// A hop that four nodes could be is named by the stored neighbor links when they
// back exactly one candidate, and left unresolved when they back none.
func TestInsertTransmissionResolvesAnAmbiguousHopFromStoredLinks(t *testing.T) {
	store := newTestStore(t)
	defer store.Close()
	ctx := t.Context()
	now := time.Now().UTC()
	f := newAffinityFixture(t, store, now)

	if got := f.ingest(t, store, now, f.a, `["5c"]`); got != "" {
		t.Fatalf("before the links are stored: hop 5c resolved to %s, want it unresolved", got)
	}

	if _, err := store.db.RunNeighborRollup(ctx, now); err != nil {
		t.Fatalf("RunNeighborRollup: %v", err)
	}
	if err := store.RefreshResolver(ctx, now); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}

	if got := f.ingest(t, store, now, f.a, `["5c"]`); got != f.b {
		t.Errorf("a's first hop 5c: want b (%s), the only 5c node a is linked to, got %q", f.b, got)
	}
	if got := f.ingest(t, store, now, f.d, `["5c"]`); got != "" {
		t.Errorf("d's first hop 5c: d has no stored links, want it unresolved, got %q", got)
	}
}

// The resolver reads the links of the configured window only.
func TestRefreshResolverReadsOnlyTheConfiguredDays(t *testing.T) {
	store := newTestStore(t)
	defer store.Close()
	ctx := t.Context()
	now := time.Now().UTC()
	threeDaysAgo := now.AddDate(0, 0, -3)
	f := newAffinityFixture(t, store, threeDaysAgo)
	if _, err := store.db.RunNeighborRollup(ctx, threeDaysAgo); err != nil {
		t.Fatalf("RunNeighborRollup: %v", err)
	}

	store.SetNeighborSettings(&neighbors.Settings{MaxAgeDays: 2}, nil)
	if err := store.RefreshResolver(ctx, now); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}
	if got := f.ingest(t, store, now, f.a, `["5c"]`); got != "" {
		t.Errorf("window of 2 days, links 3 days old: hop 5c resolved to %s, want it unresolved", got)
	}

	store.SetNeighborSettings(&neighbors.Settings{MaxAgeDays: 7}, nil)
	if err := store.RefreshResolver(ctx, now); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}
	if got := f.ingest(t, store, now, f.a, `["5c"]`); got != f.b {
		t.Errorf("window of 7 days, links 3 days old: want b (%s), got %q", f.b, got)
	}
}

// TestInsertTransmissionWritesResolvedPath is the integration test that
// gates the regression introduced by PR #1289 (issue #1547).
//
// Setup: seed two nodes + one observer + invoke InsertTransmission with
// a PacketData whose PathJSON references one of the seeded nodes by
// unique 1-byte (2-hex) prefix.
//
// Assert: the inserted observations row has a non-NULL resolved_path
// whose JSON-decoded length equals the hop count, and the resolved
// element matches the seeded node's full pubkey.
func TestInsertTransmissionWritesResolvedPath(t *testing.T) {
	store := newTestStore(t)
	defer store.Close()
	ctx := t.Context()

	fromPK := strings.Repeat("aa", 32)
	hopPK := strings.Repeat("bb", 32)
	observerID := strings.Repeat("0b", 32)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	if err := store.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: fromPK,
		Name:      "from-node",
		Role:      "repeater",
		Lat:       nil,
		Lon:       nil,
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed from-node: %v", err)
	}
	if err := store.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: hopPK,
		Name:      "first-hop",
		Role:      "repeater",
		Lat:       nil,
		Lon:       nil,
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed first-hop: %v", err)
	}

	if err := store.UpsertObserver(ctx, observerID, ptr("observer-1"), "", nil); err != nil {
		t.Fatalf("UpsertObserver: %v", err)
	}

	if err := store.RefreshResolver(ctx, now); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}

	pkt := &PacketData{
		RawHex:      "deadbeef",
		Timestamp:   now,
		ObserverID:  observerID,
		Hash:        "1547000000000001",
		RouteType:   0,
		PayloadType: types.PayloadADVERT,
		PathJSON:    `["bb"]`,
		DecodedJSON: "{}",
		FromPubkey:  fromPK,
	}
	if _, err := store.InsertTransmission(ctx, pkt); err != nil {
		t.Fatalf("InsertTransmission: %v", err)
	}

	obs, err := store.db.GetObservationsForHash(ctx, pkt.Hash)
	if err != nil {
		t.Fatalf("GetObservationsForHash: %v", err)
	}
	if len(obs) != 1 {
		t.Fatalf("observations: want 1, got %d", len(obs))
	}
	if len(obs[0].Path) != 1 {
		t.Fatalf("path length: want 1, got %d (path=%+v)", len(obs[0].Path), obs[0].Path)
	}
	resolved := obs[0].Path[0].ResolvedPubkey
	if resolved == nil || *resolved == "" {
		t.Fatalf("expected a resolved pubkey for hop 0, got unresolved (regression: #1547)")
	}
	if *resolved != hopPK {
		t.Errorf("resolved path[0]: want %s, got %s", hopPK, *resolved)
	}
}

func deref(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// TestInsertTransmissionDoesNotClobberResolvedPathOnAllNil is the
// integration-level regression test for the data-loss bug.
//
// Setup: insert a transmission whose first ingest resolves cleanly to
// a known pubkey. Then re-ingest the SAME transmission after the
// resolver has been replaced by one that knows no nodes (simulating an
// all-nil resolution path) and assert the previously stored
// resolved_path is PRESERVED (NOT overwritten to "[null]" or NULL).
//
// Pre-fix behavior: an all-nil path was written as "[null]" and
// clobbered the original "bbbbbbbbbb" through COALESCE on the upsert.
func TestInsertTransmissionDoesNotClobberResolvedPathOnAllNil(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	defer store.Close()

	fromPK := strings.Repeat("aa", 32)
	hopPK := strings.Repeat("bb", 32)
	observerID := strings.Repeat("0b", 32)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	if err := store.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: fromPK,
		Name:      "from-node",
		Role:      "repeater",
		Lat:       nil,
		Lon:       nil,
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed from-node: %v", err)
	}
	if err := store.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: hopPK,
		Name:      "first-hop",
		Role:      "repeater",
		Lat:       nil,
		Lon:       nil,
		RxTime:    now,
		IngestNow: now,
	}); err != nil {
		t.Fatalf("seed first-hop: %v", err)
	}
	if err := store.UpsertObserver(ctx, observerID, ptr("observer-1"), "", nil); err != nil {
		t.Fatalf("UpsertObserver: %v", err)
	}
	if err := store.RefreshResolver(ctx, now); err != nil {
		t.Fatalf("RefreshResolver: %v", err)
	}

	pkt := &PacketData{
		RawHex:      "deadbeef",
		Timestamp:   now,
		ObserverID:  observerID,
		Hash:        "c10bbe2000000001",
		RouteType:   0,
		PayloadType: types.PayloadADVERT,
		PathJSON:    `["bb"]`,
		DecodedJSON: "{}",
		FromPubkey:  fromPK,
	}
	if _, err := store.InsertTransmission(ctx, pkt); err != nil {
		t.Fatalf("first InsertTransmission: %v", err)
	}

	first, err := store.db.GetObservationsForHash(ctx, pkt.Hash)
	if err != nil {
		t.Fatalf("GetObservationsForHash (first): %v", err)
	}
	if len(first) != 1 || len(first[0].Path) != 1 ||
		first[0].Path[0].ResolvedPubkey == nil || *first[0].Path[0].ResolvedPubkey == "" {
		t.Fatalf("precondition failed: first ingest left the resolved path empty; cannot test clobber (got %+v)", first)
	}
	wantPreserved := *first[0].Path[0].ResolvedPubkey

	store.resolver.Store(emptyResolver)

	if _, err := store.InsertTransmission(ctx, pkt); err != nil {
		t.Fatalf("re-ingest InsertTransmission: %v", err)
	}

	after, err := store.db.GetObservationsForHash(ctx, pkt.Hash)
	if err != nil {
		t.Fatalf("GetObservationsForHash (after): %v", err)
	}
	if len(after) != 1 || len(after[0].Path) != 1 {
		t.Fatalf("re-ingest changed the observation shape: %+v", after)
	}
	got := after[0].Path[0].ResolvedPubkey
	if got == nil || *got == "" {
		t.Fatalf("data loss: resolved pubkey was cleared by re-ingest (was %q)", wantPreserved)
	}
	if *got != wantPreserved {
		t.Errorf("data loss: resolved pubkey was clobbered by all-nil re-ingest\n  before: %s\n  after:  %s", wantPreserved, *got)
	}
}

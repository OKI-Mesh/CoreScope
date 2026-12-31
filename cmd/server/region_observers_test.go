package main

import (
	"context"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
)

func TestRegionObserversSurviveClientDisconnect(t *testing.T) {
	db := setupTestDB(t)
	seedTestData(t, db)
	store := &PacketStore{db: db}

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	observers := store.strictRegionObservers(cancelled, "SJC")
	if len(observers) == 0 {
		t.Fatal("a request whose client has gone must still get the region's observers, not an empty set")
	}

	store.regionObsMu.Lock()
	cached, ok := store.regionObsCache["SJC"]
	store.regionObsMu.Unlock()
	if !ok || len(cached) == 0 {
		t.Errorf("the region's observers should be cached for the requests that follow, got %v (present: %v)", cached, ok)
	}
}

func TestStrictRegionObserversFailClosed(t *testing.T) {
	db := setupTestDB(t)
	seedTestData(t, db)
	store := &PacketStore{db: db}

	if got := store.strictRegionObservers(t.Context(), ""); got != nil {
		t.Errorf("no region asked for: want nil (no filter), got %v", got)
	}
	got := store.strictRegionObservers(t.Context(), "NONEXIST")
	if got == nil || len(got) != 0 {
		t.Errorf("unknown region: want an empty non-nil set so everything is filtered out, got %#v", got)
	}
}

func TestPacketScopeIsResolvedWithoutTheStoreLock(t *testing.T) {
	db := setupTestDB(t)
	seedTestData(t, db)
	store := &PacketStore{db: db}

	store.mu.Lock()
	done := make(chan packetScope, 1)
	go func() {
		done <- store.packetScopeFor(t.Context(), PacketListRequest{PacketQuery: transmissions.PacketQuery{Region: "SJC"}})
	}()

	select {
	case scope := <-done:
		store.mu.Unlock()
		if len(scope.regionObservers) == 0 {
			t.Error("the region's observers were not resolved")
		}
	case <-time.After(5 * time.Second):
		store.mu.Unlock()
		t.Fatal("resolving the packet scope waited on the store lock")
	}
}

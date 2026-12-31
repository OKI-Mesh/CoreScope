package main

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/analyticsapi"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
)

// capturedSnapshots is the analytics side of the multibyte publish: a real
// analyticsapi handler whose persist step records what it was given.
type capturedSnapshots struct {
	mu    sync.Mutex
	snaps []multibyte.Snapshot
	hold  chan struct{}
}

func (c *capturedSnapshots) persist(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error) {
	if c.hold != nil {
		<-c.hold
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.snaps = append(c.snaps, snap)
	return multibyte.Result{Read: len(snap)}, nil
}

func (c *capturedSnapshots) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.snaps)
}

func startAnalyticsFake(t *testing.T, c *capturedSnapshots) *analyticsapi.Client {
	t.Helper()
	h, err := analyticsapi.NewHandler(context.Background(), analyticsapi.NewJobs(func(context.Context, []string) (int64, error) { return 0, nil }),
		analyticsTestToken, nil, c.persist)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	client, err := analyticsapi.NewClient(srv.URL, analyticsTestToken)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func waitUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPublishMultibyteCapSnapshotSendsTheEntriesToAnalytics(t *testing.T) {
	got := &capturedSnapshots{}
	store := &PacketStore{analytics: startAnalyticsFake(t, got)}

	store.publishMultibyteCapSnapshot([]MultiByteCapEntry{
		{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "bb22", Status: "suspected", Evidence: "path"},
	})

	waitUntil(t, "analytics to receive the snapshot", func() bool { return got.count() == 1 })
	want := multibyte.Snapshot{
		{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "bb22", Status: "suspected", Evidence: "path"},
	}
	if len(got.snaps[0]) != 2 || got.snaps[0][0] != want[0] || got.snaps[0][1] != want[1] {
		t.Errorf("analytics received %+v, want %+v", got.snaps[0], want)
	}
}

func TestPublishMultibyteCapSnapshotSkipsWhileASendIsInFlight(t *testing.T) {
	got := &capturedSnapshots{hold: make(chan struct{})}
	store := &PacketStore{analytics: startAnalyticsFake(t, got)}
	entries := []MultiByteCapEntry{{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"}}

	store.publishMultibyteCapSnapshot(entries)
	waitUntil(t, "the first send to be in flight", store.mbPublishing.Load)
	store.publishMultibyteCapSnapshot(entries) // skipped
	close(got.hold)
	waitUntil(t, "the first send to finish", func() bool { return !store.mbPublishing.Load() })

	if n := got.count(); n != 1 {
		t.Errorf("analytics received %d snapshots, want 1", n)
	}
	store.publishMultibyteCapSnapshot(entries)
	waitUntil(t, "the next cycle's snapshot", func() bool { return got.count() == 2 })
}

func TestPublishMultibyteCapSnapshotWithoutAnalyticsDoesNothing(t *testing.T) {
	store := &PacketStore{}
	store.publishMultibyteCapSnapshot([]MultiByteCapEntry{{PublicKey: "aa11", Status: "confirmed"}})
	if store.mbPublishing.Load() {
		t.Error("a send started with no analytics client")
	}
}

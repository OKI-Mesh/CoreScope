package database_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

// An MQTT topic names the observer in upper case. The observers table keeps the
// key in lower case and refuses anything else, so every lookup that takes the key
// from a topic has to normalize it the way the writer does.
const (
	observerTopicID  = "ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789"
	observerStoredID = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
)

func TestResolveObserverAndTouchFindsAnObserverByTheUpperCaseIDOfItsTopic(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	seen := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	stored, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerTopicID, Name: ptr("Upper"), IATA: "CVG", LastSeen: seen, IngestNow: seen,
	})
	if err != nil {
		t.Fatal(err)
	}
	var key string
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT pubkey FROM observers WHERE id = $1`, stored).Scan(&key); err != nil {
		t.Fatal(err)
	}
	if key != observerStoredID {
		t.Fatalf("the observer is stored as %q, want %q", key, observerStoredID)
	}

	later := seen.Add(time.Minute)
	got := db.ResolveObserverAndTouch(ctx, observerTopicID, later)
	if got == nil {
		t.Fatal("an observer named by the upper-case ID of its topic was not found, so its observations would be stored without one")
	}
	if *got != stored {
		t.Errorf("resolved observer %d, want %d", *got, stored)
	}

	var lastSeen time.Time
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT last_seen FROM observers WHERE id = $1`, stored).Scan(&lastSeen); err != nil {
		t.Fatal(err)
	}
	if !lastSeen.Equal(later) {
		t.Errorf("last_seen is %s, want %s", lastSeen, later)
	}

	if db.ResolveObserverAndTouch(ctx, observerStoredID, later) == nil {
		t.Error("the lower-case ID no longer resolves")
	}
	if db.ResolveObserverAndTouch(ctx, "0000000000000000000000000000000000000000000000000000000000000000", later) != nil {
		t.Error("an unknown observer resolved")
	}
}

func TestReactivateObserverTakesTheUpperCaseIDOfATopic(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	seen := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	stored, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerTopicID, Name: ptr("Upper"), IATA: "CVG", LastSeen: seen, IngestNow: seen,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, `UPDATE observers SET inactive = true WHERE id = $1`, stored); err != nil {
		t.Fatal(err)
	}

	if err := db.ReactivateObserver(ctx, observerTopicID); err != nil {
		t.Fatal(err)
	}

	var inactive bool
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT inactive FROM observers WHERE id = $1`, stored).Scan(&inactive); err != nil {
		t.Fatal(err)
	}
	if inactive {
		t.Error("the observer is still inactive after a message under its upper-case ID")
	}
}

func TestRecordNaiveSkewTakesTheUpperCaseIDOfATopic(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	seen := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	stored, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerTopicID, Name: ptr("Upper"), IATA: "CVG", LastSeen: seen, IngestNow: seen,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := db.RecordNaiveSkew(ctx, observerTopicID, -7, seen); err != nil {
		t.Fatal(err)
	}

	var skew int
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT clock_skew_seconds FROM observers WHERE id = $1`, stored).Scan(&skew); err != nil {
		t.Fatal(err)
	}
	if skew != -7 {
		t.Errorf("clock_skew_seconds is %d, want -7", skew)
	}
}

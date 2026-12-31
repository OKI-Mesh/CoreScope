package database_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/observers"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
)

func TestSoftDeleteBlacklistedObservers(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()
	dbtest.Observer(t, db, "bad-observer-1", "bad one", "", now, now)
	dbtest.Observer(t, db, "bad-observer-2", "bad two", "", now, now)
	dbtest.Observer(t, db, "good-observer", "good", "", now, now)

	n, err := db.SoftDeleteBlacklistedObservers(ctx, []string{" BAD-OBSERVER-1 ", "bad-observer-2"})
	if err != nil {
		t.Fatalf("SoftDeleteBlacklistedObservers(): %v", err)
	}
	if n != 2 {
		t.Errorf("expected 2 rows affected, got %d", n)
	}

	for _, pubkey := range []string{"bad-observer-1", "bad-observer-2"} {
		var inactive bool
		if err := db.Conn().Pool().QueryRow(ctx, `SELECT inactive FROM observers WHERE pubkey = $1`, pubkey).Scan(&inactive); err != nil {
			t.Fatalf("read inactive for %s: %v", pubkey, err)
		}
		if !inactive {
			t.Errorf("%s: expected inactive=true", pubkey)
		}
	}
	var inactive bool
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT inactive FROM observers WHERE pubkey = 'good-observer'`).Scan(&inactive); err != nil {
		t.Fatalf("read inactive for good-observer: %v", err)
	}
	if inactive {
		t.Error("good-observer should remain active")
	}
}

func TestSoftDeleteBlacklistedObservers_EmptyBlacklist(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()
	dbtest.Observer(t, db, "obs1", "observer", "", now, now)

	n, err := db.SoftDeleteBlacklistedObservers(ctx, nil)
	if err != nil {
		t.Fatalf("SoftDeleteBlacklistedObservers(): %v", err)
	}
	if n != 0 {
		t.Errorf("expected 0 rows affected for empty blacklist, got %d", n)
	}
}

func TestSoftDeleteBlacklistedObservers_BlankEntriesIgnored(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()
	dbtest.Observer(t, db, "obs1", "observer", "", now, now)

	n, err := db.SoftDeleteBlacklistedObservers(ctx, []string{"  ", "", "\t"})
	if err != nil {
		t.Fatalf("SoftDeleteBlacklistedObservers(): %v", err)
	}
	if n != 0 {
		t.Errorf("expected 0 rows affected when blacklist entries are all blank, got %d", n)
	}
}

func TestSoftDeleteBlacklistedObservers_AlreadyInactiveNotDoubleCounted(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()
	dbtest.Observer(t, db, "obs1", "observer", "", now, now)
	if _, err := db.SoftDeleteBlacklistedObservers(ctx, []string{"obs1"}); err != nil {
		t.Fatalf("first SoftDeleteBlacklistedObservers(): %v", err)
	}

	n, err := db.SoftDeleteBlacklistedObservers(ctx, []string{"obs1"})
	if err != nil {
		t.Fatalf("second SoftDeleteBlacklistedObservers(): %v", err)
	}
	if n != 0 {
		t.Errorf("expected 0 rows affected for already inactive observer, got %d", n)
	}
}

func TestCreateOrUpdateObserver_StoresABatteryReadingBeyond32Bits_DB(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	seen := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	if _, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: "obsbat", Name: ptr("Battery"), IATA: "CVG", LastSeen: seen, IngestNow: seen,
		Meta: &observers.Meta{BatteryMv: ptr(3_000_000_000)},
	}); err != nil {
		t.Fatalf("an observer whose battery reading is above 2^31 - 1 was refused: %v", err)
	}

	var stored int64
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT battery_mv FROM observers WHERE pubkey = 'obsbat'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 3_000_000_000 {
		t.Errorf("stored battery_mv = %d, want 3000000000", stored)
	}
}

func TestCreateOrUpdateObserver_StatusMessagesAddNoPacketCount(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()

	write := func(fromStatus bool) {
		t.Helper()
		if _, err := db.CreateOrUpdateObserver(ctx, observers.Input{
			ID:         "count-obs",
			LastSeen:   now,
			IngestNow:  now,
			FromStatus: fromStatus,
		}); err != nil {
			t.Fatalf("CreateOrUpdateObserver(fromStatus=%v): %v", fromStatus, err)
		}
	}
	packetCount := func() int64 {
		t.Helper()
		var n int64
		if err := db.Conn().Pool().QueryRow(ctx, `SELECT packet_count FROM observers WHERE pubkey = 'count-obs'`).Scan(&n); err != nil {
			t.Fatalf("read packet_count: %v", err)
		}
		return n
	}

	write(true)
	if got := packetCount(); got != 0 {
		t.Errorf("observer first seen through a status message: packet_count = %d, want 0", got)
	}
	write(false)
	if got := packetCount(); got != 1 {
		t.Errorf("after one packet: packet_count = %d, want 1", got)
	}
	write(true)
	write(true)
	if got := packetCount(); got != 1 {
		t.Errorf("after two more status messages: packet_count = %d, want 1", got)
	}
	write(false)
	if got := packetCount(); got != 2 {
		t.Errorf("after a second packet: packet_count = %d, want 2", got)
	}
}

func TestCreateOrUpdateObserver_FirstPacketStartsAtOne(t *testing.T) {
	ctx := t.Context()
	db := dbtest.New(t)
	now := time.Now().UTC()

	if _, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID:         "packet-first",
		LastSeen:   now,
		IngestNow:  now,
		FromStatus: false,
	}); err != nil {
		t.Fatalf("CreateOrUpdateObserver: %v", err)
	}
	var n int64
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT packet_count FROM observers WHERE pubkey = 'packet-first'`).Scan(&n); err != nil {
		t.Fatalf("read packet_count: %v", err)
	}
	if n != 1 {
		t.Errorf("observer first seen through a packet: packet_count = %d, want 1", n)
	}
}

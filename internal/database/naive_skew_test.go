package database_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

func naiveSkewCount(t *testing.T, db *database.DB, id int64) int {
	t.Helper()
	var count int
	if err := db.Conn().Pool().QueryRow(t.Context(), `SELECT clock_skew_count_24h FROM observers WHERE id = $1`, id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// An observer that keeps sending zone-less timestamps never goes 24 hours
// without an event, so a count that restarted only after such a gap was a
// running total (#2649). The count is of the events of one UTC day.
func TestRecordNaiveSkewCountsPerUTCDay(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	first := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	const observerID = "0a0b0c0d0e0f1011121314151617181920212223242526272829303132333435"

	id, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerID, Name: ptr("Naive"), IATA: "CVG", LastSeen: first, IngestNow: first,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 14 hourly events from 10:00 to 23:00 UTC.
	for hour := 0; hour < 14; hour++ {
		if err := db.RecordNaiveSkew(ctx, observerID, -3600, first.Add(time.Duration(hour)*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if got := naiveSkewCount(t, db, id); got != 14 {
		t.Fatalf("count after 14 events on one UTC day = %d, want 14", got)
	}

	// The next event is one hour after the last: events never paused, but it
	// is the first of a new UTC day.
	if err := db.RecordNaiveSkew(ctx, observerID, -3600, time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if got := naiveSkewCount(t, db, id); got != 1 {
		t.Errorf("count at the first event of the next UTC day = %d, want 1", got)
	}

	if err := db.RecordNaiveSkew(ctx, observerID, -3600, time.Date(2026, 12, 11, 0, 30, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if got := naiveSkewCount(t, db, id); got != 2 {
		t.Errorf("count at the second event of that day = %d, want 2", got)
	}
}

// The day is a UTC day whatever zone the time value carries: 19:15 at UTC-5 on
// the 10th is 00:15 UTC on the 11th.
func TestRecordNaiveSkewReadsTheDayInUTC(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	zone := time.FixedZone("UTC-5", -5*3600)
	start := time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC)
	const observerID = "1a0b0c0d0e0f1011121314151617181920212223242526272829303132333435"

	id, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerID, Name: ptr("Zoned"), IATA: "CVG", LastSeen: start, IngestNow: start,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 22:00 and 23:30 UTC on the 10th, then 00:15 UTC on the 11th written in
	// a zone where it is still 19:15 on the 10th.
	for _, at := range []time.Time{start, start.Add(90 * time.Minute), time.Date(2026, 12, 10, 19, 15, 0, 0, zone)} {
		if err := db.RecordNaiveSkew(ctx, observerID, 60, at); err != nil {
			t.Fatal(err)
		}
	}
	if got := naiveSkewCount(t, db, id); got != 1 {
		t.Errorf("count = %d, want 1: the third event is the first of 11 December UTC", got)
	}
}

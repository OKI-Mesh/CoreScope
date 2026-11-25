package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
)

func TestPruneOldPacketsSkipsWhileRollupStateHasNoRow(t *testing.T) {
	s := newTestStore(t)
	seedAgedTransmissions(t, s, 5, 1, 10)

	n, err := s.PruneOldPackets(dbtest.TestCtx(t), 5)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("pruned %d, want 0: nothing is final until the rollup job has run", n)
	}
	if got := dbtest.CountRows(t, s.db, "transmissions"); got != 5 {
		t.Fatalf("transmissions = %d, want 5 untouched", got)
	}
}

// The rows are ten days old and retention is five, so retention allows the
// delete. The watermark decides: the rollups are final only through twelve
// days ago, then through nine.
func TestPruneOldPacketsNeverPassesTheRollupWatermark(t *testing.T) {
	s := newTestStore(t)
	ctx := dbtest.TestCtx(t)
	seedAgedTransmissions(t, s, 5, 1, 10)
	today := time.Now().UTC().Truncate(24 * time.Hour)

	if err := s.db.RaiseRollupWatermark(ctx, today.AddDate(0, 0, -12)); err != nil {
		t.Fatal(err)
	}
	n, err := s.PruneOldPackets(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("pruned %d with the watermark 12 days back, want 0", n)
	}

	if err := s.db.RaiseRollupWatermark(ctx, today.AddDate(0, 0, -9)); err != nil {
		t.Fatal(err)
	}
	n, err = s.PruneOldPackets(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("pruned %d with the watermark 9 days back, want 5", n)
	}
}

// The lifetime total of a rollup is the sum of its hours before the watermark
// plus a live count from the watermark on. It must not change when the prune
// removes the raw rows.
var testRollupOptions = database.RollupOptions{ActiveWindow: 7 * 24 * time.Hour, ForeignBufferMeters: 0}

func TestLifetimeTotalsSurviveARollupAndAPrune(t *testing.T) {
	s := newTestStore(t)
	ctx := dbtest.TestCtx(t)
	const oldTx, freshTx, obsPerTx = 5, 3, 2
	seedAgedTransmissions(t, s, oldTx, obsPerTx, 10)
	seedAgedTransmissions(t, s, freshTx, obsPerTx, 0)

	if _, err := s.db.RunHourlyRollup(ctx, time.Now().UTC(), testRollupOptions); err != nil {
		t.Fatal(err)
	}
	wm, found, err := s.db.RollupWatermark(ctx)
	if err != nil || !found {
		t.Fatalf("watermark found=%v err=%v", found, err)
	}

	lifetime := func() (transmissions, observations int) {
		t.Helper()
		dbtest.MustScan(t, dbtest.QueryRow(t, s.db, `SELECT
			(SELECT COALESCE(sum(transmissions), 0) FROM packet_stats_hourly WHERE hour < $1)::int
			  + (SELECT count(*) FROM transmissions WHERE first_seen >= $1)::int,
			(SELECT COALESCE(sum(observations), 0) FROM packet_stats_hourly WHERE hour < $1)::int
			  + (SELECT count(*) FROM observations o JOIN transmissions t ON t.id = o.transmission_id WHERE t.first_seen >= $1)::int`, wm),
			&transmissions, &observations)
		return transmissions, observations
	}
	txBefore, obsBefore := lifetime()
	if txBefore != oldTx+freshTx || obsBefore != (oldTx+freshTx)*obsPerTx {
		t.Fatalf("lifetime before the prune = %d transmissions, %d observations; want %d and %d",
			txBefore, obsBefore, oldTx+freshTx, (oldTx+freshTx)*obsPerTx)
	}

	n, err := s.PruneOldPackets(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	if n != oldTx {
		t.Fatalf("pruned %d, want the %d old transmissions", n, oldTx)
	}
	if got := dbtest.CountRows(t, s.db, "transmissions"); got != freshTx {
		t.Fatalf("transmissions left = %d, want %d", got, freshTx)
	}
	if txAfter, obsAfter := lifetime(); txAfter != txBefore || obsAfter != obsBefore {
		t.Errorf("lifetime after the prune = %d, %d; before it was %d, %d", txAfter, obsAfter, txBefore, obsBefore)
	}
}

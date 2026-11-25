package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func fptr(v float64) *float64 { return &v }

// seedAgedTransmissions seeds n transmissions stamped ageDays in the past, each
// with obsPerTx observations that each carry one hop row. It goes through
// CreateOrUpdateObserver, CreateOrUpdateTransmission and InsertObservationWithHops
// so the schema's CHECKs and foreign keys validate the fixture. Each observation
// slot gets its own observer, which keeps the (transmission, observer, path)
// dedup key distinct. Kept local to this file so the batching tests own their
// fixture shape.
func seedAgedTransmissions(t *testing.T, s *Store, n, obsPerTx, ageDays int) {
	t.Helper()
	ctx := t.Context()
	at := time.Now().UTC().AddDate(0, 0, -ageDays)

	observerIdx := make([]int64, obsPerTx)
	for j := 0; j < obsPerTx; j++ {
		idx, err := s.db.CreateOrUpdateObserver(ctx, database.ObserverInput{
			ID:        fmt.Sprintf("%064x", 0x0b00+j),
			Name:      ptr(fmt.Sprintf("prune-obs-%d", j)),
			IATA:      "BRU",
			Meta:      nil,
			LastSeen:  at,
			IngestNow: at,
		})
		if err != nil {
			t.Fatalf("seed observer %d: %v", j, err)
		}
		observerIdx[j] = idx
	}

	for i := 1; i <= n; i++ {
		txID, _, err := s.db.CreateOrUpdateTransmission(ctx, database.TransmissionInput{
			Hash:        fmt.Sprintf("%08x%08x", ageDays, i),
			RawHex:      "AA",
			RouteType:   types.RouteType(0),
			PayloadType: types.PayloadType(1),
			DecodedJSON: "{}",
		}, at)
		if err != nil {
			t.Fatalf("seed transmission %d: %v", i, err)
		}
		for j := 0; j < obsPerTx; j++ {
			idx := observerIdx[j]
			_, inserted, err := s.db.InsertObservationWithHops(ctx, database.ObservationInput{
				TransmissionID: txID,
				ObserverIdx:    &idx,
				SNR:            fptr(1.0),
				RSSI:           fptr(-100),
				Timestamp:      at,
			}, []string{"aa"}, []*string{nil})
			if err != nil {
				t.Fatalf("seed observation %d/%d: %v", i, j, err)
			}
			if !inserted {
				t.Fatalf("expected observation to be inserted for %d/%d", i, j)
			}
		}
	}
}

// ---- The batching loop, with no database ----

// TestPruneInBatches pins the loop's contract. Batching still matters on
// Postgres: it bounds transaction size and WAL volume, and how long vacuum
// waits to reclaim the rows. The number of calls is the deterministic proxy:
// N calls means no single statement ever deleted more than one batch.
func TestPruneInBatches(t *testing.T) {
	const batch = 100

	// fake simulates a table holding `rows` aged rows: each call removes up to limit.
	fake := func(rows int64, calls *int) pruneBatchFn {
		return func(_ context.Context, _ time.Time, limit int32) (int64, error) {
			*calls++
			n := min(rows, int64(limit))
			rows -= n
			return n, nil
		}
	}

	for _, c := range []struct {
		name        string
		rows        int64
		wantBatches int
	}{
		{"nothing aged: one empty batch", 0, 1},
		{"less than a batch: one short batch ends the loop", 37, 1},
		{"exactly one batch: a second, empty batch proves nothing is left", batch, 2},
		{"two full batches plus a partial: no terminating empty batch", 2*batch + 37, 3},
		{"exact multiple: the last batch is full, so one more runs empty", 2 * batch, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			total, batches, err := pruneInBatches(t.Context(), time.Now(), batch, fake(c.rows, &calls))
			if err != nil {
				t.Fatal(err)
			}
			if total != c.rows {
				t.Errorf("total = %d, want %d", total, c.rows)
			}
			if batches != c.wantBatches || calls != c.wantBatches {
				t.Errorf("batches = %d (calls %d), want %d", batches, calls, c.wantBatches)
			}
		})
	}

	t.Run("an error returns what the earlier batches already deleted", func(t *testing.T) {
		calls := 0
		total, batches, err := pruneInBatches(t.Context(), time.Now(), batch,
			func(context.Context, time.Time, int32) (int64, error) {
				calls++
				if calls == 2 {
					return 0, errors.New("boom")
				}
				return batch, nil
			})
		// Those rows are gone, so reporting 0 would be wrong.
		if err == nil || total != batch || batches != 1 {
			t.Fatalf("total/batches/err = %d/%d/%v, want %d/1/boom", total, batches, err, batch)
		}
	})
}

// ---- The real SQL ----

// TestPruneBatchesRunAgainstRealSQL runs the loop with the real batch statement
// and a small batch, so a fixture of a few hundred rows crosses several batches.
func TestPruneBatchesRunAgainstRealSQL(t *testing.T) {
	s := newTestStore(t)
	ctx := dbtest.TestCtx(t)
	const batch = 50
	const aged = batch*2 + 37
	seedAgedTransmissions(t, s, aged, 2, 10)

	calls := 0
	total, batches, err := pruneInBatches(ctx, time.Now().UTC().AddDate(0, 0, -5), batch,
		func(ctx context.Context, cutoff time.Time, limit int32) (int64, error) {
			calls++
			return s.db.PruneTransmissionsBatch(ctx, cutoff, limit)
		})
	if err != nil {
		t.Fatal(err)
	}
	if total != aged || batches != 3 || calls != 3 {
		t.Fatalf("total/batches = %d/%d, want %d/3 (the delete must be chunked)", total, batches, aged)
	}
	for _, tbl := range []string{"transmissions", "observations", "observation_frames"} {
		if n := dbtest.CountRows(t, s.db, tbl); n != 0 {
			t.Errorf("%s has %d rows left, want 0", tbl, n)
		}
	}
}

// TestPruneOldPacketsSpansBatchesAndKeepsFreshRows covers the correctness risk
// the batching introduces: with a LIMIT on the batch, a cutoff that straddles
// several batches must still delete every aged row and no fresh one.
func TestPruneOldPacketsSpansBatchesAndKeepsFreshRows(t *testing.T) {
	s := newTestStore(t)
	ctx := dbtest.TestCtx(t)
	const batch = 50
	const aged = batch + 11
	const fresh = 17
	const obsPerTx = 3
	seedAgedTransmissions(t, s, aged, obsPerTx, 10)
	seedAgedTransmissions(t, s, fresh, obsPerTx, 0)
	// The rollups are final through yesterday, past the 5-day cutoff, so
	// retention alone decides.
	if err := s.db.RaiseRollupWatermark(ctx, time.Now().UTC().AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	n, err := s.pruneOldPackets(ctx, 5, batch)
	if err != nil {
		t.Fatal(err)
	}
	if n != aged {
		t.Fatalf("pruned %d, want %d", n, aged)
	}
	if got := dbtest.CountRows(t, s.db, "transmissions"); got != fresh {
		t.Errorf("transmissions = %d, want %d fresh kept", got, fresh)
	}
	if got := dbtest.CountRows(t, s.db, "observations"); got != fresh*obsPerTx {
		t.Errorf("observations = %d, want %d", got, fresh*obsPerTx)
	}
	var hops int
	dbtest.MustScan(t, dbtest.QueryRow(t, s.db, `SELECT COALESCE(SUM(cardinality(hop_prefixes)), 0)::int FROM observations`), &hops)
	if hops != fresh*obsPerTx {
		t.Errorf("hops on surviving observations = %d, want %d", hops, fresh*obsPerTx)
	}
}

// TestPruneOldPacketsDisabledDeletesNothing pins the 0/negative short-circuit.
// The rows are 10 days old: without the short-circuit, days=0 means a cutoff of
// now and days=-1 a cutoff in the future, so either would delete them.
func TestPruneOldPacketsDisabledDeletesNothing(t *testing.T) {
	s := newTestStore(t)
	seedAgedTransmissions(t, s, 5, 1, 10)

	for _, days := range []int{0, -1} {
		n, err := s.PruneOldPackets(dbtest.TestCtx(t), days)
		if err != nil {
			t.Fatalf("PruneOldPackets(%d): %v", days, err)
		}
		if n != 0 {
			t.Fatalf("PruneOldPackets(%d) = %d, want 0", days, n)
		}
	}
	if got := dbtest.CountRows(t, s.db, "transmissions"); got != 5 {
		t.Fatalf("transmissions = %d, want 5 untouched", got)
	}
}

// TestPruneOldPacketsNothingAgedKeepsEverything is the steady state when
// nothing has aged out yet: one empty batch, then the loop exits.
func TestPruneOldPacketsNothingAgedKeepsEverything(t *testing.T) {
	s := newTestStore(t)
	seedAgedTransmissions(t, s, 9, 2, 0)
	if err := s.db.RaiseRollupWatermark(dbtest.TestCtx(t), time.Now().UTC().AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	n, err := s.PruneOldPackets(dbtest.TestCtx(t), 5)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("pruned %d, want 0", n)
	}
	if got := dbtest.CountRows(t, s.db, "transmissions"); got != 9 {
		t.Fatalf("transmissions = %d, want 9 kept", got)
	}
}

// TestPruneBatchSelectCanUseTheLastSeenIndex pins the plan of the batch select.
// The steady-state, nothing-left batch is cheap only if it walks idx_tx_activity
// (last_seen) instead of scanning the table. The ORDER BY includes id as a
// tiebreaker, so Postgres may add an incremental sort over the index for rows
// sharing a last_seen. That is expected and cheap with a LIMIT. (On a 400,000
// row table with statistics, the first 250 rows came back in well under a
// millisecond that way.) The first_seen condition is a filter on the same scan:
// it keeps a row out of the prune unless its rollup hour is final, and costs
// no second index.
//
// The SQL is a copy of the batch CTE's select in the .sql file, so keep the two
// in step. This proves the index CAN serve the query, not that the planner
// chooses it on production data (the post-cutover EXPLAIN ANALYZE covers that).
func TestPruneBatchSelectCanUseTheLastSeenIndex(t *testing.T) {
	s := newTestStore(t)
	plan := dbtest.ExplainPlan(t, s.db, `SELECT id FROM transmissions
		WHERE last_seen < '2026-01-01T00:00:00Z'::timestamptz
		  AND first_seen < '2026-01-01T00:00:00Z'::timestamptz
		ORDER BY last_seen, id LIMIT 10000`)
	if !strings.Contains(plan, "idx_tx_activity") {
		t.Errorf("batch select should be able to use idx_tx_activity, plan was:\n%s", plan)
	}
	if strings.Contains(plan, "Seq Scan on transmissions") {
		t.Errorf("batch select should not need a full scan, plan was:\n%s", plan)
	}
}
